"""All SQL for the invoice service.

Every write is safe to repeat. Activities are retried after a crash, and an attempt that was given up on may
still finish late, so each state change is tied to an audit entry that can only be inserted once.
"""

import json
from datetime import date, datetime, timedelta
from typing import Any, TypeAlias

import asyncpg
from asyncpg.pool import PoolConnectionProxy
from pydantic import BaseModel

from invoiceflow.domain import (
    TERMINAL,
    ExtractedInvoice,
    PaymentReceipt,
    PurchaseOrder,
    Role,
    Status,
    Submission,
    Vendor,
)
from invoiceflow.rules import fingerprint

Connection: TypeAlias = "PoolConnectionProxy[asyncpg.Record]"
SIMILAR_WINDOW = timedelta(days=7)
CLOSED = [str(status) for status in TERMINAL]


class LedgerPeriodClosed(Exception):
    """The accounting month was closed before the payment could be posted."""


class InvoiceRow(BaseModel):
    invoice_id: str
    submitted_by: str
    status: Status
    reason: str | None
    needs_role: Role | None
    vendor_id: str | None
    invoice_number: str | None
    invoice_date: date | None
    po_number: str | None
    currency: str | None
    total_minor: int | None
    created_at: datetime
    updated_at: datetime


class AuditEntry(BaseModel):
    event_key: str
    actor: str
    detail: dict[str, Any]
    created_at: datetime


COLUMNS = ", ".join(InvoiceRow.model_fields)


class Store:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def ping(self) -> None:
        await self._pool.execute("SELECT 1")

    async def seed(self, vendors: list[Vendor], orders: list[PurchaseOrder], closed: list[str]) -> None:
        async with self._pool.acquire() as connection, connection.transaction():
            await connection.executemany(
                "INSERT INTO vendors VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                [(v.vendor_id, v.name, v.iban, v.active, v.onboarded_on) for v in vendors],
            )
            await connection.executemany(
                "INSERT INTO purchase_orders VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                [(p.po_number, p.vendor_id, p.currency, p.amount_minor) for p in orders],
            )
            await connection.executemany(
                "INSERT INTO closed_periods VALUES ($1) ON CONFLICT DO NOTHING", [(p,) for p in closed]
            )

    async def _audit(
        self, connection: Connection, invoice_id: str, event_key: str, actor: str, detail: dict[str, Any]
    ) -> bool:
        """Append one entry. False means an earlier attempt already did this step."""
        inserted = await connection.fetchval(
            """INSERT INTO audit_log (invoice_id, event_key, actor, detail) VALUES ($1, $2, $3, $4)
               ON CONFLICT (invoice_id, event_key) DO NOTHING RETURNING true""",
            invoice_id,
            event_key,
            actor,
            json.dumps(detail),
        )
        return inserted is not None

    async def _set_status(
        self,
        connection: Connection,
        invoice_id: str,
        status: Status,
        reason: str | None = None,
        needs_role: Role | None = None,
    ) -> None:
        await connection.execute(
            """UPDATE invoices SET status = $2, reason = $3, needs_role = $4, updated_at = now()
               WHERE invoice_id = $1 AND status <> ALL($5::text[])""",
            invoice_id,
            status,
            reason,
            needs_role,
            CLOSED,
        )

    async def record(self, invoice_id: str, event_key: str, actor: str, detail: dict[str, Any]) -> bool:
        async with self._pool.acquire() as connection:
            return await self._audit(connection, invoice_id, event_key, actor, detail)

    async def receive(self, submission: Submission) -> None:
        async with self._pool.acquire() as connection, connection.transaction():
            await connection.execute(
                """INSERT INTO invoices (invoice_id, submitted_by, document) VALUES ($1, $2, $3)
                   ON CONFLICT (invoice_id) DO NOTHING""",
                submission.invoice_id,
                submission.submitted_by,
                submission.document,
            )
            await self._audit(connection, submission.invoice_id, "received", submission.submitted_by, {})

    async def claim(self, invoice_id: str, invoice: ExtractedInvoice) -> bool:
        """Save the extracted fields. False means a live copy of this invoice already exists."""
        try:
            await self._pool.execute(
                """UPDATE invoices SET vendor_id = $2, invoice_number = $3, invoice_date = $4, po_number = $5,
                       currency = $6, total_minor = $7, fingerprint = $8, updated_at = now()
                   WHERE invoice_id = $1""",
                invoice_id,
                invoice.vendor_id,
                invoice.invoice_number,
                invoice.invoice_date,
                invoice.po_number,
                invoice.currency,
                invoice.total_minor,
                fingerprint(invoice.vendor_id, invoice.invoice_number),
            )
        except asyncpg.UniqueViolationError:
            return False
        return True

    async def vendor(self, vendor_id: str) -> Vendor | None:
        row = await self._pool.fetchrow("SELECT * FROM vendors WHERE vendor_id = $1", vendor_id)
        return Vendor.model_validate(dict(row)) if row else None

    async def purchase_order(self, po_number: str) -> PurchaseOrder | None:
        row = await self._pool.fetchrow("SELECT * FROM purchase_orders WHERE po_number = $1", po_number)
        return PurchaseOrder.model_validate(dict(row)) if row else None

    async def has_similar(self, invoice_id: str, invoice: ExtractedInvoice) -> bool:
        found = await self._pool.fetchval(
            """SELECT EXISTS (SELECT 1 FROM invoices
               WHERE vendor_id = $1 AND total_minor = $2 AND invoice_date BETWEEN $3 AND $4
                 AND invoice_id <> $5
                 AND status IN ('received', 'awaiting_approval', 'paid', 'needs_attention'))""",
            invoice.vendor_id,
            invoice.total_minor,
            invoice.invoice_date - SIMILAR_WINDOW,
            invoice.invoice_date + SIMILAR_WINDOW,
            invoice_id,
        )
        return bool(found)

    async def reserve(self, invoice_id: str, po_number: str, amount_minor: int) -> bool:
        """Set budget aside on the purchase order. False means too little is left."""
        async with self._pool.acquire() as connection, connection.transaction():
            created = await connection.fetchval(
                """INSERT INTO po_reservations (invoice_id, po_number, amount_minor) VALUES ($1, $2, $3)
                   ON CONFLICT (invoice_id) DO NOTHING RETURNING true""",
                invoice_id,
                po_number,
                amount_minor,
            )
            if created is None:
                released = await connection.fetchval(
                    "SELECT released FROM po_reservations WHERE invoice_id = $1", invoice_id
                )
                return released is False
            updated = await connection.fetchval(
                """UPDATE purchase_orders SET reserved_minor = reserved_minor + $2
                   WHERE po_number = $1 AND reserved_minor + $2 <= amount_minor RETURNING true""",
                po_number,
                amount_minor,
            )
            if updated is None:
                await connection.execute(
                    "UPDATE po_reservations SET released = true WHERE invoice_id = $1", invoice_id
                )
            return updated is not None

    async def _release(self, connection: Connection, invoice_id: str) -> None:
        # The tombstone comes first, so a reservation attempt that is still in flight finds it and stops.
        await connection.execute(
            """INSERT INTO po_reservations (invoice_id, amount_minor, released) VALUES ($1, 0, true)
               ON CONFLICT DO NOTHING""",
            invoice_id,
        )
        await connection.execute(
            """WITH freed AS (UPDATE po_reservations SET released = true
                              WHERE invoice_id = $1 AND NOT released RETURNING po_number, amount_minor)
               UPDATE purchase_orders AS po SET reserved_minor = reserved_minor - freed.amount_minor
               FROM freed WHERE po.po_number = freed.po_number""",
            invoice_id,
        )

    async def auto_approve(
        self, invoice_id: str, vendor_id: str, amount_minor: int, limit_minor: int
    ) -> bool:
        """Use part of the vendor's allowance for the last 24 hours. False means a person must decide."""
        async with self._pool.acquire() as connection, connection.transaction():
            # One vendor at a time, so two invoices cannot both take the last of the allowance.
            await connection.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", vendor_id)
            if await connection.fetchval("SELECT true FROM auto_approvals WHERE invoice_id = $1", invoice_id):
                return True
            inserted = await connection.fetchval(
                """INSERT INTO auto_approvals (invoice_id, vendor_id, amount_minor)
                   SELECT $1, $2, $3::bigint WHERE $3 + (
                       SELECT coalesce(sum(amount_minor), 0) FROM auto_approvals
                       WHERE vendor_id = $2 AND approved_at > now() - interval '24 hours') <= $4
                   RETURNING true""",
                invoice_id,
                vendor_id,
                amount_minor,
                limit_minor,
            )
            return inserted is not None

    async def request_approval(self, invoice_id: str, role: Role, flags: list[str]) -> None:
        async with self._pool.acquire() as connection, connection.transaction():
            key = f"approval_requested:{role}"
            if await self._audit(connection, invoice_id, key, "system", {"flags": flags}):
                await self._set_status(
                    connection, invoice_id, Status.AWAITING_APPROVAL, ", ".join(flags), role
                )

    async def close_unpaid(self, invoice_id: str, status: Status, reason: str, actor: str) -> bool:
        """End an invoice without payment and give its purchase-order budget back, in one transaction.

        One that needs attention keeps its budget, because its money may be out.
        """
        async with self._pool.acquire() as connection, connection.transaction():
            if status != Status.NEEDS_ATTENTION:
                await self._release(connection, invoice_id)
            is_first = await self._audit(
                connection, invoice_id, "closed", actor, {"status": status, "reason": reason}
            )
            if is_first:
                await self._set_status(connection, invoice_id, status, reason)
            return is_first

    async def post_ledger(self, invoice_id: str, invoice: ExtractedInvoice, receipt: PaymentReceipt) -> bool:
        """Post the journal and mark the invoice paid, in one transaction."""
        period = f"{invoice.invoice_date:%Y-%m}"
        async with self._pool.acquire() as connection, connection.transaction():
            if not await self._audit(
                connection, invoice_id, "posted", "system", {"charge_id": receipt.charge_id, "period": period}
            ):
                return False
            if await connection.fetchval("SELECT true FROM closed_periods WHERE period = $1", period):
                raise LedgerPeriodClosed(f"accounting period {period} is closed")
            await connection.execute(
                """INSERT INTO ledger_journals
                       (invoice_id, charge_id, period, debit_account, credit_account, amount_minor, currency)
                   VALUES ($1, $2, $3, 'expense:purchases', 'asset:cash', $4, $5)""",
                invoice_id,
                receipt.charge_id,
                period,
                receipt.amount_minor,
                receipt.currency,
            )
            await self._set_status(connection, invoice_id, Status.PAID)
            return True

    async def notify(self, invoice_id: str, kind: str, recipient: str) -> None:
        """Stand-in for email: the message is a row, sent at most once per kind."""
        await self._pool.execute(
            """INSERT INTO notifications (invoice_id, kind, recipient) VALUES ($1, $2, $3)
               ON CONFLICT DO NOTHING""",
            invoice_id,
            kind,
            recipient,
        )

    async def get(self, invoice_id: str) -> InvoiceRow | None:
        row = await self._pool.fetchrow(
            f"SELECT {COLUMNS} FROM invoices WHERE invoice_id = $1",  # noqa: S608 - fixed column names
            invoice_id,
        )
        return InvoiceRow.model_validate(dict(row)) if row else None

    async def audit(self, invoice_id: str) -> list[AuditEntry]:
        rows = await self._pool.fetch(
            """SELECT event_key, actor, detail, created_at FROM audit_log
               WHERE invoice_id = $1 ORDER BY audit_id""",
            invoice_id,
        )
        return [AuditEntry.model_validate({**row, "detail": json.loads(row["detail"])}) for row in rows]

    async def list_invoices(
        self, status: Status | None, after: str, limit: int, submitted_by: str | None = None
    ) -> list[InvoiceRow]:
        rows = await self._pool.fetch(
            f"""SELECT {COLUMNS} FROM invoices
                WHERE ($1::text IS NULL OR status = $1) AND invoice_id > $2
                  AND ($4::text IS NULL OR submitted_by = $4)
                ORDER BY invoice_id LIMIT $3""",  # noqa: S608 - fixed column names
            status,
            after,
            limit,
            submitted_by,
        )
        return [InvoiceRow.model_validate(dict(row)) for row in rows]

    async def journals(self) -> list[dict[str, Any]]:
        rows = await self._pool.fetch(
            "SELECT invoice_id, charge_id, amount_minor, currency FROM ledger_journals ORDER BY journal_id"
        )
        return [dict(row) for row in rows]
