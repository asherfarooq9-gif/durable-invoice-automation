"""Compare three sources: our invoices, our ledger and the provider's own settlement list.

`python -m invoiceflow.reconcile` prints the result and exits with 1 if anything disagrees.
"""

import asyncio
import logging
import sys
from collections import Counter

import httpx
from pydantic import BaseModel, computed_field

from invoiceflow.domain import TERMINAL, Status
from invoiceflow.payments import Charge, PaymentClient
from invoiceflow.store import Store

PROBLEMS = (
    "double_payments",
    "paid_without_charge",
    "paid_without_journal",
    "charged_but_not_paid",
    "amount_mismatches",
    "unfinished",
)
logger = logging.getLogger(__name__)


class InvoiceFact(BaseModel):
    invoice_id: str
    status: Status
    total_minor: int | None


class JournalFact(BaseModel):
    invoice_id: str
    charge_id: str
    amount_minor: int


class Report(BaseModel):
    invoices: int
    ledger_total_minor: int
    provider_net_minor: int
    double_payments: list[str]
    paid_without_charge: list[str]
    paid_without_journal: list[str]
    charged_but_not_paid: list[str]
    amount_mismatches: list[str]
    unfinished: list[str]

    @computed_field  # type: ignore[prop-decorator]
    @property
    def is_clean(self) -> bool:
        has_problem = any(getattr(self, name) for name in PROBLEMS)
        return not has_problem and self.ledger_total_minor == self.provider_net_minor


def reconcile(invoices: list[InvoiceFact], journals: list[JournalFact], charges: list[Charge]) -> Report:
    held = [charge for charge in charges if charge.state == "captured"]
    charge_count = Counter(charge.reference or "" for charge in held)
    charged = {(charge.reference, charge.charge_id): charge.amount_minor for charge in held}
    paid = {invoice.invoice_id: invoice.total_minor for invoice in invoices if invoice.status == Status.PAID}
    posted = {journal.invoice_id: journal for journal in journals}
    mismatched = {
        invoice_id
        for invoice_id, journal in posted.items()
        if (invoice_id, journal.charge_id) in charged
        and not charged[invoice_id, journal.charge_id] == journal.amount_minor == paid.get(invoice_id)
    }
    return Report(
        invoices=len(invoices),
        ledger_total_minor=sum(journal.amount_minor for journal in journals),
        provider_net_minor=sum(charge.amount_minor for charge in held),
        double_payments=sorted(ref for ref, count in charge_count.items() if count > 1),
        paid_without_charge=sorted(paid.keys() - charge_count.keys()),
        paid_without_journal=sorted(paid.keys() - posted.keys()),
        charged_but_not_paid=sorted(charge_count.keys() - paid.keys()),
        amount_mismatches=sorted(mismatched),
        unfinished=sorted(i.invoice_id for i in invoices if i.status not in TERMINAL),
    )


async def reconcile_live(store: Store, payments: PaymentClient) -> Report:
    """The provider is read first: a payment made in between shows up as a problem, never hides one."""
    charges = await payments.settlement()
    invoices: list[InvoiceFact] = []
    while page := await store.list_invoices(None, invoices[-1].invoice_id if invoices else "", 500):
        invoices += [InvoiceFact(**row.model_dump(include=set(InvoiceFact.model_fields))) for row in page]
    journals = [JournalFact.model_validate(row) for row in await store.journals()]
    return reconcile(invoices, journals, charges)


async def main() -> int:  # pragma: no cover - run by the end-to-end job
    from invoiceflow.config import WorkerSettings
    from invoiceflow.db import create_pool

    settings = WorkerSettings()
    async with (
        create_pool(settings.database_url.get_secret_value()) as pool,
        httpx.AsyncClient(base_url=settings.provider_url) as http,
    ):
        client = PaymentClient(http, settings.provider_api_key.get_secret_value(), timeout_seconds=30)
        report = await reconcile_live(Store(pool), client)
    sys.stdout.write(report.model_dump_json(indent=2) + "\n")
    return 0 if report.is_clean else 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(asyncio.run(main()))
