"""The steps that touch the outside world. Temporal may run any of them more than once."""

from typing import cast

from prometheus_client import Counter
from temporalio import activity
from temporalio.exceptions import ApplicationError

from invoiceflow.domain import (
    CheckResult,
    Decision,
    ExtractedInvoice,
    PaymentReceipt,
    Role,
    Status,
    Submission,
)
from invoiceflow.extraction import ExtractionError, Extractor, TextInvoiceExtractor
from invoiceflow.payments import PaymentClient, PaymentDeclined, PaymentRefused, PaymentUncertain
from invoiceflow.rules import decision_refusal, match_purchase_order, risk_flags, validation_errors
from invoiceflow.store import LedgerPeriodClosed, Store

CLOSED = Counter("invoices_closed_total", "Invoices that reached a final status", ["status"])
PAYMENTS = Counter("payment_attempts_total", "Calls to the payment provider", ["outcome"])


def permanent(error: Exception) -> ApplicationError:
    """Tell Temporal that trying again cannot help. The type name is what the workflow reacts to."""
    return ApplicationError(str(error), type=type(error).__name__, non_retryable=True)


def payment_key(invoice_id: str) -> str:
    """The same for every attempt, on every worker. This is what makes a repeated payment harmless."""
    return f"pay-{invoice_id}"


class Activities:
    def __init__(
        self,
        store: Store,
        payments: PaymentClient,
        auto_approve_limit_minor: int,
        auto_approve_daily_limit_minor: int,
        extractor: Extractor | None = None,
    ) -> None:
        self._store = store
        self._payments = payments
        self._limit = auto_approve_limit_minor
        self._daily_limit = auto_approve_daily_limit_minor
        self._extractor = extractor or TextInvoiceExtractor()

    @activity.defn
    async def receive_invoice(self, submission: Submission) -> None:
        await self._store.receive(submission)

    @activity.defn
    async def extract_invoice(self, submission: Submission) -> ExtractedInvoice:
        try:
            invoice = self._extractor.extract(submission.document)
        except ExtractionError as error:
            raise permanent(error) from error
        await self._store.record(submission.invoice_id, "extracted", "system", {})
        return invoice

    @activity.defn
    async def validate_invoice(self, invoice_id: str, invoice: ExtractedInvoice) -> CheckResult:
        errors = validation_errors(invoice, activity.info().scheduled_time.date())
        if errors:
            return CheckResult(status=Status.REJECTED, reject_reason=", ".join(errors))
        if not await self._store.claim(invoice_id, invoice):
            return CheckResult(status=Status.DUPLICATE, reject_reason="same vendor and invoice number")
        await self._store.record(invoice_id, "validated", "system", {})
        return CheckResult()

    @activity.defn
    async def match_invoice(self, invoice_id: str, invoice: ExtractedInvoice) -> CheckResult:
        order = await self._store.purchase_order(invoice.po_number)
        reason = match_purchase_order(invoice, order, await self._store.vendor(invoice.vendor_id))
        if reason is None and not await self._store.reserve(
            invoice_id, invoice.po_number, invoice.total_minor
        ):
            reason = "po_budget_exceeded"
        if reason:
            return CheckResult(status=Status.REJECTED, reject_reason=reason)
        await self._store.record(invoice_id, "matched", "system", {"po_number": invoice.po_number})
        return CheckResult()

    @activity.defn
    async def assess_risk(self, invoice_id: str, invoice: ExtractedInvoice) -> CheckResult:
        vendor = await self._store.vendor(invoice.vendor_id)
        if vendor is None:
            return CheckResult(status=Status.REJECTED, reject_reason="unknown_vendor")
        flags = risk_flags(
            invoice,
            vendor,
            has_similar=await self._store.has_similar(invoice_id, invoice),
            auto_approve_limit_minor=self._limit,
            today=activity.info().scheduled_time.date(),
        )
        if not flags and not await self._store.auto_approve(
            invoice_id, vendor.vendor_id, invoice.total_minor, self._daily_limit
        ):
            flags = ["vendor_daily_limit"]
        await self._store.record(invoice_id, "risk_assessed", "system", {"flags": flags})
        return CheckResult(flags=flags)

    @activity.defn
    async def request_approval(self, invoice_id: str, role: Role, flags: list[str]) -> None:
        await self._store.request_approval(invoice_id, role, flags)

    @activity.defn
    async def record_decision(
        self, invoice_id: str, number: int, decision: Decision, refused: str | None
    ) -> None:
        """Used only by invoices that were already waiting when `apply_decision` was released."""
        detail = {"approved": decision.approved, "comment": decision.comment, "refused": refused}
        await self._store.record(invoice_id, f"decision:{number}", decision.decided_by, detail)

    @activity.defn
    async def apply_decision(
        self, invoice_id: str, submitted_by: str, number: int, decision: Decision, needs_role: Role
    ) -> str | None:
        """Check who may decide and record the answer. Returns the reason for a refusal, or None."""
        refused = decision_refusal(decision, submitted_by=submitted_by, needs_role=needs_role)
        detail = {"approved": decision.approved, "comment": decision.comment, "refused": refused}
        key = f"decision:{number}"
        if await self._store.record(invoice_id, key, decision.decided_by, detail):
            return refused
        # An earlier attempt recorded an answer. That answer counts, even if the rule has changed since.
        recorded = next(entry for entry in await self._store.audit(invoice_id) if entry.event_key == key)
        return cast(str | None, recorded.detail["refused"])

    @activity.defn
    async def recheck_vendor(self, invoice_id: str, invoice: ExtractedInvoice) -> CheckResult:
        """Approval can take days. A vendor blocked in the meantime must not be paid."""
        vendor = await self._store.vendor(invoice.vendor_id)
        if vendor is None or not vendor.active:
            return CheckResult(status=Status.REJECTED, reject_reason="inactive_vendor")
        await self._store.record(invoice_id, "vendor_rechecked", "system", {})
        return CheckResult()

    @activity.defn
    async def pay_invoice(self, invoice_id: str, invoice: ExtractedInvoice) -> PaymentReceipt:
        vendor = await self._store.vendor(invoice.vendor_id)
        if vendor is None:
            raise permanent(PaymentRefused("vendor no longer exists"))
        try:
            receipt = await self._payments.charge(
                payment_key(invoice_id),
                reference=invoice_id,
                amount_minor=invoice.total_minor,
                currency=invoice.currency,
                iban=vendor.iban,  # never the account printed on the invoice
            )
        except (PaymentDeclined, PaymentRefused) as error:
            PAYMENTS.labels(type(error).__name__).inc()
            raise permanent(error) from error
        except PaymentUncertain:
            PAYMENTS.labels("PaymentUncertain").inc()
            raise
        PAYMENTS.labels("captured").inc()
        await self._store.record(invoice_id, "payment_captured", "system", {"charge_id": receipt.charge_id})
        return receipt

    @activity.defn
    async def void_payment(self, invoice_id: str) -> str:
        try:
            state = await self._payments.void(payment_key(invoice_id))
        except PaymentRefused as error:
            raise permanent(error) from error
        await self._store.record(invoice_id, "payment_voided", "system", {"state": state})
        return state

    @activity.defn
    async def post_to_ledger(
        self, invoice_id: str, invoice: ExtractedInvoice, receipt: PaymentReceipt
    ) -> None:
        if (receipt.amount_minor, receipt.currency) != (invoice.total_minor, invoice.currency):
            raise permanent(PaymentRefused("receipt does not match the invoice amount"))
        try:
            is_first = await self._store.post_ledger(invoice_id, invoice, receipt)
        except LedgerPeriodClosed as error:
            raise permanent(error) from error
        if is_first:
            CLOSED.labels(Status.PAID).inc()

    @activity.defn
    async def close_unpaid(self, invoice_id: str, status: Status, reason: str, actor: str) -> None:
        if await self._store.close_unpaid(invoice_id, status, reason, actor):
            CLOSED.labels(status).inc()

    @activity.defn
    async def notify(self, invoice_id: str, kind: str, recipient: str) -> None:
        await self._store.notify(invoice_id, kind, recipient)
