"""Data shapes shared by the API, the workflow and the activities. Money is always integer minor units."""

from datetime import date, timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

Currency = Literal["EUR", "GBP", "USD"]
MinorUnits = Annotated[int, Field(ge=0, le=10**12)]
Code = Annotated[str, Field(min_length=1, max_length=64)]


class Status(StrEnum):
    RECEIVED = "received"
    AWAITING_APPROVAL = "awaiting_approval"
    PAID = "paid"
    REJECTED = "rejected"
    DUPLICATE = "duplicate"
    EXPIRED = "expired"
    PAYMENT_FAILED = "payment_failed"
    REFUNDED = "refunded"
    CANCELLED = "cancelled"
    NEEDS_ATTENTION = "needs_attention"  # stopped by an error that only a person can sort out


TERMINAL = frozenset(Status) - {Status.RECEIVED, Status.AWAITING_APPROVAL}


class Role(StrEnum):
    SUBMITTER = "submitter"
    APPROVER = "approver"
    MANAGER = "manager"


class Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)


class LineItem(Frozen):
    description: Annotated[str, Field(min_length=1, max_length=200)]
    quantity: Annotated[int, Field(gt=0, le=1_000_000)]
    unit_price_minor: MinorUnits


class ExtractedInvoice(Frozen):
    vendor_id: Code
    invoice_number: Annotated[str, Field(min_length=1, max_length=64, pattern=r"[A-Za-z0-9]")]
    invoice_date: date
    po_number: Code
    currency: Currency
    iban: Code
    lines: list[LineItem]
    tax_minor: MinorUnits
    total_minor: MinorUnits


class Vendor(Frozen):
    vendor_id: str
    name: str
    iban: str
    active: bool
    onboarded_on: date


class PurchaseOrder(Frozen):
    po_number: str
    vendor_id: str
    currency: str
    amount_minor: int


class ApprovalPolicy(Frozen):
    """Travels in the workflow input, so changing the defaults never affects invoices already in flight."""

    reminder_every: timedelta = timedelta(hours=24)
    escalate_after: timedelta = timedelta(hours=72)
    expire_after_escalation: timedelta = timedelta(hours=72)


class Submission(Frozen):
    invoice_id: str
    submitted_by: str
    document: str
    policy: ApprovalPolicy = ApprovalPolicy()


class Decision(Frozen):
    approved: bool
    decided_by: str
    roles: list[Role]
    comment: Annotated[str, Field(max_length=500)] = ""


class CheckResult(Frozen):
    """Outcome of the automatic checks. `reject_reason` set means stop; `flags` set means ask a human."""

    status: Status | None = None
    reject_reason: str | None = None
    flags: list[str] = []


class PaymentReceipt(Frozen):
    charge_id: str
    amount_minor: int
    currency: str
