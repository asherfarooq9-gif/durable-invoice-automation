"""Business rules as pure functions: no clock, no database, no network."""

import re
from datetime import date, timedelta

from invoiceflow.domain import Decision, ExtractedInvoice, PurchaseOrder, Role, Vendor

NEW_VENDOR_PERIOD = timedelta(days=30)
OLD_INVOICE_AGE = timedelta(days=180)


def fingerprint(vendor_id: str, invoice_number: str) -> str:
    """Same vendor and same number, ignoring case and punctuation, means the same invoice."""
    return f"{vendor_id}:{re.sub(r'[^A-Z0-9]', '', invoice_number.upper())}"


def validation_errors(invoice: ExtractedInvoice, today: date) -> list[str]:
    computed = sum(line.quantity * line.unit_price_minor for line in invoice.lines) + invoice.tax_minor
    checks = {
        "no_lines": not invoice.lines,
        "total_mismatch": computed != invoice.total_minor,
        "future_date": invoice.invoice_date > today,
    }
    return [code for code, failed in checks.items() if failed]


def match_purchase_order(
    invoice: ExtractedInvoice, po: PurchaseOrder | None, vendor: Vendor | None
) -> str | None:
    """Return the reason the invoice cannot be matched, or None. Budget is checked by the reservation."""
    if vendor is None:
        return "unknown_vendor"
    if not vendor.active:
        return "inactive_vendor"
    if po is None:
        return "unknown_po"
    if po.vendor_id != invoice.vendor_id:
        return "po_vendor_mismatch"
    if po.currency != invoice.currency:
        return "po_currency_mismatch"
    return None


def risk_flags(
    invoice: ExtractedInvoice,
    vendor: Vendor,
    *,
    has_similar: bool,
    auto_approve_limit_minor: int,
    today: date,
) -> list[str]:
    checks = {
        "over_auto_approve_limit": invoice.total_minor > auto_approve_limit_minor,
        "bank_details_differ": invoice.iban != vendor.iban,
        "possible_duplicate": has_similar,
        "new_vendor": today - vendor.onboarded_on < NEW_VENDOR_PERIOD,
        "old_invoice": today - invoice.invoice_date > OLD_INVOICE_AGE,
    }
    return [code for code, raised in checks.items() if raised]


def decision_refusal(decision: Decision, *, submitted_by: str, needs_role: Role) -> str | None:
    """Separation of duties. Used by the API for a clear answer and by `apply_decision` as the real gate."""
    if decision.decided_by.casefold() == submitted_by.casefold():
        return "submitter_cannot_decide"
    if needs_role not in decision.roles and Role.MANAGER not in decision.roles:
        return f"needs_{needs_role}"
    return None
