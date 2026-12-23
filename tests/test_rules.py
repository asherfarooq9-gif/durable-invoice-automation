from datetime import date, timedelta

import pytest

from invoiceflow.domain import Decision, ExtractedInvoice, LineItem, PurchaseOrder, Role, Vendor
from invoiceflow.rules import (
    decision_refusal,
    fingerprint,
    match_purchase_order,
    risk_flags,
    validation_errors,
)

TODAY = date(2026, 12, 20)
VENDOR = Vendor(vendor_id="V-1", name="Acme", iban="DE1", active=True, onboarded_on=date(2020, 1, 1))
PO = PurchaseOrder(po_number="PO-1", vendor_id="V-1", currency="EUR", amount_minor=100_000)


def invoice(**changes: object) -> ExtractedInvoice:
    base = ExtractedInvoice(
        vendor_id="V-1",
        invoice_number="INV-1",
        invoice_date=date(2026, 12, 1),
        po_number="PO-1",
        currency="EUR",
        iban="DE1",
        lines=[LineItem(description="x", quantity=2, unit_price_minor=1000)],
        tax_minor=400,
        total_minor=2400,
    )
    return base.model_copy(update=changes)


def test_correct_invoice_has_no_validation_errors() -> None:
    assert validation_errors(invoice(), TODAY) == []


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        ({"total_minor": 2401}, "total_mismatch"),
        ({"invoice_date": TODAY + timedelta(days=1)}, "future_date"),
        ({"lines": [], "total_minor": 400}, "no_lines"),
    ],
)
def test_validation_errors(changes: dict[str, object], code: str) -> None:
    assert validation_errors(invoice(**changes), TODAY) == [code]


@pytest.mark.parametrize(
    ("po", "vendor", "code"),
    [
        (None, VENDOR, "unknown_po"),
        (PO, None, "unknown_vendor"),
        (PO, VENDOR.model_copy(update={"active": False}), "inactive_vendor"),
        (PO.model_copy(update={"vendor_id": "V-2"}), VENDOR, "po_vendor_mismatch"),
        (PO.model_copy(update={"currency": "USD"}), VENDOR, "po_currency_mismatch"),
        (PO, VENDOR, None),
    ],
)
def test_purchase_order_match(po: PurchaseOrder | None, vendor: Vendor | None, code: str | None) -> None:
    assert match_purchase_order(invoice(), po, vendor) == code


def flags(inv: ExtractedInvoice, vendor: Vendor = VENDOR, similar: bool = False) -> list[str]:
    return risk_flags(inv, vendor, has_similar=similar, auto_approve_limit_minor=2400, today=TODAY)


def test_small_known_invoice_needs_no_human() -> None:
    assert flags(invoice()) == []


def test_each_risk_is_flagged() -> None:
    assert flags(invoice(total_minor=2401)) == ["over_auto_approve_limit"]
    assert flags(invoice(iban="DE2")) == ["bank_details_differ"]
    assert flags(invoice(), similar=True) == ["possible_duplicate"]
    assert flags(invoice(), VENDOR.model_copy(update={"onboarded_on": TODAY})) == ["new_vendor"]
    assert flags(invoice(invoice_date=TODAY - timedelta(days=181))) == ["old_invoice"]


def test_fingerprint_ignores_formatting_but_not_vendor() -> None:
    same = {fingerprint("V-1", n) for n in ("INV-001", "inv 001", "INV/001 ")}
    assert len(same) == 1
    assert fingerprint("V-2", "INV-001") not in same
    assert fingerprint("V-1", "INV-01") not in same


@pytest.mark.parametrize(
    ("who", "roles", "needs", "expected"),
    [
        ("ann", [Role.APPROVER], Role.APPROVER, None),
        ("max", [Role.MANAGER], Role.APPROVER, None),
        ("max", [Role.MANAGER], Role.MANAGER, None),
        ("ann", [Role.APPROVER], Role.MANAGER, "needs_manager"),
        ("bob", [Role.SUBMITTER], Role.APPROVER, "needs_approver"),
        ("sam", [Role.SUBMITTER, Role.APPROVER, Role.MANAGER], Role.APPROVER, "submitter_cannot_decide"),
        ("SAM", [Role.MANAGER], Role.APPROVER, "submitter_cannot_decide"),
    ],
)
def test_who_may_decide(who: str, roles: list[Role], needs: Role, expected: str | None) -> None:
    decision = Decision(approved=True, decided_by=who, roles=roles)
    assert decision_refusal(decision, submitted_by="sam", needs_role=needs) == expected
