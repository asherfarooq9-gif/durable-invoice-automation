"""Synthetic invoices with known correct outcomes. Every vendor, amount and account here is invented."""

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from invoiceflow.domain import PurchaseOrder, Vendor

VENDOR_ID, BLOCKED_VENDOR_ID, PO_NUMBER, BLOCKED_PO_NUMBER = "V-ACME", "V-BLOCKED", "PO-1001", "PO-1002"
# Share of each scenario in a batch, in percent.
SCENARIOS = {
    "auto_pay": 40,
    "approve": 24,
    "self_approve": 5,
    "reject": 5,
    "duplicate": 8,
    "bad_total": 5,
    "unknown_po": 4,
    "declined": 4,
    "closed_period": 5,
}
NEEDS_APPROVAL = {"approve", "reject", "self_approve"}


@dataclass(frozen=True)
class Case:
    scenario: str
    submission_key: str
    invoice_number: str
    document: str


def vendors(tag: str = "") -> list[Vendor]:
    """`tag` gives a batch its own vendors, so repeated runs cannot influence each other."""
    since = date(2020, 1, 1)
    return [
        Vendor(
            vendor_id=VENDOR_ID + tag,
            name="Acme (synthetic)",
            iban="XX001111",
            active=True,
            onboarded_on=since,
        ),
        # The fake payment provider declines any account ending in 0000.
        Vendor(
            vendor_id=BLOCKED_VENDOR_ID + tag,
            name="Blocked (synthetic)",
            iban="XX000000",
            active=True,
            onboarded_on=since,
        ),
    ]


def purchase_orders(tag: str = "") -> list[PurchaseOrder]:
    return [
        PurchaseOrder(po_number=number + tag, vendor_id=vendor + tag, currency="EUR", amount_minor=10**11)
        for number, vendor in ((PO_NUMBER, VENDOR_ID), (BLOCKED_PO_NUMBER, BLOCKED_VENDOR_ID))
    ]


def closed_period(today: date) -> str:
    return f"{today - timedelta(days=60):%Y-%m}"


def money(minor: int) -> str:
    return f"{minor // 100}.{minor % 100:02d}"


def render(scenario: str, number: str, index: int, today: date, rng: random.Random, tag: str) -> str:
    blocked = scenario == "declined"
    # Everything except `price` is a multiple of 100.00, so totals never repeat within a batch (up to 4,000
    # invoices) and the "possible duplicate" rule cannot fire by accident.
    price = (200_000 if scenario in NEEDS_APPROVAL else 1_000) + index
    quantity, tax = rng.randint(1, 3), rng.randint(0, 3) * 10_000
    total = quantity * 10_000 + price + tax + (5_000 if scenario == "bad_total" else 0)
    age = 60 if scenario == "closed_period" else rng.randint(0, 20)
    po = "PO-MISSING" if scenario == "unknown_po" else (BLOCKED_PO_NUMBER if blocked else PO_NUMBER) + tag
    return "\n".join(
        [
            "INVOICE",
            f"Vendor: {BLOCKED_VENDOR_ID if blocked else VENDOR_ID}{tag}",
            f"Invoice No: {number}",
            f"Date: {today - timedelta(days=age)}",
            f"PO: {po}",
            "Currency: EUR",
            f"IBAN: {'XX000000' if blocked else 'XX001111'}",
            f"Line: Synthetic goods | {quantity} | 100.00",
            f"Line: Synthetic delivery | 1 | {money(price)}",
            f"Tax: {money(tax)}",
            f"Total: {money(total)}",
        ]
    )


def build_batch(size: int, seed: int, today: date | None = None, tag: str = "") -> list[Case]:
    if size < 100:
        raise ValueError("a batch needs at least 100 invoices to include every scenario")
    day = today or datetime.now(UTC).date()
    rng = random.Random(seed)  # noqa: S311 - repeatable test data, not security
    names = [name for name, percent in SCENARIOS.items() for _ in range(size * percent // 100)]
    names += ["auto_pay"] * (size - len(names))
    rng.shuffle(names)
    first = names.index("auto_pay")
    names[0], names[first] = names[first], names[0]  # a duplicate always has something to repeat
    cases: list[Case] = []
    unused_originals: list[Case] = []
    for index, name in enumerate(names):
        key = f"batch-{seed}-{index:04d}"
        if name == "duplicate" and unused_originals:
            original = unused_originals.pop(rng.randrange(len(unused_originals)))
            cases.append(Case(name, key, original.invoice_number, original.document))
            continue
        scenario = "auto_pay" if name == "duplicate" else name
        number = f"INV-{seed}-{index:04d}"
        case = Case(scenario, key, number, render(scenario, number, index, day, rng, tag))
        cases.append(case)
        if scenario == "auto_pay":
            unused_originals.append(case)
    return cases
