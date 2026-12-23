import pytest

from invoiceflow.payments import Charge
from invoiceflow.reconcile import InvoiceFact, JournalFact, reconcile

PAID = InvoiceFact(invoice_id="i1", status="paid", total_minor=500)
JOURNAL = JournalFact(invoice_id="i1", charge_id="c1", amount_minor=500)
CHARGE = Charge(
    seq=1, charge_id="c1", reference="i1", amount_minor=500, currency="EUR", state="captured", requests=1
)


def test_matching_books_have_no_problems() -> None:
    report = reconcile([PAID], [JOURNAL], [CHARGE])
    assert report.is_clean
    assert report.ledger_total_minor == report.provider_net_minor == 500


@pytest.mark.parametrize(
    ("invoices", "journals", "charges", "problem"),
    [
        ([PAID], [JOURNAL], [CHARGE, CHARGE.model_copy(update={"charge_id": "c2"})], "double_payments"),
        ([PAID], [JOURNAL], [], "paid_without_charge"),
        ([PAID], [], [CHARGE], "paid_without_journal"),
        ([PAID.model_copy(update={"status": "rejected"})], [], [CHARGE], "charged_but_not_paid"),
        ([], [], [CHARGE], "charged_but_not_paid"),
        ([PAID], [JOURNAL.model_copy(update={"amount_minor": 499})], [CHARGE], "amount_mismatches"),
        ([PAID.model_copy(update={"status": "received"})], [], [], "unfinished"),
    ],
)
def test_each_kind_of_damage_is_reported(
    invoices: list[InvoiceFact], journals: list[JournalFact], charges: list[Charge], problem: str
) -> None:
    report = reconcile(invoices, journals, charges)
    assert not report.is_clean
    assert getattr(report, problem) == ["i1"]


def test_refunded_charge_counts_as_no_money_out() -> None:
    refunded = CHARGE.model_copy(update={"state": "refunded"})
    report = reconcile([PAID.model_copy(update={"status": "refunded"})], [], [refunded])
    assert report.is_clean
    assert report.provider_net_minor == 0
