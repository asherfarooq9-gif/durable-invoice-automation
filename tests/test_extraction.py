import pytest
from hypothesis import given
from hypothesis import strategies as st

from invoiceflow.domain import LineItem
from invoiceflow.extraction import ExtractionError, TextInvoiceExtractor

GOOD = """INVOICE
Vendor: V-ACME
Invoice No: INV-2026-0001
Date: 2026-12-01
PO: PO-1001
Currency: EUR
IBAN: DE00 1111 2222
Line: Paper, A4 | 10 | 12.50
Line: Toner | 1 | 80.00
Tax: 20.50
Total: 225.50
"""


def test_reads_every_field_with_money_in_minor_units() -> None:
    invoice = TextInvoiceExtractor().extract(GOOD)

    assert invoice.vendor_id == "V-ACME"
    assert invoice.invoice_number == "INV-2026-0001"
    assert invoice.invoice_date.isoformat() == "2026-12-01"
    assert invoice.po_number == "PO-1001"
    assert invoice.iban == "DE0011112222"
    assert invoice.lines == [
        LineItem(description="Paper, A4", quantity=10, unit_price_minor=1250),
        LineItem(description="Toner", quantity=1, unit_price_minor=8000),
    ]
    assert (invoice.tax_minor, invoice.total_minor) == (2050, 22550)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("Total: 225.50\n", "", "missing field: Total"),
        ("Total: 225.50", "Total: 225.505", "invalid amount"),
        ("Total: 225.50", "Total: NaN", "invalid amount"),
        ("Total: 225.50", "Total: 1e9", "invalid amount"),
        ("Total: 225.50", "Total: 5.00\nTotal: 225.50", "repeated field: Total"),
        ("Date: 2026-12-01", "Date: yesterday", "invalid date"),
        ("Currency: EUR", "Currency: JPY", "invalid invoice"),
        ("| 10 |", "| ten |", "invalid line"),
        ("| 10 |", "| 0 |", "invalid invoice"),
        ("INVOICE\n", "RECEIPT\n", "not an invoice"),
    ],
)
def test_rejects_documents_it_cannot_read_safely(old: str, new: str, message: str) -> None:
    with pytest.raises(ExtractionError, match=message):
        TextInvoiceExtractor().extract(GOOD.replace(old, new))


@given(st.text(max_size=300))
def test_arbitrary_text_only_ever_raises_extraction_error(text: str) -> None:
    with pytest.raises(ExtractionError):
        TextInvoiceExtractor().extract("INVOICE\n" + text)
