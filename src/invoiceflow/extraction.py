"""Turn a document into structured data.

`Extractor` is the one seam an LLM or OCR service would fill. Whatever fills it is untrusted: its output is
checked again by `rules.py`, and money is always sent to the bank details in the vendor table.
"""

import re
from collections import defaultdict
from datetime import date
from typing import Protocol

from pydantic import ValidationError

from invoiceflow.domain import ExtractedInvoice, LineItem

AMOUNT = re.compile(r"(\d{1,9})\.(\d{2})", re.ASCII)
QUANTITY = re.compile(r"\d{1,7}", re.ASCII)
FIELDS = ("Vendor", "Invoice No", "Date", "PO", "Currency", "IBAN", "Tax", "Total")


class ExtractionError(ValueError):
    """The document cannot be read. Retrying will not help."""


class Extractor(Protocol):
    def extract(self, document: str) -> ExtractedInvoice: ...


def _minor(text: str) -> int:
    match = AMOUNT.fullmatch(text)
    if match is None:
        raise ExtractionError(f"invalid amount: {text[:40]!r}")
    return int(match[1]) * 100 + int(match[2])


def _date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError as error:
        raise ExtractionError(f"invalid date: {text[:40]!r}") from error


def _line(text: str) -> LineItem:
    parts = [part.strip() for part in text.rsplit("|", 2)]
    if len(parts) != 3 or QUANTITY.fullmatch(parts[1]) is None:
        raise ExtractionError(f"invalid line: {text[:40]!r}")
    return LineItem(description=parts[0], quantity=int(parts[1]), unit_price_minor=_minor(parts[2]))


def _read_fields(document: str) -> dict[str, list[str]]:
    header, *rows = document.strip().splitlines() or [""]
    if header.strip() != "INVOICE":
        raise ExtractionError("not an invoice")
    fields: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        name, _, value = row.partition(":")
        fields[name.strip()].append(value.strip())
    return fields


class TextInvoiceExtractor:
    """Deterministic parser for the synthetic `Name: value` invoices this project generates."""

    def extract(self, document: str) -> ExtractedInvoice:
        fields = _read_fields(document)
        for name in FIELDS:
            if not fields.get(name):
                raise ExtractionError(f"missing field: {name}")
            if len(fields[name]) > 1:
                raise ExtractionError(f"repeated field: {name}")
        one = {name: fields[name][0] for name in FIELDS}
        try:
            return ExtractedInvoice.model_validate(
                {
                    "vendor_id": one["Vendor"],
                    "invoice_number": one["Invoice No"],
                    "invoice_date": _date(one["Date"]),
                    "po_number": one["PO"],
                    "currency": one["Currency"],
                    "iban": one["IBAN"].replace(" ", ""),
                    "lines": [_line(text) for text in fields.get("Line", [])],
                    "tax_minor": _minor(one["Tax"]),
                    "total_minor": _minor(one["Total"]),
                }
            )
        except ValidationError as error:
            first = error.errors()[0]
            raise ExtractionError(f"invalid invoice: {first['loc']}: {first['msg']}") from error
