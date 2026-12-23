from collections import Counter

from invoiceflow.extraction import TextInvoiceExtractor
from invoiceflow.synthetic import build_batch


def test_batch_is_deterministic_and_covers_every_scenario() -> None:
    batch = build_batch(100, seed=7)

    assert batch == build_batch(100, seed=7)
    assert batch != build_batch(100, seed=8)
    assert len(batch) == 100
    counts = Counter(case.scenario for case in batch)
    assert set(counts) == {
        "auto_pay", "approve", "reject", "self_approve", "duplicate",
        "bad_total", "unknown_po", "declined", "closed_period",
    }  # fmt: skip
    assert len({case.submission_key for case in batch}) == 100


def test_every_document_parses_and_duplicates_repeat_an_earlier_invoice() -> None:
    seen: set[str] = set()
    for case in build_batch(100, seed=7):
        number = TextInvoiceExtractor().extract(case.document).invoice_number
        assert (number in seen) == (case.scenario == "duplicate")
        seen.add(number)


def test_amounts_never_repeat_except_in_duplicates() -> None:
    extractor = TextInvoiceExtractor()
    cases = [case for case in build_batch(300, seed=1) if case.scenario != "duplicate"]
    assert len({extractor.extract(case.document).total_minor for case in cases}) == len(cases)
