from collections import Counter

from invoiceflow.extraction import TextInvoiceExtractor
from invoiceflow.synthetic import build_batch, purchase_orders, vendors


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


def test_two_tagged_batches_share_no_vendor_order_or_invoice() -> None:
    def names(seed: int) -> set[str]:
        batch = build_batch(100, seed, tag=f"-{seed}")
        found = [TextInvoiceExtractor().extract(case.document) for case in batch]
        known = {v.vendor_id for v in vendors(f"-{seed}")} | {
            p.po_number for p in purchase_orders(f"-{seed}")
        }
        used = {i.vendor_id for i in found} | {i.po_number for i in found} - {"PO-MISSING"}
        assert used == known
        return used | {i.invoice_number for i in found}

    assert not names(1) & names(2)
