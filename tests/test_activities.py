from dataclasses import replace
from datetime import UTC, datetime

import asyncpg
import httpx
import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from invoiceflow.activities import Activities
from invoiceflow.domain import CheckResult, Decision, PaymentReceipt, Role, Status
from invoiceflow.payments import PaymentClient
from invoiceflow.provider import Fault, create_provider
from invoiceflow.reconcile import reconcile_live
from invoiceflow.store import Store
from tests.conftest import extracted, submission


def environment() -> ActivityEnvironment:
    env = ActivityEnvironment()
    env.info = replace(env.info, scheduled_time=datetime.now(UTC))
    return env


@pytest.fixture
def activities(store: Store, pool: asyncpg.Pool) -> Activities:
    app = create_provider(pool, "k", lambda key, attempt: Fault.NONE, hang_seconds=0)
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://provider")
    return Activities(
        store,
        PaymentClient(http, "k", timeout_seconds=2),
        auto_approve_limit_minor=100_000,
        auto_approve_daily_limit_minor=300_000,
    )


async def test_clean_invoice_passes_every_check_and_is_paid(activities: Activities, store: Store) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    invoice = await run(activities.extract_invoice, submission())
    for check in (activities.validate_invoice, activities.match_invoice, activities.assess_risk):
        assert await run(check, "inv-1", invoice) == CheckResult()
    receipt = await run(activities.pay_invoice, "inv-1", invoice)
    await run(activities.post_to_ledger, "inv-1", invoice, receipt)
    await run(activities.notify, "inv-1", "paid", "sam")

    row = await store.get("inv-1")
    assert row is not None and row.status == Status.PAID
    assert [e.event_key for e in await store.audit("inv-1")] == [
        "received", "extracted", "validated", "matched", "risk_assessed", "payment_captured", "posted",
    ]  # fmt: skip


async def test_unreadable_document_is_not_retried(activities: Activities) -> None:
    bad = submission().model_copy(update={"document": "hello"})
    with pytest.raises(ApplicationError, match="not an invoice") as caught:
        await environment().run(activities.extract_invoice, bad)
    assert caught.value.non_retryable and caught.value.type == "ExtractionError"


async def test_bad_total_and_second_copy_are_stopped(activities: Activities) -> None:
    run = environment().run
    for invoice_id in ("a", "b", "c"):
        await run(activities.receive_invoice, submission(invoice_id))
    bad = await run(activities.validate_invoice, "a", extracted("bad_total"))
    assert (bad.status, bad.reject_reason) == (Status.REJECTED, "total_mismatch")
    assert await run(activities.validate_invoice, "b", extracted()) == CheckResult()
    assert (await run(activities.validate_invoice, "c", extracted())).status == Status.DUPLICATE


@pytest.mark.parametrize(
    ("scenario", "amount", "reason"),
    [("unknown_po", 100, "unknown_po"), ("auto_pay", 10**11 + 1, "po_budget_exceeded")],
)
async def test_unmatched_invoice_is_rejected(
    activities: Activities, scenario: str, amount: int, reason: str
) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    result = await run(activities.match_invoice, "inv-1", extracted(scenario, total_minor=amount))
    assert (result.status, result.reject_reason) == (Status.REJECTED, reason)


async def test_money_goes_to_the_vendor_record_not_the_invoice(activities: Activities) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    invoice = extracted(iban="XX990000")  # the provider would decline this account
    assert (await run(activities.assess_risk, "inv-1", invoice)).flags == ["bank_details_differ"]
    assert (await run(activities.pay_invoice, "inv-1", invoice)).amount_minor == invoice.total_minor


@pytest.mark.parametrize("scenario", ["declined"])
async def test_declined_payment_is_not_retried(activities: Activities, scenario: str) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    with pytest.raises(ApplicationError) as caught:
        await run(activities.pay_invoice, "inv-1", extracted(scenario))
    assert caught.value.non_retryable and caught.value.type == "PaymentDeclined"


async def test_closed_period_then_void_then_close_leaves_no_money_out(
    activities: Activities, store: Store
) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    invoice = extracted("closed_period")
    receipt = await run(activities.pay_invoice, "inv-1", invoice)
    with pytest.raises(ApplicationError) as caught:
        await run(activities.post_to_ledger, "inv-1", invoice, receipt)
    assert caught.value.non_retryable and caught.value.type == "LedgerPeriodClosed"
    assert await run(activities.void_payment, "inv-1") == "refunded"
    await run(activities.close_unpaid, "inv-1", Status.REFUNDED, "period closed", "system")
    row = await store.get("inv-1")
    assert row is not None and (row.status, row.reason) == (Status.REFUNDED, "period closed")


async def test_approval_events_are_recorded(activities: Activities, store: Store) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    await run(activities.request_approval, "inv-1", Role.APPROVER, ["over_auto_approve_limit"])
    decision = Decision(approved=True, decided_by="sam", roles=[Role.APPROVER])
    for _ in range(2):  # a retry gives the same answer and leaves one entry
        refused = await run(activities.apply_decision, "inv-1", "sam", 1, decision, Role.APPROVER)
        assert refused == "submitter_cannot_decide"
    row = await store.get("inv-1")
    assert row is not None and row.needs_role == Role.APPROVER
    last = (await store.audit("inv-1"))[-1]
    assert (last.actor, last.detail["refused"]) == ("sam", "submitter_cannot_decide")


async def test_posting_needs_a_receipt_for_the_same_amount(activities: Activities) -> None:
    receipt = PaymentReceipt(charge_id="x", amount_minor=1, currency="EUR")
    with pytest.raises(ApplicationError, match="does not match"):
        await environment().run(activities.post_to_ledger, "inv-1", extracted(), receipt)


async def test_live_reconciliation_reads_all_three_sources(
    activities: Activities, store: Store, pool: asyncpg.Pool
) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    invoice = await run(activities.extract_invoice, submission())
    await run(activities.validate_invoice, "inv-1", invoice)
    receipt = await run(activities.pay_invoice, "inv-1", invoice)
    payments = activities._payments
    assert (await reconcile_live(store, payments)).charged_but_not_paid == ["inv-1"]
    await run(activities.post_to_ledger, "inv-1", invoice, receipt)
    assert (await reconcile_live(store, payments)).is_clean


async def test_vendor_is_checked_again_after_a_long_wait(activities: Activities, pool: asyncpg.Pool) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    assert await run(activities.recheck_vendor, "inv-1", extracted()) == CheckResult()
    await pool.execute("UPDATE vendors SET active = false")
    result = await run(activities.recheck_vendor, "inv-1", extracted())
    assert (result.status, result.reject_reason) == (Status.REJECTED, "inactive_vendor")


async def test_a_retried_decision_keeps_the_answer_that_was_recorded(
    activities: Activities, store: Store
) -> None:
    """The rule may change between two attempts. What the audit log says must be what happened."""
    run = environment().run
    await run(activities.receive_invoice, submission())
    await store.record("inv-1", "decision:1", "ann", {"approved": True, "comment": "", "refused": "old_rule"})
    ann = Decision(approved=True, decided_by="ann", roles=[Role.APPROVER])
    assert await run(activities.apply_decision, "inv-1", "sam", 1, ann, Role.APPROVER) == "old_rule"


async def test_many_small_invoices_from_one_vendor_need_a_person(activities: Activities) -> None:
    run = environment().run
    found = []
    for number in range(4):
        await run(activities.receive_invoice, submission(f"inv-{number}"))
        small = extracted(total_minor=90_000 + number)
        found.append((await run(activities.assess_risk, f"inv-{number}", small)).flags)
    assert found == [[], [], [], ["vendor_daily_limit"]]


async def test_an_invoice_a_person_will_see_does_not_use_the_daily_allowance(
    activities: Activities, pool: asyncpg.Pool
) -> None:
    run = environment().run
    await run(activities.receive_invoice, submission())
    large = extracted(total_minor=100_001)
    assert (await run(activities.assess_risk, "inv-1", large)).flags == ["over_auto_approve_limit"]
    assert await pool.fetchval("SELECT count(*) FROM auto_approvals") == 0


async def test_a_refused_void_is_not_retried(activities: Activities) -> None:
    activities._payments._headers = {"Authorization": "Bearer wrong"}
    with pytest.raises(ApplicationError) as caught:
        await environment().run(activities.void_payment, "inv-1")
    assert caught.value.non_retryable and caught.value.type == "PaymentRefused"
