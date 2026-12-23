"""The real workflow, activities and SQL on Temporal's time-skipping server. Days of waiting take seconds.

Set HISTORY_DIR to save each run's event history. Those files feed `tests/test_replay.py`.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path

import asyncpg
import httpx
import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHandle
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment

from invoiceflow.activities import Activities
from invoiceflow.domain import ApprovalPolicy, Decision, Role, Status
from invoiceflow.main import build_worker
from invoiceflow.payments import PaymentClient
from invoiceflow.provider import Fault, FaultChooser, create_provider
from invoiceflow.reconcile import reconcile_live
from invoiceflow.store import Store
from invoiceflow.workflow import InvoiceWorkflow
from tests.conftest import submission

pytestmark = pytest.mark.integration
Handle = WorkflowHandle[InvoiceWorkflow, Status]
ANN = Decision(approved=True, decided_by="ann", roles=[Role.APPROVER])
MAX = Decision(approved=True, decided_by="max", roles=[Role.MANAGER])


class Harness:
    def __init__(self, env: WorkflowEnvironment, store: Store, pool: asyncpg.Pool) -> None:
        self.env, self.store, self.pool = env, store, pool
        self.fault: FaultChooser = lambda key, attempt: Fault.NONE
        app = create_provider(pool, "k", lambda key, attempt: self.fault(key, attempt), hang_seconds=0.5)
        http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://provider")
        self.payments = PaymentClient(http, "k", timeout_seconds=0.25)

    async def start(self, scenario: str) -> Handle:
        sent = submission(scenario=scenario).model_copy(
            update={"policy": ApprovalPolicy(reminder_every=timedelta(hours=24))}
        )
        return await self.env.client.start_workflow(
            InvoiceWorkflow.run, sent, id=sent.invoice_id, task_queue="test"
        )

    async def finish(self, handle: Handle, name: str) -> Status:
        result = await asyncio.wait_for(handle.result(), 90)
        if directory := os.environ.get("HISTORY_DIR"):
            history = await handle.fetch_history()
            Path(directory).mkdir(parents=True, exist_ok=True)  # noqa: ASYNC240 - test code
            Path(directory, f"{name}.json").write_text(history.to_json(), encoding="utf-8")  # noqa: ASYNC240
        row = await self.store.get("inv-1")
        assert row is not None and row.status == result
        return result

    async def until(self, sql: str) -> None:
        async with asyncio.timeout(30):
            while not await self.pool.fetchval(sql):  # noqa: ASYNC110 - polling a database
                await asyncio.sleep(0.02)

    async def until_waiting_for_a_person(self, handle: Handle) -> None:
        """The database says "awaiting approval" slightly before the workflow itself is idle.

        Cancelling in that gap makes the legacy time-skipping server reject the workflow's reply with
        ACTIVITY_UNKNOWN. `test_cancellation.py` covers cancelling at any moment, on the real server.
        """
        async with asyncio.timeout(30):
            last = None
            while last != EventType.EVENT_TYPE_TIMER_STARTED:
                last = (await handle.fetch_history()).events[-1].event_type
                await asyncio.sleep(0.02)

    async def events(self) -> list[str]:
        return [entry.event_key for entry in await self.store.audit("inv-1")]

    async def charge_states(self) -> list[str]:
        return [charge.state for charge in await self.payments.settlement()]

    async def reserved(self) -> int:
        return int(await self.pool.fetchval("SELECT sum(reserved_minor) FROM purchase_orders"))


@pytest.fixture
async def flow(store: Store, pool: asyncpg.Pool) -> AsyncIterator[Harness]:
    async with await WorkflowEnvironment.start_time_skipping(data_converter=pydantic_data_converter) as env:
        harness = Harness(env, store, pool)
        activities = Activities(
            store, harness.payments, auto_approve_limit_minor=100_000, auto_approve_daily_limit_minor=300_000
        )
        async with build_worker(env.client, activities, "test", max_activities=10):
            yield harness


async def test_small_invoice_is_paid_without_a_human(flow: Harness) -> None:
    assert await flow.finish(await flow.start("auto_pay"), "auto_pay") == Status.PAID
    assert await flow.charge_states() == ["captured"]


async def test_submitter_cannot_approve_even_by_signalling_directly(flow: Harness) -> None:
    handle = await flow.start("approve")
    own = Decision(approved=True, decided_by="sam", roles=[Role.APPROVER, Role.MANAGER])
    await handle.signal(InvoiceWorkflow.decide, own)
    await handle.signal(InvoiceWorkflow.decide, ANN)
    assert await flow.finish(handle, "approved") == Status.PAID
    decisions = [e for e in await flow.store.audit("inv-1") if e.event_key.startswith("decision")]
    assert [(e.actor, e.detail["refused"]) for e in decisions] == [
        ("sam", "submitter_cannot_decide"),
        ("ann", None),
    ]


async def test_rejection_releases_the_budget(flow: Harness) -> None:
    handle = await flow.start("reject")
    await handle.signal(InvoiceWorkflow.decide, ANN.model_copy(update={"approved": False}))
    assert await flow.finish(handle, "rejected") == Status.REJECTED
    assert (await flow.reserved(), await flow.charge_states()) == (0, [])


async def test_silence_brings_reminders_then_escalation_then_expiry(flow: Harness) -> None:
    assert await flow.finish(await flow.start("approve"), "expired") == Status.EXPIRED
    rows = await flow.pool.fetch("SELECT kind FROM notifications ORDER BY created_at")
    assert [row["kind"] for row in rows] == [
        "approval_needed:approver", "reminder:approver:1", "reminder:approver:2",
        "approval_needed:manager", "reminder:manager:1", "reminder:manager:2",
        "closed:expired",
    ]  # fmt: skip
    assert await flow.reserved() == 0


async def test_after_escalation_only_a_manager_can_approve(flow: Harness) -> None:
    handle = await flow.start("approve")
    await flow.until("SELECT true FROM invoices WHERE needs_role = 'approver'")
    await flow.env.sleep(timedelta(hours=73))
    await flow.until("SELECT true FROM invoices WHERE needs_role = 'manager'")
    await handle.signal(InvoiceWorkflow.decide, ANN)
    await handle.signal(InvoiceWorkflow.decide, MAX)
    assert await flow.finish(handle, "escalated") == Status.PAID
    refusals = [e.detail["refused"] for e in await flow.store.audit("inv-1") if "refused" in e.detail]
    assert refusals == ["needs_manager", None]


async def test_payment_is_refunded_when_the_ledger_period_is_closed(flow: Harness) -> None:
    assert await flow.finish(await flow.start("closed_period"), "refunded") == Status.REFUNDED
    assert (await flow.charge_states(), await flow.reserved()) == (["refunded"], 0)


async def test_declined_payment_closes_the_invoice(flow: Harness) -> None:
    assert await flow.finish(await flow.start("declined"), "declined") == Status.PAYMENT_FAILED
    assert (await flow.charge_states(), await flow.reserved()) == (["voided"], 0)


async def test_lost_replies_until_the_deadline_end_in_a_refund_not_a_guess(flow: Harness) -> None:
    flow.fault = lambda key, attempt: Fault.REPLY_LOST
    assert await flow.finish(await flow.start("auto_pay"), "never_answered") == Status.REFUNDED
    assert await flow.charge_states() == ["refunded"]


@pytest.mark.parametrize("fault", [Fault.UNAVAILABLE, Fault.TIMEOUT, Fault.REPLY_LOST, Fault.DUPLICATE])
async def test_one_charge_after_each_kind_of_fault(flow: Harness, fault: Fault) -> None:
    flow.fault = lambda key, attempt: fault if attempt == 1 else Fault.NONE
    assert await flow.finish(await flow.start("auto_pay"), f"fault_{fault}") == Status.PAID
    assert await flow.charge_states() == ["captured"]


async def test_cancel_while_waiting_undoes_the_reservation(flow: Harness) -> None:
    handle = await flow.start("approve")
    await flow.until_waiting_for_a_person(handle)
    await handle.cancel()
    assert await flow.finish(handle, "cancelled") == Status.CANCELLED
    assert (await flow.reserved(), await flow.charge_states()) == (0, [])


async def test_cancel_during_payment_is_too_late(flow: Harness) -> None:
    release = asyncio.Event()
    flow.fault = lambda key, attempt: Fault.NONE if release.is_set() else Fault.UNAVAILABLE
    handle = await flow.start("auto_pay")
    await flow.until("SELECT true FROM fake_provider.attempts WHERE attempts >= 2")
    await handle.cancel()
    await asyncio.sleep(0.5)
    release.set()
    assert await flow.finish(handle, "cancelled_too_late") == Status.PAID
    assert await flow.charge_states() == ["captured"]


async def test_unusable_documents_are_closed_with_a_reason(flow: Harness) -> None:
    sent = submission().model_copy(update={"document": "not an invoice at all"})
    handle: Handle = await flow.env.client.start_workflow(
        InvoiceWorkflow.run, sent, id="inv-1", task_queue="test"
    )
    assert await flow.finish(handle, "unreadable") == Status.REJECTED
    assert "closed" in await flow.events()


async def test_vendor_blocked_while_waiting_is_not_paid(flow: Harness) -> None:
    handle = await flow.start("approve")
    await flow.until("SELECT true FROM invoices WHERE status = 'awaiting_approval'")
    await flow.pool.execute("UPDATE vendors SET active = false")
    await handle.signal(InvoiceWorkflow.decide, ANN)
    assert await flow.finish(handle, "vendor_blocked") == Status.REJECTED
    assert (await flow.charge_states(), await flow.reserved()) == ([], 0)


def broken(*_: object, **__: object) -> None:
    raise TypeError("a bug in this release")


async def test_a_bug_before_payment_ends_visibly_instead_of_retrying(
    flow: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(flow.store, "purchase_order", broken)
    assert await flow.finish(await flow.start("auto_pay"), "bug_before_payment") == Status.NEEDS_ATTENTION
    row = await flow.store.get("inv-1")
    assert row is not None and row.reason == "match_invoice: unexpected TypeError"
    assert await flow.charge_states() == []


async def test_a_bug_after_payment_takes_the_money_back_and_asks_for_attention(
    flow: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(flow.store, "post_ledger", broken)
    assert await flow.finish(await flow.start("auto_pay"), "bug_after_payment") == Status.NEEDS_ATTENTION
    row = await flow.store.get("inv-1")
    assert row is not None and row.reason == "post_to_ledger: unexpected TypeError; payment refunded"
    assert await flow.charge_states() == ["refunded"]


async def test_money_that_cannot_be_taken_back_is_reported(
    flow: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(flow.payments, "void", broken)
    assert await flow.finish(await flow.start("closed_period"), "void_failed") == Status.NEEDS_ATTENTION
    assert await flow.charge_states() == ["captured"]
    assert (await reconcile_live(flow.store, flow.payments)).charged_but_not_paid == ["inv-1"]


async def test_cancel_during_a_refund_still_closes_the_invoice(
    flow: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release, void = asyncio.Event(), asyncio.Event(), flow.payments.void

    async def slow_void(key: str) -> str:
        started.set()
        await release.wait()
        return await void(key)

    monkeypatch.setattr(flow.payments, "void", slow_void)
    handle = await flow.start("closed_period")
    await asyncio.wait_for(started.wait(), 30)
    await handle.cancel()
    await asyncio.sleep(0.5)
    release.set()
    assert await flow.finish(handle, "cancel_during_refund") == Status.REFUNDED
    assert (await flow.charge_states(), await flow.reserved()) == (["refunded"], 0)
