"""Cancel invoices at many different moments on a real Temporal server, then check the books."""

import asyncio

import asyncpg
import httpx
import pytest
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment

from invoiceflow.activities import Activities
from invoiceflow.domain import Status, Submission
from invoiceflow.main import build_worker
from invoiceflow.payments import PaymentClient
from invoiceflow.provider import Fault, create_provider
from invoiceflow.reconcile import reconcile_live
from invoiceflow.store import Store
from invoiceflow.synthetic import build_batch
from invoiceflow.workflow import InvoiceWorkflow
from tests.conftest import TODAY

pytestmark = pytest.mark.integration
STEP_SECONDS = 0.01


async def start_then_cancel(client: Client, invoice_id: str, document: str, delay: float) -> Status:
    sent = Submission(invoice_id=invoice_id, submitted_by="sam", document=document)
    handle = await client.start_workflow(InvoiceWorkflow.run, sent, id=invoice_id, task_queue="test")
    await asyncio.sleep(delay)
    try:
        await handle.cancel()
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:  # NOT_FOUND: it finished before the cancel arrived
            raise
    return await asyncio.wait_for(handle.result(), 60)


async def test_cancelling_at_any_moment_leaves_clean_books(store: Store, pool: asyncpg.Pool) -> None:
    app = create_provider(pool, "k", lambda key, attempt: Fault.NONE, hang_seconds=0)
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://provider")
    payments = PaymentClient(http, "k", timeout_seconds=2)
    activities = Activities(
        store, payments, auto_approve_limit_minor=100_000, auto_approve_daily_limit_minor=10**9
    )
    documents = [c.document for c in build_batch(100, seed=1, today=TODAY) if c.scenario == "auto_pay"]

    async with (
        await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter) as env,
        build_worker(env.client, activities, "test", max_activities=10),
    ):
        results = [
            await start_then_cancel(env.client, f"inv-{n}", document, n * STEP_SECONDS)
            for n, document in enumerate(documents)
        ]

    assert set(results) == {Status.CANCELLED, Status.PAID}  # the sweep covered both sides of the payment
    report = await reconcile_live(store, payments)
    assert report.is_clean, report
    assert report.invoices == len(documents)
    reserved = await pool.fetchval("SELECT sum(reserved_minor) FROM purchase_orders")
    assert reserved == report.ledger_total_minor
