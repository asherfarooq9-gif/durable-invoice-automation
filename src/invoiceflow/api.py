"""HTTP API: send invoices in, read their state, decide on them."""

import hashlib
import logging
from datetime import timedelta
from typing import Annotated, Any, Generic, TypeVar
from uuid import NAMESPACE_URL, uuid5

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from invoiceflow.config import ApiSettings
from invoiceflow.domain import Decision, Role, Status, Submission
from invoiceflow.rules import decision_refusal
from invoiceflow.store import AuditEntry, InvoiceRow, Store
from invoiceflow.web import authenticator, create_app, failure
from invoiceflow.workflow import InvoiceWorkflow

RPC_TIMEOUT = timedelta(seconds=5)
logger = logging.getLogger(__name__)


T = TypeVar("T")


class Envelope(BaseModel, Generic[T]):
    success: bool = True
    data: T
    error: str | None = None
    meta: dict[str, Any] | None = None


class SubmitRequest(BaseModel):
    document: Annotated[str, Field(min_length=1, max_length=50_000)]


class Submitted(BaseModel):
    invoice_id: str
    replayed: bool


class DecisionRequest(BaseModel):
    approved: bool
    comment: Annotated[str, Field(max_length=500)] = ""


class InvoiceDetail(InvoiceRow):
    audit: list[AuditEntry]


async def start_invoice(client: Client, settings: ApiSettings, submission: Submission) -> bool:
    """Hand the invoice to Temporal, which stores it before answering. Returns True for a repeat.

    There is no database write here on purpose: a crash between two writes is how invoices get lost.
    """
    digest = hashlib.sha256(submission.document.encode()).hexdigest()
    try:
        await client.start_workflow(
            InvoiceWorkflow.run,
            submission,
            id=submission.invoice_id,
            task_queue=settings.task_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            memo={"sha256": digest},
            rpc_timeout=RPC_TIMEOUT,
        )
    except WorkflowAlreadyStartedError as error:
        handle = client.get_workflow_handle(submission.invoice_id)
        memo = await (await handle.describe(rpc_timeout=RPC_TIMEOUT)).memo()
        if memo["sha256"] != digest:
            raise HTTPException(409, "Idempotency-Key was already used for a different document") from error
        return True
    return False


def create_api(settings: ApiSettings, store: Store, temporal: Client, **options: Any) -> FastAPI:
    app = create_app("invoice-api", store.ping, **options)

    @app.exception_handler(RPCError)
    async def temporal_error(_: object, error: RPCError) -> Any:
        logger.error("temporal call failed", extra={"status": error.status.name})
        if error.status == RPCStatusCode.NOT_FOUND:
            return failure(409, "invoice is already finished")
        return failure(503, "workflow service unavailable, retry with the same Idempotency-Key")

    Caller = Annotated[str, Depends(authenticator(settings.api_keys))]

    def roles_of(caller: str) -> list[Role]:
        return settings.api_keys[caller].roles

    async def visible_invoice(invoice_id: str, caller: str) -> InvoiceRow:
        """People who can only submit see only their own invoices."""
        row = await store.get(invoice_id)
        if row is None or (roles_of(caller) == [Role.SUBMITTER] and row.submitted_by != caller):
            raise HTTPException(404, "invoice not found")
        return row

    @app.post("/v1/invoices", status_code=202)
    async def submit(
        body: SubmitRequest,
        caller: Caller,
        idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
    ) -> Envelope[Submitted]:
        if Role.SUBMITTER not in roles_of(caller):
            raise HTTPException(403, "submitter role required")
        submission = Submission(
            invoice_id=f"invoice-{uuid5(NAMESPACE_URL, f'{caller}:{idempotency_key}')}",
            submitted_by=caller,
            document=body.document,
            policy=settings.approval_policy(),
        )
        is_replay = await start_invoice(temporal, settings, submission)
        return Envelope(data=Submitted(invoice_id=submission.invoice_id, replayed=is_replay))

    @app.get("/v1/invoices")
    async def list_invoices(
        caller: Caller,
        status: Status | None = None,
        after: str = "",
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> Envelope[list[InvoiceRow]]:
        owner = caller if roles_of(caller) == [Role.SUBMITTER] else None
        rows = await store.list_invoices(status, after, limit, owner)
        next_after = rows[-1].invoice_id if len(rows) == limit else None
        return Envelope(data=rows, meta={"next_after": next_after})

    @app.get("/v1/invoices/{invoice_id}")
    async def read(invoice_id: str, caller: Caller) -> Envelope[InvoiceDetail]:
        row = await visible_invoice(invoice_id, caller)
        return Envelope(data=InvoiceDetail(**row.model_dump(), audit=await store.audit(invoice_id)))

    @app.post("/v1/invoices/{invoice_id}/decision", status_code=202)
    async def decide(invoice_id: str, body: DecisionRequest, caller: Caller) -> Envelope[None]:
        row = await visible_invoice(invoice_id, caller)
        if row.status != Status.AWAITING_APPROVAL or row.needs_role is None:
            raise HTTPException(409, f"invoice is {row.status}, not awaiting approval")
        decision = Decision(
            approved=body.approved, decided_by=caller, roles=roles_of(caller), comment=body.comment
        )
        refused = decision_refusal(decision, submitted_by=row.submitted_by, needs_role=row.needs_role)
        if refused:
            raise HTTPException(403, refused)
        handle = temporal.get_workflow_handle(invoice_id)
        await handle.signal(InvoiceWorkflow.decide, decision, rpc_timeout=RPC_TIMEOUT)
        return Envelope(data=None)

    return app
