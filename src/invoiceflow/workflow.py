"""The invoice process. Temporal records every step, so any worker can continue after a crash.

This code is replayed from history and must stay deterministic: no clock, randomness, I/O or rule changes here
except through `workflow.*` and activities. `tests/test_replay.py` checks it against recorded histories.
"""

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from datetime import timedelta
from typing import Any, TypeVar, TypeVarTuple

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from invoiceflow.activities import Activities
    from invoiceflow.domain import Decision, ExtractedInvoice, Role, Status, Submission
    from invoiceflow.errors import UNEXPECTED
    from invoiceflow.rules import decision_refusal

ATTEMPT_TIMEOUT = timedelta(seconds=10)  # also how long a killed worker goes unnoticed
PAYMENT_DEADLINE = timedelta(minutes=10)  # after this the outcome is treated as unknown and voided
RETRY = RetryPolicy(initial_interval=timedelta(milliseconds=200), maximum_interval=timedelta(seconds=10))
NEEDS_A_PERSON = {UNEXPECTED, "PaymentRefused"}
NOTIFY_RETRY = RetryPolicy(maximum_attempts=5)
RECHECK_VENDOR_PATCH = "recheck-vendor-after-approval"
APPLY_DECISION_PATCH = "check-decision-in-activity"
Ts = TypeVarTuple("Ts")
T = TypeVar("T")


async def step(activity: Callable[[Activities, *Ts], Awaitable[T]], *args: *Ts) -> T:
    """Run one activity, retrying until it succeeds or reports a permanent error."""
    return await workflow.execute_activity_method(
        activity, args=args, start_to_close_timeout=ATTEMPT_TIMEOUT, retry_policy=RETRY
    )


async def to_the_end(work: Coroutine[Any, Any, T]) -> T:
    """Once money may have moved, or an invoice is being closed, a cancel must not stop halfway."""
    task = asyncio.create_task(work)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        return await task


@workflow.defn
class InvoiceWorkflow:
    def __init__(self) -> None:
        self._decisions: list[Decision] = []
        self._decision_count = 0
        self._payment_started = False

    @workflow.signal
    def decide(self, decision: Decision) -> None:
        self._decisions.append(decision)

    @workflow.run
    async def run(self, submission: Submission) -> Status:
        try:
            await step(Activities.receive_invoice, submission)
            return await self._process(submission)
        except (ActivityError, asyncio.CancelledError) as error:
            return await to_the_end(self._undo(submission, error))

    async def _process(self, submission: Submission) -> Status:
        invoice_id = submission.invoice_id
        invoice = await step(Activities.extract_invoice, submission)
        flags: list[str] = []
        for check in (Activities.validate_invoice, Activities.match_invoice, Activities.assess_risk):
            result = await step(check, invoice_id, invoice)
            if result.status is not None:
                return await self._close(invoice_id, result.status, result.reject_reason or "")
            flags += result.flags
        if flags:
            decision = await self._wait_for_decision(submission, flags)
            if decision is None:
                return await self._close(invoice_id, Status.EXPIRED, "nobody decided in time")
            if not decision.approved:
                reason = decision.comment or "rejected by approver"
                return await self._close(invoice_id, Status.REJECTED, reason, decision.decided_by)
            # Added in v2. Invoices that passed this point under v1 have no such step in their history.
            if workflow.patched(RECHECK_VENDOR_PATCH):
                recheck = await step(Activities.recheck_vendor, invoice_id, invoice)
                if recheck.status is not None:
                    return await self._close(invoice_id, recheck.status, recheck.reject_reason or "")
        self._payment_started = True
        return await to_the_end(self._settle(submission, invoice))

    async def _wait_for_decision(self, submission: Submission, flags: list[str]) -> Decision | None:
        policy = submission.policy
        for role, limit in (
            (Role.APPROVER, policy.escalate_after),
            (Role.MANAGER, policy.expire_after_escalation),
        ):
            await step(Activities.request_approval, submission.invoice_id, role, flags)
            await self._notify(submission.invoice_id, f"approval_needed:{role}", role)
            decision = await self._decision_from(submission, role, limit)
            if decision is not None:
                return decision
        return None

    async def _decision_from(self, submission: Submission, role: Role, limit: timedelta) -> Decision | None:
        deadline = workflow.now() + limit
        reminders = 0
        while (remaining := deadline - workflow.now()) > timedelta(0):
            try:
                await workflow.wait_condition(
                    lambda: bool(self._decisions), timeout=min(remaining, submission.policy.reminder_every)
                )
            except TimeoutError:
                if workflow.now() < deadline:
                    reminders += 1
                    await self._notify(submission.invoice_id, f"reminder:{role}:{reminders}", role)
                continue
            decision = self._decisions.pop(0)
            self._decision_count += 1
            if await self._refusal(submission, role, decision) is None:
                return decision
        return None

    async def _refusal(self, submission: Submission, role: Role, decision: Decision) -> str | None:
        invoice_id, number = submission.invoice_id, self._decision_count
        # Added in v3, so that a change to the rule cannot break the replay of an invoice that is waiting.
        if workflow.patched(APPLY_DECISION_PATCH):
            return await step(
                Activities.apply_decision, invoice_id, submission.submitted_by, number, decision, role
            )
        refused = decision_refusal(decision, submitted_by=submission.submitted_by, needs_role=role)
        await step(Activities.record_decision, invoice_id, number, decision, refused)
        return refused

    async def _settle(self, submission: Submission, invoice: ExtractedInvoice) -> Status:
        invoice_id = submission.invoice_id
        receipt = await workflow.execute_activity_method(
            Activities.pay_invoice,
            args=[invoice_id, invoice],
            start_to_close_timeout=ATTEMPT_TIMEOUT,
            schedule_to_close_timeout=PAYMENT_DEADLINE,
            retry_policy=RETRY,
        )
        await step(Activities.post_to_ledger, invoice_id, invoice, receipt)
        await self._notify(invoice_id, "paid", submission.submitted_by)
        return Status.PAID

    async def _undo(self, submission: Submission, error: BaseException) -> Status:
        """Saga compensation: take the money back first, then release the budget and close the invoice."""
        cause, step_name = (
            (error.cause, error.activity_type) if isinstance(error, ActivityError) else (None, "")
        )
        kind = cause.type if isinstance(cause, ApplicationError) else None
        if is_cancelled_exception(error):
            status, reason = Status.CANCELLED, "cancelled by operator"
        elif kind == "ExtractionError":
            status, reason = Status.REJECTED, f"unreadable: {cause}"
        elif isinstance(cause, ApplicationError) and kind in NEEDS_A_PERSON:
            status, reason = Status.NEEDS_ATTENTION, f"{step_name}: {cause.message}"
        else:
            status, reason = Status.PAYMENT_FAILED, str(cause or error)
        if self._payment_started:
            status, reason = await self._take_back(submission.invoice_id, status, reason)
        await step(Activities.receive_invoice, submission)  # cancelled before the first step finished
        return await self._close(submission.invoice_id, status, reason)

    async def _take_back(self, invoice_id: str, status: Status, reason: str) -> tuple[Status, str]:
        try:
            state = await step(Activities.void_payment, invoice_id)
        except ActivityError as error:
            return Status.NEEDS_ATTENTION, f"{reason}; the payment could not be taken back: {error.cause}"
        if status == Status.NEEDS_ATTENTION:
            return status, f"{reason}; payment {state}"
        return (Status.REFUNDED if state == "refunded" else status), reason

    async def _close(self, invoice_id: str, status: Status, reason: str, actor: str = "system") -> Status:
        await step(Activities.close_unpaid, invoice_id, status, reason, actor)
        await self._notify(invoice_id, f"closed:{status}", "accounts-payable")
        return status

    async def _notify(self, invoice_id: str, kind: str, recipient: str) -> None:
        """A message that cannot be sent must not hold up or undo a payment."""
        try:
            await workflow.execute_activity_method(
                Activities.notify,
                args=[invoice_id, kind, recipient],
                start_to_close_timeout=ATTEMPT_TIMEOUT,
                retry_policy=NOTIFY_RETRY,
            )
        except ActivityError as error:
            if is_cancelled_exception(error):
                raise
            workflow.logger.warning("notification failed", extra={"kind": kind})
