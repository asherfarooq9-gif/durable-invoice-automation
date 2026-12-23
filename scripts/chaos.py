"""End-to-end proof: push a batch through the real stack while killing workers, then check the books.

Start the stack first: docker compose up -d --build --wait api worker provider
All data is synthetic. Every run uses new vendors and invoice numbers, so it can be repeated on the same stack.
Writes a JSON report and exits 1 on any failure.
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
from temporalio.client import Client

from invoiceflow import synthetic
from invoiceflow.db import create_pool
from invoiceflow.domain import TERMINAL
from invoiceflow.payments import PaymentClient, PaymentUncertain
from invoiceflow.reconcile import reconcile_live
from invoiceflow.store import Store

API = "http://127.0.0.1:8000"
PROVIDER = "http://127.0.0.1:8001"
# Fake credentials for the local compose stack only. The owner role is needed to add the synthetic vendors.
DATABASE = "postgresql://invoiceflow:dev-only@127.0.0.1:5432/invoiceflow"
PROVIDER_KEY = "dev-provider"
EXPECTED = {
    "auto_pay": "paid",
    "approve": "paid",
    "self_approve": "paid",
    "reject": "rejected",
    "bad_total": "rejected",
    "unknown_po": "rejected",
    "declined": "payment_failed",
    "closed_period": "refunded",
}


@dataclass
class Run:
    http: httpx.AsyncClient
    rng: random.Random
    cases: dict[str, synthetic.Case] = field(default_factory=dict)  # by invoice id
    decided: set[str] = field(default_factory=set)
    kills: int = 0
    full_outages: int = 0
    repeated_submissions: int = 0
    self_approvals_refused: int = 0
    problems: list[str] = field(default_factory=list)


def person(name: str) -> dict[str, str]:
    return {"Authorization": f"Bearer dev-{name}"}


async def docker(*args: str) -> str:
    result = await asyncio.to_thread(
        subprocess.run, ["docker", *args], check=True, capture_output=True, text=True, timeout=60
    )
    return result.stdout


async def submit_all(run: Run, cases: list[synthetic.Case], per_second: float) -> None:
    for case in cases:
        submitter = "dana" if case.scenario == "self_approve" else "sam"
        headers = person(submitter) | {"Idempotency-Key": case.submission_key}
        times = 2 if run.rng.random() < 0.1 else 1  # some clients send the same request twice
        run.repeated_submissions += times - 1
        for _ in range(times):
            response = await run.http.post("/v1/invoices", json={"document": case.document}, headers=headers)
            response.raise_for_status()
            run.cases[response.json()["data"]["invoice_id"]] = case
        await asyncio.sleep(1 / per_second)


async def list_invoices(run: Run, status: str | None = None) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    after = ""
    while True:
        params = {"after": after, "limit": "200"} | ({"status": status} if status else {})
        response = await run.http.get("/v1/invoices", params=params, headers=person("ann"))
        response.raise_for_status()
        page = response.json()
        rows += page["data"]
        after = page["meta"]["next_after"]
        if after is None:
            return rows


async def decide(run: Run, invoice_id: str, name: str, approved: bool) -> int:
    response = await run.http.post(
        f"/v1/invoices/{invoice_id}/decision",
        json={"approved": approved, "comment": "synthetic decision"},
        headers=person(name),
    )
    return response.status_code


async def approve_waiting(run: Run) -> None:
    while True:
        for row in await list_invoices(run, "awaiting_approval"):
            invoice_id = row["invoice_id"]
            case = run.cases.get(invoice_id)
            if case is None or invoice_id in run.decided:
                continue
            if case.scenario not in synthetic.NEEDS_APPROVAL:
                run.problems.append(f"{case.scenario} {invoice_id} unexpectedly needed approval")
            if case.scenario == "self_approve":
                refused = await decide(run, invoice_id, "dana", True) == 403
                run.self_approvals_refused += refused
                if not refused:
                    run.problems.append(f"{invoice_id} accepted its submitter's own approval")
            if await decide(run, invoice_id, "ann", case.scenario != "reject") == 202:
                run.decided.add(invoice_id)
        await asyncio.sleep(1)


async def kill_workers(run: Run, workers: list[str], every_seconds: float) -> None:
    """SIGKILL gives a worker no chance to clean up. Every fourth round takes all of them down."""
    for round_number in range(1, 10_000):
        await asyncio.sleep(every_seconds)
        victims = workers if round_number % 4 == 0 else [run.rng.choice(workers)]
        await docker("kill", "--signal", "KILL", *victims)
        run.kills += len(victims)
        run.full_outages += victims is workers
        await asyncio.sleep(1)
        await docker("start", *victims)


async def wait_until_finished(run: Run, timeout_seconds: float) -> dict[str, str]:
    deadline = time.monotonic() + timeout_seconds
    while True:
        statuses = {row["invoice_id"]: row["status"] for row in await list_invoices(run)}
        waiting = [i for i in run.cases if statuses.get(i) not in TERMINAL]
        if not waiting or time.monotonic() > deadline:
            return statuses
        await asyncio.sleep(2)


@asynccontextmanager
async def background(*coroutines: Any) -> AsyncIterator[None]:
    """Run helpers next to the main flow. A helper that crashes fails the run instead of going quiet."""
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(coroutine) for coroutine in coroutines]
        yield
        for task in tasks:
            task.cancel()


def check_outcomes(run: Run, statuses: dict[str, str]) -> list[str]:
    """Return lost invoices. Wrong outcomes are added to the problems."""
    lost = [i for i in run.cases if statuses.get(i) not in TERMINAL]
    by_number: dict[str, list[str]] = {}
    for invoice_id, case in run.cases.items():
        by_number.setdefault(case.invoice_number, []).append(statuses.get(invoice_id, "missing"))
    copied = {number for number, found in by_number.items() if len(found) > 1}
    for number in copied:
        # Either copy may win, but exactly one of them.
        if sorted(by_number[number]) != ["duplicate", "paid"]:
            run.problems.append(f"copies of {number} ended as {by_number[number]}")
    for invoice_id, case in run.cases.items():
        found = statuses.get(invoice_id)
        if case.invoice_number not in copied and found != EXPECTED[case.scenario]:
            run.problems.append(f"{case.scenario} {invoice_id} ended as {found}")
    return lost


async def interrupted_work(client: Client, invoice_ids: list[str]) -> dict[str, int]:
    """Read from Temporal's own history how many steps were cut off by a kill and later run again."""
    counts: Counter[str] = Counter()
    gate = asyncio.Semaphore(10)

    async def scan(invoice_id: str) -> None:
        async with gate:
            history = await client.get_workflow_handle(invoice_id).fetch_history()
        names: dict[int, str] = {}
        for event in history.events:
            if event.HasField("activity_task_scheduled_event_attributes"):
                scheduled = event.activity_task_scheduled_event_attributes
                names[event.event_id] = scheduled.activity_type.name
            elif event.HasField("activity_task_started_event_attributes"):
                started = event.activity_task_started_event_attributes
                if started.last_failure.HasField("timeout_failure_info"):
                    counts[names[started.scheduled_event_id]] += 1

    await asyncio.gather(*(scan(invoice_id) for invoice_id in invoice_ids))
    return dict(sorted(counts.items()))


async def naive_control(store: Store, payments: PaymentClient, count: int) -> dict[str, Any]:
    """The same provider and retries, but with a new key each time: what happens without idempotency.

    Its charges are refunded at the end, like any payment without an invoice. Reconciliation has no exception
    for them, so if a refund were missed, the next check would report it.
    """
    keys: list[str] = []

    async def pay(number: int) -> None:
        while True:
            keys.append(f"control-{uuid4()}")
            try:
                await payments.charge(
                    keys[-1],
                    reference=f"control-{number}",
                    amount_minor=100,
                    currency="EUR",
                    iban="XX001111",
                )
                return
            except PaymentUncertain:
                await asyncio.sleep(0.1)

    try:
        await asyncio.gather(*(pay(number) for number in range(count)))
        books = await reconcile_live(store, payments)
    finally:
        for key in keys:
            await payments.void(key)
    unknown = [reference for reference in books.charged_but_not_paid if reference.startswith("control-")]
    twice = [reference for reference in books.double_payments if reference.startswith("control-")]
    return {
        "payments": count,
        "paid_more_than_once": len(twice),
        "noticed_by_reconciliation": len(unknown) == count,
    }


async def execute(
    args: argparse.Namespace, run: Run, store: Store, payments: PaymentClient
) -> dict[str, Any]:
    now = datetime.now(UTC).date()
    tag = f"-{args.seed}"
    await store.seed(synthetic.vendors(tag), synthetic.purchase_orders(tag), [synthetic.closed_period(now)])
    cases = synthetic.build_batch(args.invoices, args.seed, tag=tag)
    workers = (await docker("compose", "ps", "--quiet", "worker")).split()
    started = time.monotonic()
    async with background(approve_waiting(run), kill_workers(run, workers, args.kill_every)):
        await submit_all(run, cases, args.per_second)
        statuses = await wait_until_finished(run, args.timeout)
    seconds = round(time.monotonic() - started, 1)
    lost = check_outcomes(run, statuses)
    books = await reconcile_live(store, payments)
    settlement = await payments.settlement()
    temporal = await Client.connect("127.0.0.1:7233")
    interrupted = await interrupted_work(temporal, list(run.cases))
    if len(run.cases) != len(cases):
        run.problems.append(f"{len(cases)} submissions became {len(run.cases)} invoices")
    if run.kills < args.min_kills:
        run.problems.append(f"only {run.kills} kills, wanted at least {args.min_kills}")
    if not interrupted:
        run.problems.append("no kill interrupted a running step, so this run proves nothing")
    control = await naive_control(store, payments, args.control)
    if not control["noticed_by_reconciliation"]:
        run.problems.append("reconciliation did not notice the control's payments")
    if await reconcile_live(store, payments) != books:
        run.problems.append("the control left something behind")
    return {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "commit": os.environ.get("GITHUB_SHA", "local"),
        "ci_run": os.environ.get("GITHUB_RUN_ID"),
        "data": "synthetic",
        "seed": args.seed,
        "passed": books.is_clean and not lost and not run.problems,
        "invoices": len(run.cases),
        "duration_seconds": seconds,
        "worker_kills": run.kills,
        "rounds_with_all_workers_down": run.full_outages,
        "steps_interrupted_and_rerun": interrupted,
        "repeated_submissions": run.repeated_submissions,
        "self_approvals_refused": run.self_approvals_refused,
        "lost_invoices": len(lost),
        "double_payments": len(books.double_payments),
        "charges_requested_more_than_once": sum(c.requests > 1 for c in settlement if c.state != "voided"),
        "outcomes": dict(sorted(Counter(statuses[i] for i in run.cases if i in statuses).items())),
        "books": books.model_dump(),
        "control_without_stable_key": control,
        "problems": run.problems,
    }


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--invoices", type=int, default=300)
    parser.add_argument("--seed", type=int, default=int(time.time()), help="must be new for each run")
    parser.add_argument("--per-second", type=float, default=4)
    parser.add_argument("--kill-every", type=float, default=3, help="seconds between kill rounds")
    parser.add_argument("--min-kills", type=int, default=15)
    parser.add_argument("--control", type=int, default=100)
    parser.add_argument(
        "--timeout", type=float, default=300, help="seconds to wait after the last submission"
    )
    parser.add_argument("--output", type=Path, default=Path("chaos-report.json"))
    args = parser.parse_args()
    async with (
        httpx.AsyncClient(base_url=API, timeout=15) as api,
        httpx.AsyncClient(base_url=PROVIDER, timeout=15) as provider,
        create_pool(DATABASE) as pool,
    ):
        run = Run(api, random.Random(args.seed))  # noqa: S311 - repeatable test, not security
        payments = PaymentClient(provider, PROVIDER_KEY, timeout_seconds=2)
        report = await execute(args, run, Store(pool), payments)
    text = json.dumps(report, indent=2) + "\n"
    args.output.write_text(text, encoding="utf-8")
    sys.stdout.write(text)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
