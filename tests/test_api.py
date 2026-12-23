import hashlib
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from invoiceflow.api import create_api
from invoiceflow.config import ApiKey, ApiSettings
from invoiceflow.domain import ApprovalPolicy, Decision, Role, Status
from invoiceflow.store import Store
from tests.conftest import document, submission


class FakeTemporal:
    """Keeps the two server behaviours the API relies on: unique workflow ids and signal delivery."""

    def __init__(self) -> None:
        self.memos: dict[str, dict[str, Any]] = {}
        self.signals: list[tuple[str, Decision]] = []
        self.is_down = False

    async def start_workflow(
        self, _run: object, arg: object, *, id: str, memo: dict[str, Any], **_: Any
    ) -> None:
        if self.is_down:
            raise RPCError("down", RPCStatusCode.UNAVAILABLE, b"")
        if id in self.memos:
            raise WorkflowAlreadyStartedError(id, "InvoiceWorkflow")
        self.memos[id] = memo

    def get_workflow_handle(self, workflow_id: str) -> Any:
        async def memo() -> dict[str, Any]:
            return self.memos[workflow_id]

        async def describe(**_: Any) -> Any:
            return SimpleNamespace(memo=memo)

        async def signal(_name: object, decision: Decision, **_: Any) -> None:
            self.signals.append((workflow_id, decision))

        return SimpleNamespace(describe=describe, signal=signal)


def api_key(name: str, *roles: Role) -> ApiKey:
    return ApiKey(sha256=hashlib.sha256(f"{name}-key".encode()).hexdigest(), roles=list(roles))


KEYS = {
    "sam": api_key("sam", Role.SUBMITTER),
    "ann": api_key("ann", Role.APPROVER),
    "dana": api_key("dana", Role.SUBMITTER, Role.APPROVER),
}


@pytest.fixture
def temporal() -> FakeTemporal:
    return FakeTemporal()


@pytest.fixture
async def http(store: Store, temporal: FakeTemporal) -> AsyncIterator[httpx.AsyncClient]:
    settings = ApiSettings(database_url="postgresql://unused", api_keys=KEYS)
    app = create_api(settings, store, temporal)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as client:
        yield client


def headers(name: str, key: str = "k-1") -> dict[str, str]:
    return {"Authorization": f"Bearer {name}-key", "Idempotency-Key": key}


async def submit(
    http: httpx.AsyncClient, name: str = "sam", key: str = "k-1", doc: str = ""
) -> httpx.Response:
    body = {"document": doc or document()}
    return await http.post("/v1/invoices", json=body, headers=headers(name, key))


async def test_repeat_of_a_submission_returns_the_same_invoice(http: httpx.AsyncClient) -> None:
    first, second = await submit(http), await submit(http)
    assert (first.status_code, second.status_code) == (202, 202)
    assert first.json()["data"]["invoice_id"] == second.json()["data"]["invoice_id"]
    assert [first.json()["data"]["replayed"], second.json()["data"]["replayed"]] == [False, True]


async def test_same_key_with_other_content_is_a_conflict(http: httpx.AsyncClient) -> None:
    await submit(http)
    response = await submit(http, doc="something else")
    assert response.status_code == 409
    assert response.json() == {
        "success": False,
        "data": None,
        "error": "Idempotency-Key was already used for a different document",
        "meta": None,
    }


async def test_keys_of_two_people_do_not_collide(http: httpx.AsyncClient) -> None:
    first, second = await submit(http, "sam"), await submit(http, "dana")
    assert first.json()["data"]["invoice_id"] != second.json()["data"]["invoice_id"]


async def test_unknown_key_and_missing_role_are_refused(http: httpx.AsyncClient) -> None:
    assert (await submit(http, "nobody")).status_code == 401
    assert (await http.get("/v1/invoices")).status_code == 401
    assert (await submit(http, "ann")).status_code == 403


async def test_submission_fails_loudly_when_temporal_is_down(
    http: httpx.AsyncClient, temporal: FakeTemporal
) -> None:
    temporal.is_down = True
    assert (await submit(http)).status_code == 503


async def test_oversized_and_unmeasured_bodies_are_refused(http: httpx.AsyncClient) -> None:
    assert (await submit(http, doc="x" * 70_000)).status_code == 413

    async def chunks() -> AsyncIterator[bytes]:
        yield b"{}"

    response = await http.post("/v1/invoices", content=chunks(), headers=headers("sam"))
    assert response.status_code == 411


async def test_missing_idempotency_key_is_a_validation_error(http: httpx.AsyncClient) -> None:
    response = await http.post(
        "/v1/invoices", json={"document": "x"}, headers={"Authorization": "Bearer sam-key"}
    )
    assert response.status_code == 422
    assert "idempotency-key" in response.json()["error"]


async def decide(http: httpx.AsyncClient, name: str) -> int:
    response = await http.post(
        "/v1/invoices/inv-1/decision", json={"approved": True, "comment": "ok"}, headers=headers(name)
    )
    return response.status_code


async def test_only_another_person_with_the_role_can_approve(
    http: httpx.AsyncClient, store: Store, temporal: FakeTemporal
) -> None:
    assert await decide(http, "ann") == 404
    await store.receive(submission(by="dana"))
    assert await decide(http, "ann") == 409  # not waiting for approval yet
    await store.request_approval("inv-1", Role.APPROVER, ["over_auto_approve_limit"])
    assert await decide(http, "dana") == 403  # own invoice
    assert await decide(http, "sam") == 404  # cannot even see it
    assert await decide(http, "ann") == 202
    assert [(i, d.decided_by) for i, d in temporal.signals] == [("inv-1", "ann")]


async def test_read_one_and_list(http: httpx.AsyncClient, store: Store) -> None:
    for invoice_id in ("a", "b", "c"):
        await store.receive(submission(invoice_id))
    await store.close_unpaid("b", Status.REJECTED, "no", "ann")
    one = (await http.get("/v1/invoices/b", headers=headers("sam"))).json()["data"]
    assert (one["status"], [e["event_key"] for e in one["audit"]]) == ("rejected", ["received", "closed"])
    page = (await http.get("/v1/invoices?limit=2", headers=headers("ann"))).json()
    assert [i["invoice_id"] for i in page["data"]] == ["a", "b"]
    assert page["meta"] == {"next_after": "b"}
    assert (await http.get("/v1/invoices/zzz", headers=headers("sam"))).status_code == 404
    assert (await http.get("/v1/invoices?status=nope", headers=headers("sam"))).status_code == 422


async def test_submitters_see_only_their_own_invoices(http: httpx.AsyncClient, store: Store) -> None:
    await store.receive(submission("a", by="sam"))
    await store.receive(submission("b", by="dana"))
    page = (await http.get("/v1/invoices", headers=headers("sam"))).json()
    assert [i["invoice_id"] for i in page["data"]] == ["a"]
    assert (await http.get("/v1/invoices/b", headers=headers("sam"))).status_code == 404


async def test_health_ready_and_metrics(http: httpx.AsyncClient, store: Store) -> None:
    assert (await http.get("/healthz")).status_code == 200
    assert (await http.get("/readyz")).status_code == 200
    assert "http_requests_total" in (await http.get("/metrics")).text
    await store._pool.close()
    assert (await http.get("/readyz")).status_code == 503


def test_policy_comes_from_settings() -> None:
    settings = ApiSettings(database_url="postgresql://unused", api_keys=KEYS, reminder_every="PT5S")
    assert settings.approval_policy() == ApprovalPolicy(reminder_every="PT5S")
