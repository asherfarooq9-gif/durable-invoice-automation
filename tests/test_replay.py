"""Replay recorded histories against the current workflow code.

`histories/v1` was recorded by the first release and `histories/v2` after the vendor re-check was added.
`histories/v3` was recorded after the approval rule moved into an activity.
If a change would break invoices already in flight, a test here fails before it is deployed.
"""

from pathlib import Path

import pytest
import temporalio.workflow
from temporalio.client import WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, WorkflowRunner
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from invoiceflow.workflow import InvoiceWorkflow

HISTORIES = sorted((Path(__file__).parent / "histories").glob("v*/*.json"))


async def replay(path: Path, runner: WorkflowRunner) -> None:
    text = path.read_text(encoding="utf-8")  # noqa: ASYNC240 - small local file in a test
    history = WorkflowHistory.from_json("inv-1", text)
    replayer = Replayer(
        workflows=[InvoiceWorkflow], data_converter=pydantic_data_converter, workflow_runner=runner
    )
    await replayer.replay_workflow(history)


def test_every_release_is_covered() -> None:
    assert {path.parent.name for path in HISTORIES} == {"v1", "v2", "v3"}


@pytest.mark.parametrize("path", HISTORIES, ids=lambda path: f"{path.parent.name}-{path.stem}")
async def test_current_code_replays_recorded_history(path: Path) -> None:
    await replay(path, SandboxedWorkflowRunner())


@pytest.mark.parametrize("release", ["v1", "v2"])
async def test_the_same_change_without_a_version_guard_would_break_running_invoices(
    monkeypatch: pytest.MonkeyPatch, release: str
) -> None:
    """Proves the test above can fail: pretend the author forgot `workflow.patched`."""
    monkeypatch.setattr(temporalio.workflow, "patched", lambda _id: True)
    old_approval = next(path for path in HISTORIES if path.parent.name == release and path.stem == "approved")
    with pytest.raises(temporalio.workflow.NondeterminismError):
        await replay(old_approval, UnsandboxedWorkflowRunner())
