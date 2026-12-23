import json
import logging
import sys

import pytest

from invoiceflow.log import JsonFormatter, configure_logging
from invoiceflow.main import main


def test_log_lines_are_json_with_extra_fields_and_errors() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        record = logging.getLogger("x").makeRecord(
            "x", logging.ERROR, "f", 1, "it %s", ("broke",), sys.exc_info(), extra={"invoice_id": "i1"}
        )
    entry = json.loads(JsonFormatter().format(record))
    assert (entry["level"], entry["message"], entry["invoice_id"]) == ("ERROR", "it broke", "i1")
    assert "ValueError: boom" in entry["exception"]


def test_configured_logging_writes_json(capsys: pytest.CaptureFixture[str]) -> None:
    previous = logging.getLogger().handlers[:]
    try:
        configure_logging()
        logging.getLogger("y").info("hello")
    finally:
        logging.getLogger().handlers[:] = previous
    assert json.loads(capsys.readouterr().err)["message"] == "hello"


@pytest.mark.parametrize("arguments", [[], ["nonsense"], ["api", "worker"]])
def test_unknown_service_prints_usage(monkeypatch: pytest.MonkeyPatch, arguments: list[str]) -> None:
    monkeypatch.setattr(sys, "argv", ["main", *arguments])
    with pytest.raises(SystemExit, match="usage"):
        main()
