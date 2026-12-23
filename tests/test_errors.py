"""Which errors are worth another attempt."""

import ssl
from typing import Any

import asyncpg
import pytest
from pydantic import TypeAdapter, ValidationError
from temporalio.exceptions import ApplicationError
from temporalio.worker import ActivityInboundInterceptor, ExecuteActivityInput

from invoiceflow.errors import StopOnPermanentErrors
from invoiceflow.payments import PaymentUncertain


def validation_error() -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        TypeAdapter(int).validate_python("secret value")
    return caught.value


class Failing(ActivityInboundInterceptor):
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def execute_activity(self, input: ExecuteActivityInput) -> Any:
        raise self.error


async def run(error: Exception) -> None:
    interceptor = StopOnPermanentErrors().intercept_activity(Failing(error))
    await interceptor.execute_activity(None)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "error",
    [
        validation_error(),
        TypeError("secret value"),
        KeyError("secret value"),
        AttributeError("secret value"),
        asyncpg.UndefinedTableError("secret value"),
        asyncpg.CheckViolationError("secret value"),
        asyncpg.DataError("secret value"),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_bugs_and_invalid_data_stop_at_once_without_leaking_values(error: Exception) -> None:
    with pytest.raises(ApplicationError) as caught:
        await run(error)
    assert caught.value.non_retryable and caught.value.type == "UnexpectedError"
    assert type(error).__name__ in str(caught.value) and "secret" not in str(caught.value)
    assert caught.value.__cause__ is error


@pytest.mark.parametrize(
    "error",
    [
        PaymentUncertain("no answer"),
        TimeoutError(),
        ConnectionResetError(),
        ssl.SSLCertVerificationError("expired"),  # also a ValueError, but an outage rather than a bug
        asyncpg.CannotConnectNowError("starting up"),
        asyncpg.DeadlockDetectedError("deadlock"),
        asyncpg.TooManyConnectionsError("full"),
        asyncpg.InterfaceError("connection is closed"),
        ApplicationError("already classified", type="PaymentDeclined", non_retryable=True),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_outages_and_classified_errors_pass_through(error: Exception) -> None:
    with pytest.raises(type(error)) as caught:
        await run(error)
    assert caught.value is error
