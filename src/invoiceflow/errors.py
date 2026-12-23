"""Decide which activity errors are worth another attempt."""

from typing import Any

import asyncpg
from temporalio.exceptions import ApplicationError
from temporalio.worker import ActivityInboundInterceptor, ExecuteActivityInput, Interceptor

UNEXPECTED = "UnexpectedError"
# Bugs, invalid data and missing database rights. The same input fails the same way every time.
PERMANENT = (
    ValueError,  # includes pydantic's ValidationError
    TypeError,
    LookupError,
    AttributeError,
    ArithmeticError,
    AssertionError,
    NotImplementedError,
    asyncpg.DataError,
    asyncpg.IntegrityConstraintViolationError,
    asyncpg.SyntaxOrAccessError,
)


class _StopOnPermanentErrors(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput) -> Any:
        try:
            return await super().execute_activity(input)
        except PERMANENT as error:
            if isinstance(error, OSError):  # a failed TLS check is also a ValueError
                raise
            # Only the class name: the message may hold invoice data. The cause keeps the detail in Temporal.
            raise ApplicationError(
                f"unexpected {type(error).__name__}", type=UNEXPECTED, non_retryable=True
            ) from error


class StopOnPermanentErrors(Interceptor):
    """Without this, Temporal would repeat a programming error for ever and the invoice would hang."""

    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _StopOnPermanentErrors(next)
