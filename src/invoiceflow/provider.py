"""A fake payment provider that fails in the ways real ones do. No real payment rail is involved.

It runs as its own service, keeps its own records and will happily charge twice for two different keys.
That makes its settlement list independent evidence when checking for double payments.
"""

import asyncio
import hashlib
from collections.abc import Callable
from enum import StrEnum
from typing import Annotated, Any
from uuid import uuid4

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

from invoiceflow.config import ApiKey
from invoiceflow.domain import Role
from invoiceflow.payments import Charge
from invoiceflow.web import authenticator, create_app

DECLINED_SUFFIX = "0000"


class Fault(StrEnum):
    NONE = "none"
    UNAVAILABLE = "unavailable"  # 503 and nothing happened
    TIMEOUT = "timeout"  # no reply and nothing happened
    REPLY_LOST = "reply_lost"  # the money moved, but the caller never hears back
    DUPLICATE = "duplicate"  # the network delivers the same request twice


FaultChooser = Callable[[str, int], Fault]


def seeded_faults(seed: int, percent: int) -> FaultChooser:
    """Pick faults from a hash of key and attempt, so the same traffic meets the same faults."""
    kinds = [fault for fault in Fault if fault is not Fault.NONE]

    def choose(key: str, attempt: int) -> Fault:
        number = int.from_bytes(hashlib.sha256(f"{seed}:{key}:{attempt}".encode()).digest()[:8])
        return kinds[number // 100 % len(kinds)] if number % 100 < percent else Fault.NONE

    return choose


class ChargeRequest(BaseModel):
    reference: Annotated[str, Field(min_length=1, max_length=100)]
    amount_minor: Annotated[int, Field(gt=0)]
    currency: Annotated[str, Field(pattern=r"^[A-Z]{3}$")]
    iban: Annotated[str, Field(min_length=1, max_length=64)]


async def _capture(pool: asyncpg.Pool, key: str, request: ChargeRequest) -> Charge:
    """One key, one charge: the unique index settles races between simultaneous requests."""
    row = await pool.fetchrow(
        """INSERT INTO fake_provider.charges AS c
               (charge_id, idempotency_key, reference, amount_minor, currency, state)
           VALUES ($1, $2, $3, $4, $5, 'captured')
           ON CONFLICT (idempotency_key) DO UPDATE SET requests = c.requests + 1 RETURNING *""",
        f"ch_{uuid4().hex}",
        key,
        request.reference,
        request.amount_minor,
        request.currency,
    )
    charge = Charge.model_validate(dict(row or {}))
    if charge.state != "captured":
        raise HTTPException(409, f"payment was {charge.state}")
    if (charge.reference, charge.amount_minor, charge.currency) != (
        request.reference,
        request.amount_minor,
        request.currency,
    ):
        raise HTTPException(422, "idempotency key was used for a different payment")
    return charge


async def _void(pool: asyncpg.Pool, key: str) -> str:
    """Refund a captured charge. With no charge yet, leave a tombstone that blocks a late request."""
    state = await pool.fetchval(
        """INSERT INTO fake_provider.charges AS c
               (charge_id, idempotency_key, amount_minor, currency, state)
           VALUES ($1, $2, 0, '---', 'voided')
           ON CONFLICT (idempotency_key) DO UPDATE
               SET state = CASE c.state WHEN 'captured' THEN 'refunded' ELSE c.state END
           RETURNING state""",
        f"ch_{uuid4().hex}",
        key,
    )
    return str(state)


def create_provider(
    pool: asyncpg.Pool, api_key: str, choose_fault: FaultChooser, hang_seconds: float, **options: Any
) -> FastAPI:
    async def ready() -> None:
        await pool.execute("SELECT 1")

    app = create_app("fake-payment-provider", ready, **options)
    digest = hashlib.sha256(api_key.encode()).hexdigest()
    auth = Depends(authenticator({"invoiceflow": ApiKey(sha256=digest, roles=[Role.MANAGER])}))
    Key = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)]

    @app.post("/v1/charges", dependencies=[auth])
    async def charge(request: ChargeRequest, key: Key) -> Charge:
        attempt = await pool.fetchval(
            """INSERT INTO fake_provider.attempts AS a VALUES ($1, 1)
               ON CONFLICT (idempotency_key) DO UPDATE SET attempts = a.attempts + 1 RETURNING attempts""",
            key,
        )
        fault = choose_fault(key, attempt)
        if fault is Fault.UNAVAILABLE:
            raise HTTPException(503, "try again later")
        if fault is Fault.TIMEOUT:
            await asyncio.sleep(hang_seconds)
            raise HTTPException(504, "timed out")
        if request.iban.endswith(DECLINED_SUFFIX):
            raise HTTPException(402, "account cannot receive payments")
        captured = await _capture(pool, key, request)
        if fault is Fault.REPLY_LOST:
            await asyncio.sleep(hang_seconds)
            raise HTTPException(504, "timed out")
        if fault is Fault.DUPLICATE:
            captured = await _capture(pool, key, request)
        return captured

    @app.post("/v1/voids", dependencies=[auth])
    async def void(key: Key) -> dict[str, str]:
        return {"state": await _void(pool, key)}

    @app.get("/v1/charges", dependencies=[auth])
    async def settlement(
        after: Annotated[int, Query(ge=0)] = 0, limit: Annotated[int, Query(ge=1, le=1000)] = 1000
    ) -> list[Charge]:
        rows = await pool.fetch(
            "SELECT * FROM fake_provider.charges WHERE seq > $1 ORDER BY seq LIMIT $2", after, limit
        )
        return [Charge.model_validate(dict(row)) for row in rows]

    return app
