import asyncio
from collections.abc import Callable

import asyncpg
import httpx
import pytest

from invoiceflow.payments import PaymentClient, PaymentDeclined, PaymentRefused, PaymentUncertain
from invoiceflow.provider import Fault, create_provider, seeded_faults

KEY = "provider-test-key"


def no_faults(key: str, attempt: int) -> Fault:
    return Fault.NONE


def client_for(
    pool: asyncpg.Pool, faults: Callable[[str, int], Fault] = no_faults, key: str = KEY
) -> PaymentClient:
    app = create_provider(pool, KEY, faults, hang_seconds=0.5)
    # ASGITransport ignores timeouts, so `asyncio.timeout` in PaymentClient is what these tests exercise.
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://provider")
    return PaymentClient(http, key, timeout_seconds=0.15)


async def charge(client: PaymentClient, key: str = "pay-1", amount: int = 500, iban: str = "XX1"):  # type: ignore[no-untyped-def]
    return await client.charge(key, reference="inv-1", amount_minor=amount, currency="EUR", iban=iban)


def first_attempt(fault: Fault) -> Callable[[str, int], Fault]:
    return lambda key, attempt: fault if attempt == 1 else Fault.NONE


async def test_same_key_never_charges_twice(pool: asyncpg.Pool) -> None:
    client = client_for(pool)
    receipts = await asyncio.gather(*(charge(client) for _ in range(5)))
    assert len({receipt.charge_id for receipt in receipts}) == 1
    assert len(await client.settlement()) == 1


async def test_a_new_key_does_charge_again(pool: asyncpg.Pool) -> None:
    """The provider really can double charge. Only the caller's stable key prevents it."""
    client = client_for(pool)
    await charge(client, "a")
    await charge(client, "b")
    assert [c.reference for c in await client.settlement()] == ["inv-1", "inv-1"]


@pytest.mark.parametrize(
    ("fault", "captured_after_failure"),
    [(Fault.UNAVAILABLE, 0), (Fault.TIMEOUT, 0), (Fault.REPLY_LOST, 1)],
)
async def test_retry_after_each_fault_leaves_one_charge(
    pool: asyncpg.Pool, fault: Fault, captured_after_failure: int
) -> None:
    client = client_for(pool, first_attempt(fault))
    with pytest.raises(PaymentUncertain):
        await charge(client)
    assert len(await client.settlement()) == captured_after_failure
    receipt = await charge(client)
    assert [c.charge_id for c in await client.settlement()] == [receipt.charge_id]


async def test_request_delivered_twice_charges_once(pool: asyncpg.Pool) -> None:
    client = client_for(pool, first_attempt(Fault.DUPLICATE))
    await charge(client)
    assert [c.requests for c in await client.settlement()] == [2]


async def test_declined_account_is_final(pool: asyncpg.Pool) -> None:
    with pytest.raises(PaymentDeclined):
        await charge(client_for(pool), iban="XX0000")


async def test_reusing_a_key_for_another_amount_is_refused(pool: asyncpg.Pool) -> None:
    client = client_for(pool)
    await charge(client)
    with pytest.raises(PaymentRefused):
        await charge(client, amount=501)


async def test_void_refunds_a_captured_charge_and_can_repeat(pool: asyncpg.Pool) -> None:
    client = client_for(pool)
    await charge(client)
    assert [await client.void("pay-1"), await client.void("pay-1")] == ["refunded", "refunded"]


async def test_void_before_charge_blocks_a_late_request(pool: asyncpg.Pool) -> None:
    client = client_for(pool)
    assert await client.void("pay-1") == "voided"
    with pytest.raises(PaymentRefused):
        await charge(client)
    assert [c.state for c in await client.settlement()] == ["voided"]


async def test_settlement_reads_every_page(pool: asyncpg.Pool) -> None:
    client = client_for(pool)
    for number in range(5):
        await charge(client, f"k{number}")
    assert len(await client.settlement(page_size=2)) == 5


async def test_wrong_api_key_is_refused(pool: asyncpg.Pool) -> None:
    with pytest.raises(PaymentRefused):
        await charge(client_for(pool, key="wrong"))


def test_faults_repeat_for_a_seed_and_match_the_configured_share() -> None:
    choose = seeded_faults(seed=1, percent=40)
    drawn = [choose(f"k{n}", 1) for n in range(2000)]
    assert drawn == [choose(f"k{n}", 1) for n in range(2000)]
    assert 0.35 < sum(fault is not Fault.NONE for fault in drawn) / 2000 < 0.45
    assert set(drawn) == set(Fault)
