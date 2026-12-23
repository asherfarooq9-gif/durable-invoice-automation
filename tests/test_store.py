import asyncio

import asyncpg
import pytest

from invoiceflow.domain import PaymentReceipt, Role, Status
from invoiceflow.migrate import migrate
from invoiceflow.store import LedgerPeriodClosed, Store
from tests.conftest import extracted, submission


async def received(store: Store, *ids: str) -> None:
    for invoice_id in ids:
        await store.receive(submission(invoice_id))


async def status_of(store: Store, invoice_id: str) -> str:
    row = await store.get(invoice_id)
    assert row is not None
    return row.status


async def test_migrate_twice_is_harmless(database_url: str) -> None:
    assert await migrate(database_url) == []


async def test_receive_twice_keeps_one_invoice_and_one_audit_entry(store: Store) -> None:
    await received(store, "a", "a")
    assert await status_of(store, "a") == Status.RECEIVED
    assert [entry.event_key for entry in await store.audit("a")] == ["received"]


async def test_only_one_of_many_simultaneous_copies_wins(store: Store) -> None:
    ids = [f"copy-{n}" for n in range(8)]
    await received(store, *ids)
    wins = await asyncio.gather(*(store.claim(i, extracted()) for i in ids))
    assert sorted(wins) == [False] * 7 + [True]
    winner = ids[wins.index(True)]
    assert await store.claim(winner, extracted())  # a retry of the winner still wins


async def test_closed_unpaid_invoice_can_be_sent_again(store: Store) -> None:
    await received(store, "a", "b")
    assert await store.claim("a", extracted())
    await store.close_unpaid("a", Status.REJECTED, "wrong", "ann")
    assert await store.claim("b", extracted())


async def reserved(pool: asyncpg.Pool) -> int:
    value = await pool.fetchval("SELECT sum(reserved_minor) FROM purchase_orders")
    return int(value)


async def test_reservation_is_idempotent_and_released_once(store: Store, pool: asyncpg.Pool) -> None:
    await received(store, "a")
    assert await store.reserve("a", "PO-1001", 500)
    assert await store.reserve("a", "PO-1001", 500)
    assert await reserved(pool) == 500
    await store.close_unpaid("a", Status.REJECTED, "no", "ann")
    await store.close_unpaid("a", Status.REJECTED, "no", "ann")
    assert await reserved(pool) == 0
    assert not await store.reserve("a", "PO-1001", 500)  # late retry after release
    assert await reserved(pool) == 0


async def test_parallel_reservations_never_overspend_the_order(store: Store, pool: asyncpg.Pool) -> None:
    await pool.execute("UPDATE purchase_orders SET amount_minor = 1000 WHERE po_number = 'PO-1001'")
    ids = [f"r{n}" for n in range(6)]
    await received(store, *ids)
    results = await asyncio.gather(*(store.reserve(i, "PO-1001", 400) for i in ids))
    assert sum(results) == 2
    assert await reserved(pool) == 800


async def test_late_event_cannot_reopen_a_closed_invoice(store: Store) -> None:
    await received(store, "a")
    await store.close_unpaid("a", Status.EXPIRED, "nobody answered", "system")
    await store.request_approval("a", Role.MANAGER, ["x"])
    assert await status_of(store, "a") == Status.EXPIRED


async def test_posting_twice_makes_one_journal(store: Store, pool: asyncpg.Pool) -> None:
    await received(store, "a")
    receipt = PaymentReceipt(charge_id="ch_1", amount_minor=500, currency="EUR")
    await store.post_ledger("a", extracted(), receipt)
    await store.post_ledger("a", extracted(), receipt)
    assert await pool.fetchval("SELECT count(*) FROM ledger_journals") == 1
    assert await status_of(store, "a") == Status.PAID


async def test_closed_period_refuses_posting(store: Store, pool: asyncpg.Pool) -> None:
    await received(store, "a")
    receipt = PaymentReceipt(charge_id="ch_1", amount_minor=500, currency="EUR")
    with pytest.raises(LedgerPeriodClosed):
        await store.post_ledger("a", extracted("closed_period"), receipt)
    assert await pool.fetchval("SELECT count(*) FROM ledger_journals") == 0


@pytest.mark.parametrize(
    "statement",
    ["UPDATE audit_log SET actor = 'x'", "DELETE FROM audit_log", "TRUNCATE audit_log"],
)
async def test_audit_log_cannot_be_changed(store: Store, pool: asyncpg.Pool, statement: str) -> None:
    await received(store, "a")
    with pytest.raises(asyncpg.InsufficientPrivilegeError, match="append-only"):
        await pool.execute(statement)


async def test_listing_pages_by_id_and_filters_by_status(store: Store) -> None:
    await received(store, "a", "b", "c")
    await store.close_unpaid("b", Status.REJECTED, "no", "ann")
    assert [i.invoice_id for i in await store.list_invoices(None, "", 2)] == ["a", "b"]
    assert [i.invoice_id for i in await store.list_invoices(None, "b", 2)] == ["c"]
    assert [i.invoice_id for i in await store.list_invoices(Status.REJECTED, "", 10)] == ["b"]


async def test_similar_invoice_is_found_but_not_itself(store: Store) -> None:
    await received(store, "a", "b")
    first, second = extracted(), extracted(invoice_number="OTHER-1")
    await store.claim("a", first)
    assert not await store.has_similar("a", first)
    await store.claim("b", second)
    assert await store.has_similar("b", second)


async def test_parallel_auto_approvals_never_pass_the_daily_limit(store: Store) -> None:
    ids = [f"i{n}" for n in range(12)]
    await received(store, *ids)
    allowed = await asyncio.gather(*(store.auto_approve(i, "V-ACME", 100, 500) for i in ids))
    assert sum(allowed) == 5
    winner = ids[allowed.index(True)]
    assert await store.auto_approve(winner, "V-ACME", 100, 500)  # a retry keeps its place
    assert await store.auto_approve(ids[allowed.index(False)], "V-BLOCKED", 100, 500)


async def test_daily_allowance_comes_back_after_24_hours(store: Store, pool: asyncpg.Pool) -> None:
    await received(store, "a", "b")
    assert await store.auto_approve("a", "V-ACME", 500, 500)
    assert not await store.auto_approve("b", "V-ACME", 1, 500)
    await pool.execute("UPDATE auto_approvals SET approved_at = now() - interval '24 hours 1 second'")
    assert await store.auto_approve("b", "V-ACME", 1, 500)


async def test_an_invoice_that_needs_attention_keeps_its_claim_and_budget(
    store: Store, pool: asyncpg.Pool
) -> None:
    """Its money may be out, so a second copy must not be paid."""
    await received(store, "a", "b")
    assert await store.claim("a", extracted())
    assert await store.reserve("a", "PO-1001", 500)
    await store.close_unpaid("a", Status.NEEDS_ATTENTION, "unexpected TypeError", "system")
    assert not await store.claim("b", extracted())
    assert (await status_of(store, "a"), await reserved(pool)) == (Status.NEEDS_ATTENTION, 500)
