"""The services connect with roles that cannot rewrite history, even if a service is taken over."""

import asyncpg
import pytest

from invoiceflow.store import Store
from tests.conftest import pool_as, submission


@pytest.mark.parametrize("table", ["audit_log", "ledger_journals"])
@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE {} SET invoice_id = invoice_id",
        "DELETE FROM {}",
        "TRUNCATE {}",
        "ALTER TABLE {} DISABLE TRIGGER ALL",
        "ALTER TABLE {} DISABLE TRIGGER USER",
        "DROP TABLE {}",
    ],
)
async def test_the_app_cannot_change_history_or_switch_off_the_guard(
    store: Store, database_url: str, table: str, statement: str
) -> None:
    await store.receive(submission())
    async with pool_as("invoiceflow_app", database_url) as pool:
        # "permission denied" and "must be owner" come from PostgreSQL, before the trigger is reached.
        with pytest.raises(asyncpg.InsufficientPrivilegeError, match=r"permission denied|must be owner"):
            await pool.execute(statement.format(table))


async def test_the_app_can_only_read_and_append_to_the_history_tables(database_url: str) -> None:
    async with pool_as("invoiceflow_app", database_url) as pool:
        rows = await pool.fetch(
            """SELECT table_name, privilege_type FROM information_schema.role_table_grants
               WHERE grantee = 'invoiceflow_app' AND table_name IN ('audit_log', 'ledger_journals')"""
        )
    assert {tuple(row) for row in rows} == {
        (table, right) for table in ("audit_log", "ledger_journals") for right in ("SELECT", "INSERT")
    }


@pytest.mark.parametrize(
    ("role", "statement"),
    [
        ("invoiceflow_app", "UPDATE vendors SET iban = 'XX999999'"),
        ("invoiceflow_app", "UPDATE purchase_orders SET amount_minor = 1"),
        ("invoiceflow_app", "SELECT 1 FROM fake_provider.charges"),
        ("invoiceflow_app", "CREATE TABLE public.mine (id int)"),
        ("invoiceflow_provider", "SELECT 1 FROM invoices"),
    ],
)
async def test_each_role_is_kept_to_its_own_work(database_url: str, role: str, statement: str) -> None:
    async with pool_as(role, database_url) as pool:
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await pool.execute(statement)


async def test_the_roles_have_no_special_powers(pool: asyncpg.Pool) -> None:
    rows = await pool.fetch(
        """SELECT rolname FROM pg_roles WHERE rolname IN ('invoiceflow_app', 'invoiceflow_provider')
           AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolreplication)"""
    )
    assert len(rows) == 2
