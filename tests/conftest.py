import os
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from itertools import count
from pathlib import Path

import asyncpg
import pytest

from invoiceflow import synthetic
from invoiceflow.db import create_pool
from invoiceflow.domain import ExtractedInvoice, Submission
from invoiceflow.extraction import TextInvoiceExtractor
from invoiceflow.migrate import migrate
from invoiceflow.store import Store

TODAY = datetime.now(UTC).date()
numbers = count(1)


@pytest.fixture(scope="session")
def server_url() -> Iterator[str]:
    """A real PostgreSQL: the CI service when TEST_DATABASE_URL is set, else the copy bundled by pgserver."""
    if url := os.environ.get("TEST_DATABASE_URL"):
        yield url
        return
    import pgserver

    server = pgserver.get_server(Path(__file__).parent.parent / ".pgdata")
    yield server.get_uri()
    server.cleanup()


@pytest.fixture
async def database_url(server_url: str) -> AsyncIterator[str]:
    name = f"test_{os.getpid()}_{next(numbers)}"
    admin = await asyncpg.connect(server_url)
    await admin.execute(f"CREATE DATABASE {name}")
    url = f"{server_url.rsplit('/', 1)[0]}/{name}"
    await migrate(url)
    yield url
    await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    await admin.close()


@pytest.fixture
async def pool(database_url: str) -> AsyncIterator[asyncpg.Pool]:
    """Connected as the owner, for test setup and the parts that are not under test."""
    async with create_pool(database_url) as pool:
        yield pool


def pool_as(role: str, url: str) -> asyncpg.Pool:
    return asyncpg.create_pool(url, min_size=1, max_size=10, server_settings={"role": role})


@pytest.fixture
async def store(pool: asyncpg.Pool, database_url: str) -> AsyncIterator[Store]:
    """Runs with the rights of the application role, so every test also checks that they are enough."""
    await Store(pool).seed(synthetic.vendors(), synthetic.purchase_orders(), [synthetic.closed_period(TODAY)])
    async with pool_as("invoiceflow_app", database_url) as app_pool:
        yield Store(app_pool)


def document(scenario: str = "auto_pay") -> str:
    return next(c.document for c in synthetic.build_batch(100, seed=1, today=TODAY) if c.scenario == scenario)


def extracted(scenario: str = "auto_pay", **changes: object) -> ExtractedInvoice:
    return TextInvoiceExtractor().extract(document(scenario)).model_copy(update=changes)


def submission(invoice_id: str = "inv-1", scenario: str = "auto_pay", by: str = "sam") -> Submission:
    return Submission(invoice_id=invoice_id, submitted_by=by, document=document(scenario))
