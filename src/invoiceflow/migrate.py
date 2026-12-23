"""Apply numbered SQL files once, in order. Run with `python -m invoiceflow.migrate`."""

import asyncio
import logging
from importlib.resources import files

import asyncpg

LOCK_ID = 7_240_114  # any constant: stops two containers migrating at the same time
logger = logging.getLogger(__name__)


async def migrate(url: str) -> list[str]:
    connection = await asyncpg.connect(url, timeout=10)
    applied: list[str] = []
    try:
        await connection.execute("SELECT pg_advisory_lock($1)", LOCK_ID)
        await connection.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)")
        done = {row["name"] for row in await connection.fetch("SELECT name FROM schema_migrations")}
        scripts = sorted(files("invoiceflow").joinpath("migrations").iterdir(), key=lambda item: item.name)
        for script in scripts:
            if not script.name.endswith(".sql") or script.name in done:
                continue
            async with connection.transaction():
                await connection.execute(script.read_text(encoding="utf-8"))
                await connection.execute("INSERT INTO schema_migrations VALUES ($1)", script.name)
            applied.append(script.name)
    finally:
        await connection.close()  # also releases the advisory lock
    return applied


if __name__ == "__main__":  # pragma: no cover
    from invoiceflow.config import DatabaseSettings
    from invoiceflow.log import configure_logging

    configure_logging()
    names = asyncio.run(migrate(DatabaseSettings().database_url.get_secret_value()))
    logger.info("migrations applied", extra={"names": names})
