"""PostgreSQL connection pool with timeouts, shared by every service."""

import asyncpg

COMMAND_TIMEOUT_SECONDS = 5


def create_pool(url: str, max_size: int = 10) -> asyncpg.Pool:
    return asyncpg.create_pool(
        url, min_size=1, max_size=max_size, command_timeout=COMMAND_TIMEOUT_SECONDS, timeout=5
    )
