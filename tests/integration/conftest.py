"""Real Postgres for integration tests, with a fresh database per test.

These fail, rather than skip, when Postgres is unreachable: a skipped integration suite looks green
while proving nothing about leases or fencing.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from phalanx.migrations import migrate

MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"
CONNECT_TIMEOUT_S = 5.0
COMMAND_TIMEOUT_S = 30.0


async def connect(dsn: str) -> asyncpg.Connection:
    """Every test connection has a deadline on connecting and on each command."""
    return await asyncpg.connect(dsn, timeout=CONNECT_TIMEOUT_S, command_timeout=COMMAND_TIMEOUT_S)


def _admin_dsn() -> str:
    return os.environ.get(
        "PHALANX_DATABASE_URL", "postgresql://phalanx:phalanx@localhost:5432/phalanx"
    )


def _with_database(dsn: str, name: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit(parts._replace(path=f"/{name}"))


@pytest.fixture
async def empty_dsn() -> AsyncIterator[str]:
    """A DSN for a brand-new empty database, dropped after the test."""
    admin_dsn = _admin_dsn()
    name = f"phalanx_test_{uuid.uuid4().hex}"
    admin = await connect(admin_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        try:
            yield _with_database(admin_dsn, name)
        finally:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close(timeout=CONNECT_TIMEOUT_S)


@pytest.fixture
async def migrated_dsn(empty_dsn: str) -> str:
    await migrate(
        empty_dsn,
        MIGRATIONS,
        connect_timeout_s=CONNECT_TIMEOUT_S,
        command_timeout_s=COMMAND_TIMEOUT_S,
    )
    return empty_dsn


@pytest.fixture
async def conn(migrated_dsn: str) -> AsyncIterator[asyncpg.Connection]:
    connection = await connect(migrated_dsn)
    try:
        yield connection
    finally:
        await connection.close(timeout=CONNECT_TIMEOUT_S)
