"""Versioned migration runner. Tables are only ever created here, never at application startup.

Each file applies in its own transaction. Concurrent runners serialize on an advisory lock, and a
checksum catches an already-applied migration that was later edited. Run with
``python -m phalanx.migrations``.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import asyncpg

from phalanx.config import load_settings
from phalanx.core.errors import DatabaseUnavailableError, MigrationError

# An arbitrary fixed key, so every runner against a database contends for the same lock.
_ADVISORY_LOCK_KEY = 7_203_114_865
_CONNECTION_FAILURES = (
    OSError,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
)
_FILENAME = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")
_CREATE_HISTORY = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     text PRIMARY KEY,
    checksum    text NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now()
)
"""


@dataclass(frozen=True)
class Migration:
    version: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode("utf-8")).hexdigest()


def load_migrations(directory: Path) -> tuple[Migration, ...]:
    """Read migration files in version order, rejecting names or numbering that are ambiguous."""
    files = sorted(path for path in directory.glob("*") if path.suffix == ".sql")
    migrations: list[Migration] = []
    for position, path in enumerate(files, start=1):
        match = _FILENAME.match(path.name)
        if match is None:
            raise MigrationError(f"bad migration filename: {path.name}")
        if int(match.group(1)) != position:
            raise MigrationError(f"migration {path.name} is out of sequence, expected {position}")
        migrations.append(Migration(version=path.stem, sql=path.read_text(encoding="utf-8")))
    if not migrations:
        raise MigrationError(f"no migrations found in {directory}")
    return tuple(migrations)


async def _apply_pending(conn: asyncpg.Connection, migrations: tuple[Migration, ...]) -> list[str]:
    await conn.execute(_CREATE_HISTORY)
    rows = await conn.fetch("SELECT version, checksum FROM schema_migrations")
    applied = {row["version"]: row["checksum"] for row in rows}
    unknown = applied.keys() - {migration.version for migration in migrations}
    if unknown:
        raise MigrationError(f"database has migrations missing from disk: {sorted(unknown)}")

    newly_applied: list[str] = []
    for migration in migrations:
        recorded = applied.get(migration.version)
        if recorded == migration.checksum:
            continue
        if recorded is not None:
            raise MigrationError(f"applied migration {migration.version} was edited")
        async with conn.transaction():
            await conn.execute(migration.sql)
            await conn.execute(
                "INSERT INTO schema_migrations (version, checksum) VALUES ($1, $2)",
                migration.version,
                migration.checksum,
            )
        newly_applied.append(migration.version)
    return newly_applied


async def migrate(
    dsn: str, directory: Path, *, connect_timeout_s: float, command_timeout_s: float
) -> list[str]:
    """Apply every pending migration, returning the versions applied. Safe to re-run or race.

    Raises ``DatabaseUnavailableError`` if the connection fails or an operation times out, including
    a wait behind another runner. Raises ``MigrationError`` if a migration itself is rejected.
    """
    migrations = load_migrations(directory)
    try:
        conn = await asyncpg.connect(
            dsn, timeout=connect_timeout_s, command_timeout=command_timeout_s
        )
        try:
            await conn.execute("SELECT pg_advisory_lock($1)", _ADVISORY_LOCK_KEY)
            return await _apply_pending(conn, migrations)
        finally:
            # Ending the session releases the advisory lock, so a failure cannot leave it held.
            conn.terminate()
    except _CONNECTION_FAILURES as error:
        raise DatabaseUnavailableError(f"database failure: {type(error).__name__}") from error
    except asyncpg.PostgresError as error:
        raise MigrationError(f"migration failed: {error}") from error


def main() -> None:
    settings = load_settings()
    applied = asyncio.run(
        migrate(
            settings.database_url.get_secret_value(),
            settings.migrations_dir,
            connect_timeout_s=settings.db_connect_timeout_s,
            command_timeout_s=settings.db_command_timeout_s,
        )
    )
    print(f"applied: {applied}" if applied else "database is up to date")


if __name__ == "__main__":
    main()
