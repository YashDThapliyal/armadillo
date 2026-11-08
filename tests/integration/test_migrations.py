"""The runner must apply cleanly, re-run as a no-op, survive a race, and refuse tampering."""

import asyncio
import shutil
from pathlib import Path

import pytest

from phalanx.core.errors import DatabaseUnavailableError, MigrationError
from phalanx.migrations import _ADVISORY_LOCK_KEY, load_migrations, migrate

from .conftest import COMMAND_TIMEOUT_S, CONNECT_TIMEOUT_S, MIGRATIONS, connect

pytestmark = pytest.mark.integration


async def run(dsn: str, directory: Path = MIGRATIONS) -> list[str]:
    return await migrate(
        dsn, directory, connect_timeout_s=CONNECT_TIMEOUT_S, command_timeout_s=COMMAND_TIMEOUT_S
    )


async def test_applies_to_fresh_database(empty_dsn: str) -> None:
    assert await run(empty_dsn) == [
        "0001_initial",
        "0002_execution_outcome",
        "0003_finding_relations",
        "0004_deferred_work",
        "0005_resource_relevance",
        "0006_routing_snapshot",
        "0007_task_checkpoint_findings",
        "0008_run_provenance",
    ]
    conn = await connect(empty_dsn)
    try:
        tables = {
            row["tablename"]
            for row in await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            )
        }
    finally:
        await conn.close(timeout=CONNECT_TIMEOUT_S)
    assert tables >= {
        "runs",
        "tasks",
        "graph_nodes",
        "graph_edges",
        "evidence",
        "findings",
        "finding_evidence",
        "events",
        "verdicts",
        "dead_letters",
        "budget_ledger",
        "tool_executions",
        "chains",
        "chain_hops",
        "attacker_capabilities",
        "provided_capabilities",
        "deferred_work",
        "provided_resources",
        "task_checkpoint_findings",
    }


async def test_re_running_is_a_no_op(empty_dsn: str) -> None:
    assert await run(empty_dsn) == [
        "0001_initial",
        "0002_execution_outcome",
        "0003_finding_relations",
        "0004_deferred_work",
        "0005_resource_relevance",
        "0006_routing_snapshot",
        "0007_task_checkpoint_findings",
        "0008_run_provenance",
    ]
    assert await run(empty_dsn) == []


async def test_concurrent_runners_apply_once(empty_dsn: str) -> None:
    results = await asyncio.gather(*(run(empty_dsn) for _ in range(8)))
    assert sorted(len(applied) for applied in results) == [0] * 7 + [8]


async def test_edited_migration_is_refused(empty_dsn: str, tmp_path: Path) -> None:
    (tmp_path / "0001_first.sql").write_text("CREATE TABLE a (id int);")
    await run(empty_dsn, tmp_path)
    (tmp_path / "0001_first.sql").write_text("CREATE TABLE a (id bigint);")
    with pytest.raises(MigrationError, match="edited"):
        await run(empty_dsn, tmp_path)


async def test_failed_migration_leaves_nothing_behind(empty_dsn: str, tmp_path: Path) -> None:
    (tmp_path / "0001_bad.sql").write_text(
        "CREATE TABLE a (id int); SELECT nonexistent_function();"
    )
    with pytest.raises(MigrationError):
        await run(empty_dsn, tmp_path)
    conn = await connect(empty_dsn)
    try:
        assert await conn.fetchval("SELECT to_regclass('a')") is None
        assert await conn.fetchval("SELECT count(*) FROM schema_migrations") == 0
    finally:
        await conn.close(timeout=CONNECT_TIMEOUT_S)


async def test_database_ahead_of_disk_is_refused(empty_dsn: str, tmp_path: Path) -> None:
    await run(empty_dsn)
    (tmp_path / "0001_other.sql").write_text("SELECT 1;")
    with pytest.raises(MigrationError, match="missing from disk"):
        await run(empty_dsn, tmp_path)


async def test_unreachable_database_is_a_typed_transient_error() -> None:
    with pytest.raises(DatabaseUnavailableError):
        await migrate(
            "postgresql://nobody:x@127.0.0.1:1/none",
            MIGRATIONS,
            connect_timeout_s=1.0,
            command_timeout_s=1.0,
        )


async def test_timing_out_behind_another_runner_is_transient(empty_dsn: str) -> None:
    holder = await connect(empty_dsn)
    try:
        await holder.execute("SELECT pg_advisory_lock($1)", _ADVISORY_LOCK_KEY)
        with pytest.raises(DatabaseUnavailableError):
            await migrate(
                empty_dsn, MIGRATIONS, connect_timeout_s=CONNECT_TIMEOUT_S, command_timeout_s=0.2
            )
    finally:
        await holder.close(timeout=CONNECT_TIMEOUT_S)


@pytest.mark.parametrize(
    ("names", "message"),
    [
        (["bad.sql"], "bad migration filename"),
        (["0002_late.sql"], "out of sequence"),
        ([], "no migrations"),
    ],
)
def test_bad_migration_directories_are_refused(
    tmp_path: Path, names: list[str], message: str
) -> None:
    for name in names:
        (tmp_path / name).write_text("SELECT 1;")
    with pytest.raises(MigrationError, match=message):
        load_migrations(tmp_path)


def test_packaged_migrations_are_valid(tmp_path: Path) -> None:
    shutil.copytree(MIGRATIONS, tmp_path / "m")
    assert load_migrations(tmp_path / "m")
