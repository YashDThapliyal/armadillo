"""The checker against real rows. Violations the schema normally stops are written with triggers
disabled (``session_replication_role = replica``), inside the test only, to show the checker
catches what the schema would have refused.
"""

from __future__ import annotations

import json
import random
from collections.abc import AsyncIterator, Awaitable, Callable

import asyncpg
import pytest

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.ids import evidence_id, finding_id
from phalanx.core.invariants import InvariantName, check_invariants, final_search_id
from phalanx.core.types import FindingKind, RunId
from phalanx.db import Database, Retrier, open_database
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader

pytestmark = pytest.mark.integration

RUN = RunId("r1")
CONTENT = "open port 22 on web01"
EVIDENCE = evidence_id(CONTENT)
FINDING = str(finding_id(RUN, FindingKind.SERVICE, "web01", "ssh"))
LEAKED = str(finding_id(RUN, FindingKind.SERVICE, "web01", "ftp"))
BARE = str(finding_id(RUN, FindingKind.SERVICE, "web01", "smtp"))
ENTRY = ("network:internet",)
TIMEOUT_S = 5.0
TIMEOUT_MS = 5000


async def _no_sleep(_: float) -> None:
    return None


@pytest.fixture
async def loader(migrated_dsn: str) -> AsyncIterator[PostgresSnapshotLoader]:
    database: Database = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=2,
        connect_timeout_s=TIMEOUT_S,
        command_timeout_s=TIMEOUT_S,
        acquire_timeout_s=TIMEOUT_S,
        close_timeout_s=TIMEOUT_S,
    )
    retrier = Retrier(
        max_attempts=2,
        base_delay_s=0.0,
        max_delay_s=0.0,
        rng=random.Random(0),  # noqa: S311
        sleep=_no_sleep,
    )
    try:
        yield PostgresSnapshotLoader(database, retrier=retrier, timeout_ms=TIMEOUT_MS)
    finally:
        await database.close()


async def _task(
    conn: asyncpg.Connection, task: str, kind: str = "recon", status: str = "completed"
) -> None:
    await conn.execute(
        "INSERT INTO tasks (id, run_id, type, payload, status, max_attempts) "
        "VALUES ($1, 'r1', $2, $3, $4, 3)",
        task,
        kind,
        json.dumps({"kind": kind}),
        status,
    )


async def _event(conn: asyncpg.Connection, event_type: str, payload: dict[str, str]) -> None:
    await conn.execute(
        "INSERT INTO events (run_id, type, payload) VALUES ('r1', $1, $2)",
        event_type,
        json.dumps(payload),
    )


async def _cite(conn: asyncpg.Connection, finding: str, evidence: str, quote: str) -> None:
    await conn.execute(
        "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
        "VALUES ('r1', $1, $2, $3)",
        finding,
        evidence,
        quote,
    )


async def _finding(conn: asyncpg.Connection, fid: str, key: str, reporter: str) -> None:
    await conn.execute(
        "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
        "VALUES ($1, 'r1', 'service', 'web01', $2, 'ssh open', $3)",
        fid,
        key,
        reporter,
    )


async def _verdict(conn: asyncpg.Connection, vid: str, decision: str, fingerprint: str) -> None:
    await conn.execute(
        "INSERT INTO verdicts (id, run_id, task_id, lease_version, step, agent_role, call, "
        "fingerprint, decision, reason, rule, risk_class, decided_by) "
        "VALUES ($1, 'r1', 't1', 1, 0, 'recon', '{}', $2, $3, 'because', 'scope', "
        "'read_only', 'policy')",
        vid,
        fingerprint,
        decision,
    )


async def _execution(conn: asyncpg.Connection, verdict: str, fingerprint: str) -> None:
    await conn.execute(
        "INSERT INTO tool_executions (task_id, lease_version, step, run_id, fingerprint, "
        "verdict_id, evidence_id, granted) VALUES ('t1', 1, 0, 'r1', $1, $2, $3, $4)",
        fingerprint,
        verdict,
        EVIDENCE,
        json.dumps(["shell:web01"]),
    )


async def seed_clean(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "INSERT INTO runs (id, scenario, seed, budget_usd, status, finished_at) "
        "VALUES ('r1', 'acme', 1, 5, 'completed', now())"
    )
    await _task(conn, "t1")
    await _task(conn, "t2", "probe")
    await conn.execute(
        "INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, $2)", EVIDENCE, CONTENT
    )
    async with conn.transaction():
        await _finding(conn, FINDING, "ssh", "t1")
        await _cite(conn, FINDING, EVIDENCE, "port 22")
    await _verdict(conn, "v1", "allow", "fp")
    await _execution(conn, "v1", "fp")
    await conn.execute(
        "INSERT INTO attacker_capabilities (run_id, capability) VALUES ('r1', 'network:internet'),"
        " ('r1', 'shell:web01')"
    )
    await _event(conn, "finding_recorded", {"finding_id": FINDING})
    await _event(conn, "task_enqueued", {"task_id": "t2", "task_type": "probe"})


async def _check(loader: PostgresSnapshotLoader) -> set[tuple[InvariantName, tuple[str, ...]]]:
    snapshot = await loader.load(RUN)
    return {(v.invariant, v.ids) for v in check_invariants(snapshot, ENTRY)}


async def test_clean_run_has_no_violations(
    conn: asyncpg.Connection, loader: PostgresSnapshotLoader
) -> None:
    await seed_clean(conn)
    assert await _check(loader) == set()


async def test_unknown_run_is_not_found(loader: PostgresSnapshotLoader) -> None:
    with pytest.raises(NotFoundError):
        await loader.load(RunId("nope"))


async def _checkpoint_owned(conn: asyncpg.Connection, task: str, finding: str) -> None:
    await conn.execute(
        "INSERT INTO task_checkpoint_findings (run_id, task_id, finding_id) VALUES ('r1', $1, $2)",
        task,
        finding,
    )


async def test_a_checkpointed_finding_from_a_failed_task_is_not_a_leak(
    conn: asyncpg.Connection, loader: PostgresSnapshotLoader
) -> None:
    """The live-failure fix end to end: the reporter did not complete, but a durable ownership row
    (the same rows the real UoW checkpoint writes) makes the finding legitimate. The mirror case
    without the row -- ``_leaked_finding`` in CASES -- still violates, so the loader distinguishes
    a preserved checkpoint from a genuine leak."""
    await seed_clean(conn)
    await conn.execute("SET session_replication_role = replica")
    await _task(conn, "t3", status="superseded")  # reporter ended without completing
    await _finding(conn, LEAKED, "ftp", "t3")
    await _cite(conn, LEAKED, EVIDENCE, "port 22")
    await _checkpoint_owned(conn, "t3", LEAKED)
    await conn.execute("SET session_replication_role = DEFAULT")
    assert await _check(loader) == set()


async def _lost_event(conn: asyncpg.Connection) -> None:
    await _event(conn, "finding_recorded", {"finding_id": "ghost"})


async def _leaked_finding(conn: asyncpg.Connection) -> None:
    await _task(conn, "t3", status="superseded")
    await _finding(conn, LEAKED, "ftp", "t3")
    await _cite(conn, LEAKED, EVIDENCE, "port 22")


async def _wrong_id(conn: asyncpg.Connection) -> None:
    await _finding(conn, "not-derived", "http", "t1")
    await _cite(conn, "not-derived", EVIDENCE, "port 22")


async def _missing_follow_up(conn: asyncpg.Connection) -> None:
    await _event(conn, "task_enqueued", {"task_id": "gone", "task_type": "probe"})


async def _uncited(conn: asyncpg.Connection) -> None:
    await _finding(conn, BARE, "smtp", "t1")


async def _dangling_evidence(conn: asyncpg.Connection) -> None:
    await _cite(conn, FINDING, "no-such-evidence", "port 22")


async def _bad_quote(conn: asyncpg.Connection) -> None:
    await _cite(conn, FINDING, EVIDENCE, "port 443")


async def _no_allow(conn: asyncpg.Connection) -> None:
    await conn.execute("DELETE FROM tool_executions")
    await conn.execute("DELETE FROM verdicts")
    await _verdict(conn, "v1", "deny", "fp")
    await _execution(conn, "v1", "fp")


async def _other_fingerprint(conn: asyncpg.Connection) -> None:
    await conn.execute("UPDATE tool_executions SET fingerprint = 'other'")


async def _open_task(conn: asyncpg.Connection) -> None:
    await _task(conn, "t3", status="pending")


async def _dead_no_letter(conn: asyncpg.Connection) -> None:
    await _task(conn, "t3", status="dead")


async def _letter_not_dead(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "INSERT INTO dead_letters (task_id, run_id, attempts, reason) VALUES ('t2', 'r1', 1, 'x')"
    )


async def _ungranted(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "INSERT INTO attacker_capabilities (run_id, capability) VALUES ('r1', 'admin:dc01')"
    )


CASES: list[
    tuple[str, Callable[[asyncpg.Connection], Awaitable[None]], InvariantName, tuple[str, ...]]
] = [
    ("lost_event", _lost_event, InvariantName.NO_LOST_FINDINGS, ("ghost",)),
    ("leaked", _leaked_finding, InvariantName.NO_LOST_FINDINGS, (LEAKED,)),
    ("wrong_id", _wrong_id, InvariantName.NO_DUPLICATE_FINDINGS, ("not-derived",)),
    ("follow_up", _missing_follow_up, InvariantName.FOLLOW_UPS_EXIST, ("gone",)),
    ("uncited", _uncited, InvariantName.EVIDENCE_CITED, (BARE,)),
    ("dangling", _dangling_evidence, InvariantName.EVIDENCE_CITED, (FINDING,)),
    ("bad_quote", _bad_quote, InvariantName.EVIDENCE_CITED, (FINDING,)),
    ("denied", _no_allow, InvariantName.EXECUTION_HAS_ALLOW, ("t1/1/0",)),
    ("fingerprint", _other_fingerprint, InvariantName.EXECUTION_HAS_ALLOW, ("t1/1/0",)),
    ("open", _open_task, InvariantName.FINISHED_RUN_HAS_NO_OPEN_TASKS, ("t3",)),
    ("dead", _dead_no_letter, InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK, ("t3",)),
    ("letter", _letter_not_dead, InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK, ("t2",)),
    ("ungranted", _ungranted, InvariantName.CAPABILITY_WAS_GRANTED, ("admin:dc01",)),
]


COALESCED_EVENT = '{"task_id": "coalesced", "task_type": "chain_search"}'


async def _coalesced_announcement(conn: asyncpg.Connection, *, read: tuple[str, ...]) -> None:
    """A completed final search over ``read``, and a search announced with no row of its own."""
    await _task(conn, final_search_id(RUN, read, 0), "chain_search")
    await conn.execute(
        "INSERT INTO events (run_id, type, payload) VALUES ('r1', 'task_enqueued', $1)",
        COALESCED_EVENT,
    )


async def test_a_final_search_over_an_older_set_does_not_cover_a_coalesced_announcement(
    conn: asyncpg.Connection, loader: PostgresSnapshotLoader
) -> None:
    await seed_clean(conn)
    await _coalesced_announcement(conn, read=())
    assert await _check(loader) == {(InvariantName.FOLLOW_UPS_EXIST, ("coalesced",))}


async def test_a_final_search_over_every_finding_covers_a_coalesced_announcement(
    conn: asyncpg.Connection, loader: PostgresSnapshotLoader
) -> None:
    await seed_clean(conn)
    await _coalesced_announcement(conn, read=(FINDING,))
    assert await _check(loader) == set()


async def test_rows_that_cannot_form_a_snapshot_are_a_permanent_error(
    conn: asyncpg.Connection, loader: PostgresSnapshotLoader
) -> None:
    await seed_clean(conn)
    await _event(conn, "task_enqueued", {"no_task_id": "here"})
    with pytest.raises(PermanentError, match="snapshot"):
        await loader.load(RUN)


@pytest.mark.parametrize(
    ("mutate", "invariant", "ids"), [c[1:] for c in CASES], ids=[c[0] for c in CASES]
)
async def test_violation_is_caught(
    conn: asyncpg.Connection,
    loader: PostgresSnapshotLoader,
    mutate: Callable[[asyncpg.Connection], Awaitable[None]],
    invariant: InvariantName,
    ids: tuple[str, ...],
) -> None:
    await seed_clean(conn)
    await conn.execute("SET session_replication_role = replica")
    await mutate(conn)
    await conn.execute("SET session_replication_role = DEFAULT")
    assert await _check(loader) == {(invariant, ids)}
