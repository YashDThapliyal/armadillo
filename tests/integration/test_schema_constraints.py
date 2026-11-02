"""Rules the database enforces itself. Each test is a write that must not get through."""

import hashlib
import json
from collections.abc import Awaitable

import asyncpg
import pytest

pytestmark = pytest.mark.integration

SHA_OF_X = hashlib.sha256(b"x").hexdigest()


async def seed_run(conn: asyncpg.Connection, run: str = "r1") -> None:
    await conn.execute(
        "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, 'acme', 1, 5)", run
    )


async def seed_task(
    conn: asyncpg.Connection,
    task: str = "t1",
    *,
    run: str = "r1",
    task_type: str = "recon",
    status: str = "pending",
) -> None:
    await conn.execute(
        "INSERT INTO tasks (id, run_id, type, payload, status, max_attempts) "
        "VALUES ($1, $2, $3, $4, $5, 3)",
        task,
        run,
        task_type,
        json.dumps({"kind": task_type}),
        status,
    )


async def seed_verdict(conn: asyncpg.Connection, verdict: str, decision: str, step: int) -> None:
    await conn.execute(
        "INSERT INTO verdicts (id, run_id, task_id, lease_version, step, agent_role, call, "
        "fingerprint, decision, reason, rule, risk_class, decided_by) "
        "VALUES ($1, 'r1', 't1', 1, $2, 'recon', '{}', 'f', $3, 'because', 'scope.zones', "
        "'read_only', 'policy')",
        verdict,
        step,
        decision,
    )


async def record_execution(conn: asyncpg.Connection, verdict: str, step: int) -> None:
    await conn.execute(
        "INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, 'x') ON CONFLICT DO NOTHING",
        SHA_OF_X,
    )
    await conn.execute(
        "INSERT INTO tool_executions (task_id, lease_version, step, run_id, call, verdict_id, "
        "evidence_id) VALUES ('t1', 1, $1, 'r1', '{}', $2, $3)",
        step,
        verdict,
        SHA_OF_X,
    )


async def rejected(awaitable: Awaitable[object], error: type[Exception]) -> None:
    with pytest.raises(error):
        await awaitable


async def test_one_pending_chain_search_per_run(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn, "c1", task_type="chain_search")
    await rejected(seed_task(conn, "c2", task_type="chain_search"), asyncpg.UniqueViolationError)


async def test_chain_search_finished_or_in_other_run_does_not_block(
    conn: asyncpg.Connection,
) -> None:
    await seed_run(conn)
    await seed_run(conn, "r2")
    await seed_task(conn, "c1", task_type="chain_search")
    await seed_task(conn, "c2", task_type="chain_search", status="completed")
    await seed_task(conn, "c3", run="r2", task_type="chain_search")


async def test_payload_must_match_type(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await rejected(
        conn.execute(
            "INSERT INTO tasks (id, run_id, type, payload, max_attempts) "
            "VALUES ('t', 'r1', 'recon', '{\"kind\":\"validate\"}', 3)"
        ),
        asyncpg.CheckViolationError,
    )


async def test_task_needs_an_existing_run(conn: asyncpg.Connection) -> None:
    await rejected(seed_task(conn, run="ghost"), asyncpg.ForeignKeyViolationError)


async def test_leased_task_must_carry_lease_fields(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await rejected(seed_task(conn, status="leased"), asyncpg.CheckViolationError)


async def test_finished_task_cannot_hold_a_lease(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn, status="completed")
    await rejected(
        conn.execute("UPDATE tasks SET lease_owner = 'w' WHERE id = 't1'"),
        asyncpg.CheckViolationError,
    )


async def test_evidence_id_must_be_the_content_hash(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await conn.execute(
        "INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, 'x')", SHA_OF_X
    )
    await rejected(
        conn.execute("INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, 'y')", SHA_OF_X),
        asyncpg.PostgresError,
    )
    await rejected(
        conn.execute("INSERT INTO evidence (run_id, id, content) VALUES ('r1', 'nope', 'y')"),
        asyncpg.CheckViolationError,
    )


async def test_citation_cannot_cross_runs(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_run(conn, "r2")
    await seed_task(conn)
    await conn.execute(
        "INSERT INTO evidence (run_id, id, content) VALUES ('r2', $1, 'x')", SHA_OF_X
    )
    await conn.execute(
        "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
        "VALUES ('f1', 'r1', 'host', 'h', 'k', 't', 't1')"
    )
    await rejected(
        conn.execute(
            "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
            "VALUES ('r1', 'f1', $1, 'x')",
            SHA_OF_X,
        ),
        asyncpg.ForeignKeyViolationError,
    )


async def test_two_finding_ids_cannot_describe_one_thing(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    insert = (
        "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
        "VALUES ($1, 'r1', 'host', 'h', 'k', 't', 't1')"
    )
    await conn.execute(insert, "f1")
    await rejected(conn.execute(insert, "f2"), asyncpg.UniqueViolationError)


async def test_execution_cannot_cite_a_deny_verdict(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v-allow", "allow", 0)
    await seed_verdict(conn, "v-deny", "deny", 1)
    await record_execution(conn, "v-allow", 0)
    await rejected(record_execution(conn, "v-deny", 1), asyncpg.ForeignKeyViolationError)


async def test_execution_cannot_skip_the_verdict(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await rejected(record_execution(conn, "v-ghost", 0), asyncpg.ForeignKeyViolationError)


async def test_fail_closed_can_only_deny(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await rejected(
        conn.execute(
            "INSERT INTO verdicts (id, run_id, task_id, lease_version, step, agent_role, call, "
            "fingerprint, decision, reason, rule, risk_class, decided_by) VALUES ('v', 'r1', 't1', "
            "1, 0, 'recon', '{}', 'f', 'allow', 'r', 'x', 'read_only', 'fail_closed')"
        ),
        asyncpg.CheckViolationError,
    )


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE {table} SET {column} = {column}",
        "DELETE FROM {table}",
    ],
    ids=["update", "delete"],
)
@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("events", "payload"),
        ("evidence", "content"),
        ("verdicts", "reason"),
        ("tool_executions", "call"),
    ],
)
async def test_audit_records_are_append_only(
    conn: asyncpg.Connection, table: str, column: str, statement: str
) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v", "allow", 0)
    await record_execution(conn, "v", 0)
    await conn.execute("INSERT INTO events (run_id, type) VALUES ('r1', 'run_started')")
    await rejected(
        conn.execute(statement.format(table=table, column=column)),
        asyncpg.RestrictViolationError,
    )


async def test_event_dedupe_key_is_unique_per_run(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    insert = "INSERT INTO events (run_id, type, dedupe_key) VALUES ('r1', 'task_claimed', $1)"
    await conn.execute(insert, "k")
    await conn.execute(insert, None)
    await conn.execute(insert, None)
    await rejected(conn.execute(insert, "k"), asyncpg.UniqueViolationError)


async def test_run_finish_fields_agree_with_status(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await rejected(
        conn.execute("UPDATE runs SET status = 'completed' WHERE id = 'r1'"),
        asyncpg.CheckViolationError,
    )


async def test_budget_counters_cannot_go_negative(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await rejected(
        conn.execute("UPDATE runs SET reserved_usd = -1 WHERE id = 'r1'"),
        asyncpg.CheckViolationError,
    )
