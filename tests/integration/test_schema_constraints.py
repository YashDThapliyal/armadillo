"""Rules the database enforces itself. Each test is a write that must not get through."""

import hashlib
import json
import random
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


async def seed_verdict(
    conn: asyncpg.Connection,
    verdict: str,
    decision: str,
    step: int,
    *,
    run: str = "r1",
    task: str = "t1",
    lease_version: int = 1,
) -> None:
    await conn.execute(
        "INSERT INTO verdicts (id, run_id, task_id, lease_version, step, agent_role, call, "
        "fingerprint, decision, reason, rule, risk_class, decided_by) "
        "VALUES ($1, $2, $3, $4, $5, 'recon', '{}', 'f', $6, 'because', 'scope.zones', "
        "'read_only', 'policy')",
        verdict,
        run,
        task,
        lease_version,
        step,
        decision,
    )


async def seed_finding(conn: asyncpg.Connection, finding: str, *, run: str = "r1") -> None:
    """Insert a finding the only legal way: in one transaction with its citation."""
    async with conn.transaction():
        await conn.execute(
            "INSERT INTO evidence (run_id, id, content) VALUES ($1, $2, 'x') "
            "ON CONFLICT DO NOTHING",
            run,
            SHA_OF_X,
        )
        await conn.execute(
            "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
            "VALUES ($1, $2, 'host', 'h', $1, 't', 't1')",
            finding,
            run,
        )
        await conn.execute(
            "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
            "VALUES ($1, $2, $3, 'x')",
            run,
            finding,
            SHA_OF_X,
        )


async def record_execution(
    conn: asyncpg.Connection, verdict: str, step: int, *, fingerprint: str = "f"
) -> None:
    await conn.execute(
        "INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, 'x') ON CONFLICT DO NOTHING",
        SHA_OF_X,
    )
    await conn.execute(
        "INSERT INTO tool_executions (task_id, lease_version, step, run_id, fingerprint, "
        "verdict_id, evidence_id) VALUES ('t1', 1, $1, 'r1', $2, $3, $4)",
        step,
        fingerprint,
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


@pytest.mark.parametrize("payload", ['{"kind":"validate"}', "{}", '{"kind":null}'])
async def test_payload_must_match_type(conn: asyncpg.Connection, payload: str) -> None:
    await seed_run(conn)
    await rejected(
        conn.execute(
            "INSERT INTO tasks (id, run_id, type, payload, max_attempts) "
            "VALUES ('t', 'r1', 'recon', $1, 3)",
            payload,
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
    await seed_finding(conn, "f1")
    other = hashlib.sha256(b"y").hexdigest()
    await conn.execute("INSERT INTO evidence (run_id, id, content) VALUES ('r2', $1, 'y')", other)
    await rejected(
        conn.execute(
            "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
            "VALUES ('r1', 'f1', $1, 'y')",
            other,
        ),
        asyncpg.ForeignKeyViolationError,
    )


async def test_finding_without_citation_cannot_commit(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await rejected(
        conn.execute(
            "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
            "VALUES ('f1', 'r1', 'host', 'h', 'k', 't', 't1')"
        ),
        asyncpg.CheckViolationError,
    )
    assert await conn.fetchval("SELECT count(*) FROM findings") == 0


async def test_citation_may_be_written_after_its_finding_in_one_transaction(
    conn: asyncpg.Connection,
) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_finding(conn, "f1")
    assert await conn.fetchval("SELECT count(*) FROM findings") == 1


async def test_two_finding_ids_cannot_describe_one_thing(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_finding(conn, "f1")
    await rejected(
        conn.execute(
            "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
            "VALUES ('f2', 'r1', 'host', 'h', 'f1', 't', 't1')"
        ),
        asyncpg.UniqueViolationError,
    )


async def test_execution_cannot_cite_a_deny_verdict(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v-allow", "allow", 0)
    await seed_verdict(conn, "v-deny", "deny", 1)
    await record_execution(conn, "v-allow", 0)
    await rejected(record_execution(conn, "v-deny", 1), asyncpg.ForeignKeyViolationError)


async def test_execution_cannot_claim_approval_for_a_different_action(
    conn: asyncpg.Connection,
) -> None:
    """Approved scan(web-01), ran scan(vendor-01): the fingerprints differ, so it cannot record."""
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v", "allow", 0)
    await rejected(
        record_execution(conn, "v", 0, fingerprint="other-action"),
        asyncpg.ForeignKeyViolationError,
    )


async def test_long_quote_is_rejected_by_a_check_not_an_index_failure(
    conn: asyncpg.Connection,
) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_finding(conn, "f1")
    await rejected(
        conn.execute(
            "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
            "VALUES ('r1', 'f1', $1, $2)",
            SHA_OF_X,
            "q" * 501,
        ),
        asyncpg.CheckViolationError,
    )


async def test_longest_allowed_keys_fit_their_indexes(conn: asyncpg.Connection) -> None:
    """Random four-byte characters defeat compression: the bound must still fit a B-tree entry."""
    await seed_run(conn)
    await seed_task(conn)
    rng = random.Random(1)  # noqa: S311 - reproducible test data

    def wide(size: int) -> str:
        return "".join(chr(rng.randrange(0x10000, 0x10FFFF)) for _ in range(size))

    content = wide(600)
    digest = hashlib.sha256(content.encode()).hexdigest()
    async with conn.transaction():
        await conn.execute(
            "INSERT INTO evidence (run_id, id, content) VALUES ('r1', $1, $2)", digest, content
        )
        await conn.execute(
            "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
            "VALUES ('f', 'r1', 'host', $1, $2, 't', 't1')",
            wide(200),
            wide(200),
        )
        await conn.execute(
            "INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote) "
            "VALUES ('r1', 'f', $1, $2)",
            digest,
            wide(500),
        )
    await conn.execute(
        "INSERT INTO graph_nodes (id, run_id, kind, label) VALUES ('n', 'r1', 'host', $1)",
        wide(200),
    )
    await conn.execute(
        "INSERT INTO events (run_id, type, dedupe_key) VALUES ('r1', 'task_claimed', $1)",
        wide(200),
    )


async def test_execution_cannot_borrow_another_steps_approval(conn: asyncpg.Connection) -> None:
    """Approval for one action must not cover a different one, even within the same task."""
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v-step-0", "allow", 0)
    await rejected(record_execution(conn, "v-step-0", 1), asyncpg.ForeignKeyViolationError)


async def test_execution_cannot_borrow_another_tasks_approval(conn: asyncpg.Connection) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_task(conn, "t2")
    await seed_verdict(conn, "v-t2", "allow", 0, task="t2")
    await rejected(record_execution(conn, "v-t2", 0), asyncpg.ForeignKeyViolationError)


async def test_execution_cannot_borrow_an_earlier_attempts_approval(
    conn: asyncpg.Connection,
) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v-old", "allow", 0, lease_version=2)
    await rejected(record_execution(conn, "v-old", 0), asyncpg.ForeignKeyViolationError)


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
        ("tool_executions", "granted"),
        ("findings", "title"),
        ("finding_evidence", "quote"),
    ],
)
async def test_audit_records_are_append_only(
    conn: asyncpg.Connection, table: str, column: str, statement: str
) -> None:
    await seed_run(conn)
    await seed_task(conn)
    await seed_verdict(conn, "v", "allow", 0)
    await record_execution(conn, "v", 0)
    await seed_finding(conn, "f1")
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
