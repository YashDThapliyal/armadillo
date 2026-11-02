"""PostgresUnitOfWork: the contract suite, atomicity, merging, and a commit lost mid-flight.

Races between a commit and a claim are in test_uow_postgres_races.py. ``PostgresBackend`` here is
the set of fixtures every Postgres test file shares.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import asyncpg
import pytest

from contracts.helpers import (
    EVIDENCE_TEXT,
    LEASE_S,
    MAX_ATTEMPTS,
    OTHER_EVIDENCE_TEXT,
    OTHER_QUOTE,
    QUOTE,
    READ_ALL,
    WORKER_2,
    ExpireLease,
    RunFixtures,
    chain_search,
    cite,
    claim_draft,
    make_chain,
    make_edge,
    make_event,
    make_finding,
    make_node,
    recon,
)
from contracts.uow_contract import UnitOfWorkContract
from phalanx.core.errors import (
    DatabaseUnavailableError,
    EvidenceNotFoundError,
    FindingRejectedError,
    NotFoundError,
    PermanentError,
)
from phalanx.core.types import (
    Capability,
    ChainStatus,
    ClaimedTask,
    EventCursor,
    Finding,
    Lease,
    NodeStatus,
    RunId,
    TaskStatus,
)
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.orchestrator.postgres import PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.supervisor.postgres import PostgresExecutionLog, PostgresVerdictLog
from phalanx.uow.interface import CommitResult, TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

POOL_MAX = 30
BURIALS = 5
COALESCE_ATTEMPTS = 8
STREAM_BATCH = 4
DUPLICATE_REPORTERS = 20
BLOCK_DEADLINE_S = 10.0
DMZ = Capability("network:dmz")
TABLES = (
    "runs",
    "tasks",
    "dead_letters",
    "evidence",
    "findings",
    "finding_evidence",
    "graph_nodes",
    "graph_edges",
    "attacker_capabilities",
    "chains",
    "chain_hops",
    "events",
)
GATE_KEY = 80_216
INSTALL_GATE = f"""
CREATE FUNCTION test_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared({GATE_KEY});
    RETURN NEW;
END;
$$;
CREATE TRIGGER tasks_test_gate BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION test_gate();
"""
# Fires during COMMIT itself, so a backend can be frozen, and killed, inside the commit.
INSTALL_COMMIT_GATE = f"""
CREATE FUNCTION test_commit_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared({GATE_KEY});
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER tasks_test_commit_gate AFTER UPDATE ON tasks
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION test_commit_gate();
"""
BLOCKED_BACKENDS = """
SELECT pid FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()
"""


async def no_wait(_: float) -> None:
    """Backoff is covered in test_db.py. Here it would only slow the suite."""


def make_retrier(
    *, max_attempts: int = 4, sleep: Callable[[float], Awaitable[None]] = no_wait
) -> Retrier:
    return Retrier(
        max_attempts=max_attempts,
        base_delay_s=0.01,
        max_delay_s=0.1,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=sleep,
    )


def make_uow(database: Any, *, retrier: Retrier | None = None) -> PostgresUnitOfWork:
    return PostgresUnitOfWork(
        database, retrier=retrier or make_retrier(), max_coalesce_attempts=COALESCE_ATTEMPTS
    )


class Gate:
    """Freezes every statement that reaches a gate trigger until opened. The holder is ``conn``."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def close(self) -> None:
        await self._conn.execute("SELECT pg_advisory_lock($1::bigint)", GATE_KEY)

    async def open(self) -> None:
        await self._conn.execute("SELECT pg_advisory_unlock($1::bigint)", GATE_KEY)


async def until_blocked(conn: Any, count: int) -> list[int]:
    """Poll by round trip until ``count`` backends wait on a lock. No sleeps, no timing guesses."""
    async with asyncio.timeout(BLOCK_DEADLINE_S):
        while True:
            pids = [row["pid"] for row in await conn.fetch(BLOCKED_BACKENDS)]
            if len(pids) >= count:
                return pids


async def table_dump(conn: asyncpg.Connection) -> dict[str, list[dict[str, Any]]]:
    """Every row of every table a commit can touch: nothing can change unnoticed."""
    dumps: dict[str, list[dict[str, Any]]] = {}
    for table in TABLES:
        rows = await conn.fetch(f"SELECT * FROM {table}")  # noqa: S608 - a constant list
        dumps[table] = sorted((dict(row) for row in rows), key=repr)
    return dumps


class PostgresBackend(RunFixtures):
    """Every Postgres store over one pool, plus a direct ``conn`` for looking and locking."""

    @pytest.fixture
    async def database(self, migrated_dsn: str) -> AsyncIterator[Database]:
        database = await open_database(
            migrated_dsn,
            min_size=1,
            max_size=POOL_MAX,
            connect_timeout_s=5.0,
            command_timeout_s=30.0,
            acquire_timeout_s=30.0,
            close_timeout_s=5.0,
        )
        try:
            yield database
        finally:
            await database.close()

    @pytest.fixture
    def run_store(self, database: Database) -> PostgresRunStore:
        return PostgresRunStore(database, retrier=make_retrier())

    @pytest.fixture
    def queue(self, database: Database) -> PostgresTaskQueue:
        return PostgresTaskQueue(database, retrier=make_retrier(), max_burials_per_claim=BURIALS)

    @pytest.fixture
    def graph(self, database: Database) -> PostgresGraphStore:
        return PostgresGraphStore(database, retrier=make_retrier())

    @pytest.fixture
    def evidence(self, database: Database) -> PostgresEvidenceStore:
        return PostgresEvidenceStore(database, retrier=make_retrier())

    @pytest.fixture
    def events(self, database: Database) -> PostgresEventLog:
        return PostgresEventLog(database, retrier=make_retrier(), stream_batch=STREAM_BATCH)

    @pytest.fixture
    def uow(self, database: Database) -> PostgresUnitOfWork:
        return make_uow(database)

    @pytest.fixture
    def verdict_log(self, database: Database) -> PostgresVerdictLog:
        return PostgresVerdictLog(database, retrier=make_retrier())

    @pytest.fixture
    def execution_log(self, database: Database) -> PostgresExecutionLog:
        return PostgresExecutionLog(database, retrier=make_retrier())

    @pytest.fixture
    def expire_lease(self, conn: asyncpg.Connection) -> ExpireLease:
        async def expire(lease: Lease) -> None:
            await conn.execute(
                "UPDATE tasks SET lease_expires_at = now() - interval '1 second'"
                " WHERE id = $1 AND lease_version = $2",
                lease.task_id,
                lease.lease_version,
            )

        return expire


class TestPostgresUnitOfWork(PostgresBackend, UnitOfWorkContract):
    """Every sentence of the interface, against the real thing."""


@dataclass(frozen=True)
class Pg:
    """What the tests below need."""

    uow: PostgresUnitOfWork
    queue: PostgresTaskQueue
    graph: PostgresGraphStore
    evidence: PostgresEvidenceStore
    events: PostgresEventLog
    run: RunId
    conn: asyncpg.Connection

    async def claim(self, key: str = "dmz") -> ClaimedTask:
        return await claim_draft(self.queue, recon(self.run, key))

    async def finding(
        self, claimed: ClaimedTask, *, content: str = EVIDENCE_TEXT, quote: str = QUOTE
    ) -> Finding:
        stored = await self.evidence.put(self.run, content)
        return make_finding(self.run, claimed.task.id, (cite(stored, quote),))

    async def commit(self, commit: TaskCommit) -> CommitResult:
        return await self.uow.commit(commit, max_attempts=MAX_ATTEMPTS)

    def full_commit(self, claimed: ClaimedTask, found: Finding) -> TaskCommit:
        """One of everything a commit can write, so a rollback has plenty to leave behind."""
        web, db = make_node(self.run, "web1"), make_node(self.run, "db1")
        return TaskCommit(
            lease=claimed.lease,
            findings=(found,),
            nodes=(web, db),
            edges=(make_edge(self.run, web, db),),
            granted=frozenset({DMZ}),
            chains=(make_chain(self.run, (found.id,)),),
            follow_ups=(recon(self.run, "internal"),),
            events=(make_event(self.run, note="done"),),
        )


class PostgresTests(PostgresBackend):
    @pytest.fixture
    def pg(
        self,
        uow: PostgresUnitOfWork,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        evidence: PostgresEvidenceStore,
        events: PostgresEventLog,
        run_id: RunId,
        conn: asyncpg.Connection,
    ) -> Pg:
        return Pg(uow, queue, graph, evidence, events, run_id, conn)


class TestNoPartialState(PostgresTests):
    """Failures forced after real writes went out: every table must read exactly as before."""

    async def test_a_follow_up_violating_a_constraint_after_findings_were_written(
        self, pg: Pg
    ) -> None:
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        before = await table_dump(pg.conn)
        with pytest.raises(PermanentError):
            await pg.uow.commit(commit, max_attempts=0)  # Violates tasks.max_attempts >= 1.
        assert await table_dump(pg.conn) == before

    async def test_a_failure_at_the_very_last_statement(self, pg: Pg) -> None:
        """Completion is the last write, and fails with all else already in the transaction."""
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        await pg.conn.execute(
            """
            CREATE FUNCTION test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.status = 'completed' THEN
                    RAISE EXCEPTION 'injected failure' USING ERRCODE = 'check_violation';
                END IF;
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER tasks_test_refuse BEFORE UPDATE ON tasks
                FOR EACH ROW EXECUTE FUNCTION test_refuse();
            """
        )
        before = await table_dump(pg.conn)
        with pytest.raises(PermanentError, match="injected failure"):
            await pg.commit(commit)
        assert await table_dump(pg.conn) == before

    async def test_a_failure_from_a_deferred_trigger_at_commit_itself(self, pg: Pg) -> None:
        """Nothing is left of a transaction that fails at the last moment, inside COMMIT."""
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        await pg.conn.execute(
            """
            CREATE FUNCTION test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'injected at commit' USING ERRCODE = 'check_violation';
            END;
            $$;
            CREATE CONSTRAINT TRIGGER tasks_test_refuse AFTER UPDATE ON tasks
                DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW EXECUTE FUNCTION test_refuse();
            """
        )
        before = await table_dump(pg.conn)
        with pytest.raises(PermanentError, match="injected at commit"):
            await pg.commit(commit)
        assert await table_dump(pg.conn) == before

    async def test_the_lease_survives_a_refused_commit_and_can_commit_again(self, pg: Pg) -> None:
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        with pytest.raises(PermanentError):
            await pg.uow.commit(commit, max_attempts=0)
        assert await pg.commit(commit) == CommitResult(new_findings=1, new_tasks=1)

    async def test_events_of_a_rolled_back_commit_never_appear(self, pg: Pg) -> None:
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        with pytest.raises(PermanentError):
            await pg.uow.commit(commit, max_attempts=0)
        assert await pg.events.read_after(pg.run, EventCursor(), limit=READ_ALL) == ()

    async def test_events_share_the_transaction_of_the_commit(self, pg: Pg) -> None:
        """Same ``tx`` as the rest of the commit, read off the task row's own version."""
        claimed = await pg.claim()
        await pg.commit(TaskCommit(lease=claimed.lease, events=(make_event(pg.run),)))
        row = await pg.conn.fetchrow(
            "SELECT e.tx::text AS event_tx, t.xmin::text AS task_xmin"
            " FROM events e, tasks t WHERE t.id = $1",
            claimed.task.id,
        )
        assert row is not None
        assert int(row["event_tx"]) % 2**32 == int(row["task_xmin"])


class TestMerging(PostgresTests):
    async def test_concurrent_duplicate_findings_merge_into_one_row(self, pg: Pg) -> None:
        """Many tasks report one finding, each with its own evidence. No error from the race."""
        claimed = [await pg.claim(f"task-{n}") for n in range(DUPLICATE_REPORTERS)]
        texts = [f"scan {n}: port 443 open on web1" for n in range(DUPLICATE_REPORTERS)]
        findings = [
            await pg.finding(holder, content=text)
            for holder, text in zip(claimed, texts, strict=True)
        ]
        results = await asyncio.gather(
            *(
                pg.commit(TaskCommit(lease=holder.lease, findings=(found,)))
                for holder, found in zip(claimed, findings, strict=True)
            )
        )
        assert sum(result.new_findings for result in results) == 1
        merged = await pg.graph.findings(pg.run)
        assert len(merged) == 1
        cited = {citation for found in findings for citation in found.evidence}
        assert set(merged[0].evidence) == cited
        assert await pg.conn.fetchval("SELECT count(*) FROM findings") == 1
        assert await pg.conn.fetchval("SELECT count(*) FROM finding_evidence") == len(cited)

    async def test_concurrent_identical_results_never_fail(self, pg: Pg) -> None:
        """Every table with several unique indexes at once: a conflict target here would raise."""
        claimed = [await pg.claim(f"task-{n}") for n in range(DUPLICATE_REPORTERS)]
        found = await pg.finding(claimed[0])
        web, db = make_node(pg.run, "web1"), make_node(pg.run, "db1")
        results = await asyncio.gather(
            *(
                pg.commit(
                    TaskCommit(
                        lease=holder.lease,
                        findings=(found,),
                        nodes=(web, db),
                        edges=(make_edge(pg.run, web, db),),
                        granted=frozenset({DMZ}),
                        chains=(make_chain(pg.run, (found.id,)),),
                        follow_ups=(recon(pg.run, "internal"),),
                    )
                )
                for holder in claimed
            )
        )
        assert sum(result.new_findings for result in results) == 1
        assert sum(result.new_tasks for result in results) == 1
        graph = await pg.graph.read_slice(pg.run)
        assert (len(graph.nodes), len(graph.edges), len(graph.findings)) == (2, 1, 1)
        assert len(await pg.graph.chains(pg.run)) == 1

    async def test_opposite_node_orders_do_not_deadlock_or_fail(self, pg: Pg) -> None:
        one, two = make_node(pg.run, "one"), make_node(pg.run, "two")
        await pg.graph.upsert_nodes([one, two])
        claimed = [await pg.claim(f"task-{n}") for n in range(DUPLICATE_REPORTERS)]
        orders = ((one, two), (two, one))
        await asyncio.gather(
            *(
                pg.commit(TaskCommit(lease=holder.lease, nodes=orders[n % 2]))
                for n, holder in enumerate(claimed)
            )
        )
        stats = await pg.queue.stats(pg.run)
        assert stats.completed == DUPLICATE_REPORTERS

    async def test_merging_a_finding_writes_no_new_finding_row(self, pg: Pg) -> None:
        """Findings are append-only by trigger, so a merge must not even try an update."""
        first, second = await pg.claim("a"), await pg.claim("b")
        one = await pg.finding(first)
        reworded = make_finding(pg.run, second.task.id, one.evidence, title="reworded")
        await pg.commit(TaskCommit(lease=first.lease, findings=(one,)))
        before = await pg.conn.fetchrow("SELECT *, xmin::text FROM findings")
        await pg.commit(TaskCommit(lease=second.lease, findings=(reworded,)))
        assert await pg.conn.fetchrow("SELECT *, xmin::text FROM findings") == before

    async def test_a_merged_finding_still_checks_its_reporter(self, pg: Pg) -> None:
        first, second = await pg.claim("a"), await pg.claim("b")
        one = await pg.finding(first)
        await pg.commit(TaskCommit(lease=first.lease, findings=(one,)))
        forged = make_finding(pg.run, recon(pg.run, "never-enqueued").id, one.evidence)
        before = await table_dump(pg.conn)
        with pytest.raises(NotFoundError):
            await pg.commit(TaskCommit(lease=second.lease, findings=(forged,)))
        assert await table_dump(pg.conn) == before

    async def test_a_concurrent_decision_is_final_whichever_commits_first(self, pg: Pg) -> None:
        proposer = await pg.claim("proposer")
        found = await pg.finding(proposer)
        await pg.commit(
            TaskCommit(
                lease=proposer.lease,
                findings=(found,),
                chains=(make_chain(pg.run, (found.id,)),),
            )
        )
        claimed = [await pg.claim(f"task-{n}") for n in range(DUPLICATE_REPORTERS)]
        decisions = (ChainStatus.VALIDATED, ChainStatus.REJECTED, ChainStatus.PROPOSED)
        await asyncio.gather(
            *(
                pg.commit(
                    TaskCommit(
                        lease=holder.lease,
                        chains=(make_chain(pg.run, (found.id,), status=decisions[n % 3]),),
                    )
                )
                for n, holder in enumerate(claimed)
            )
        )
        chain = (await pg.graph.chains(pg.run))[0]
        assert chain.status is not ChainStatus.PROPOSED
        assert await pg.conn.fetchval("SELECT count(*) FROM chain_hops") == 1

    @pytest.mark.parametrize("first", list(NodeStatus))
    @pytest.mark.parametrize("second", list(NodeStatus))
    async def test_node_merge_in_a_commit_takes_the_higher_rank(
        self, pg: Pg, first: NodeStatus, second: NodeStatus
    ) -> None:
        one, two = await pg.claim("a"), await pg.claim("b")
        await pg.commit(TaskCommit(lease=one.lease, nodes=(make_node(pg.run, status=first),)))
        await pg.commit(TaskCommit(lease=two.lease, nodes=(make_node(pg.run, status=second),)))
        stored = (await pg.graph.read_slice(pg.run)).nodes[0].status
        assert stored is max(first, second, key=lambda status: status.rank)


class TestCitationsAreCheckedInSql(PostgresTests):
    async def test_a_quote_is_matched_against_the_stored_content(self, pg: Pg) -> None:
        """Case and spacing matter: this is exact text, not a similar claim."""
        claimed = await pg.claim()
        stored = await pg.evidence.put(pg.run, EVIDENCE_TEXT)
        found = make_finding(pg.run, claimed.task.id, (cite(stored, QUOTE.upper()),))
        with pytest.raises(FindingRejectedError):
            await pg.commit(TaskCommit(lease=claimed.lease, findings=(found,)))

    @pytest.mark.parametrize("wildcard", ["port%open", "port 44_ open"])
    async def test_quote_characters_have_no_pattern_meaning(self, pg: Pg, wildcard: str) -> None:
        claimed = await pg.claim()
        stored = await pg.evidence.put(pg.run, EVIDENCE_TEXT)
        found = make_finding(pg.run, claimed.task.id, (cite(stored, wildcard),))
        with pytest.raises(FindingRejectedError):
            await pg.commit(TaskCommit(lease=claimed.lease, findings=(found,)))

    async def test_a_unicode_quote_is_found(self, pg: Pg) -> None:
        claimed = await pg.claim()
        found = await pg.finding(claimed, content="café \U0001f512 open", quote="\U0001f512")
        assert (await pg.commit(TaskCommit(lease=claimed.lease, findings=(found,)))).new_findings

    async def test_a_nul_in_a_quote_is_a_rejected_finding(self, pg: Pg) -> None:
        """Postgres cannot take the parameter, and no stored evidence can contain it."""
        claimed = await pg.claim()
        stored = await pg.evidence.put(pg.run, EVIDENCE_TEXT)
        found = make_finding(pg.run, claimed.task.id, (cite(stored, "port\x00443"),))
        with pytest.raises(FindingRejectedError):
            await pg.commit(TaskCommit(lease=claimed.lease, findings=(found,)))

    async def test_a_nul_in_an_evidence_id_is_missing_evidence(self, pg: Pg) -> None:
        claimed = await pg.claim()
        found = make_finding(pg.run, claimed.task.id, (cite("no\x00such"),))  # type: ignore[arg-type]
        with pytest.raises(EvidenceNotFoundError):
            await pg.commit(TaskCommit(lease=claimed.lease, findings=(found,)))


class FaultyDatabase:
    """Loses the connection just after a commit landed, as a real outage can."""

    def __init__(self, real: Database) -> None:
        self._real = real
        self.lose_ack = 0

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        async with self._real.transaction() as conn:
            yield conn
        if self.lose_ack > 0:
            self.lose_ack -= 1
            raise DatabaseUnavailableError("connection dropped before the acknowledgement")


class TestLostConnection(PostgresTests):
    async def test_a_commit_that_landed_is_reported_already_committed_and_applies_once(
        self, pg: Pg, database: Database
    ) -> None:
        """The acknowledgement of COMMIT vanishes. The retry finds this lease's own completion."""
        faulty = FaultyDatabase(database)
        faulty.lose_ack = 1
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        result = await make_uow(faulty).commit(commit, max_attempts=MAX_ATTEMPTS)
        assert result == CommitResult(already_committed=True)
        assert faulty.lose_ack == 0
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED
        assert len(await pg.graph.findings(pg.run)) == 1
        assert len(await pg.events.read_after(pg.run, EventCursor(), limit=READ_ALL)) == 1

    async def test_a_landed_commit_then_a_reclaim_cannot_happen(
        self, pg: Pg, database: Database
    ) -> None:
        """A completed task is not claimable, so nothing can come between COMMIT and the retry."""
        faulty = FaultyDatabase(database)
        faulty.lose_ack = 1
        claimed = await pg.claim()
        await make_uow(faulty).commit(TaskCommit(lease=claimed.lease), max_attempts=MAX_ATTEMPTS)
        assert await pg.queue.claim(pg.run, WORKER_2, lease_duration_s=LEASE_S) is None

    async def test_a_backend_killed_inside_commit_rolls_back_and_the_retry_applies(
        self, pg: Pg, database: Database
    ) -> None:
        """A real kill during COMMIT, in a deferred trigger. The other side of the ambiguity."""
        await pg.conn.execute(INSTALL_COMMIT_GATE)
        gate = Gate(pg.conn)
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        await gate.close()
        retrier = make_retrier(sleep=lambda _: gate.open())
        uow = make_uow(database, retrier=retrier)
        committing = asyncio.create_task(uow.commit(commit, max_attempts=MAX_ATTEMPTS))
        pids = await until_blocked(pg.conn, 1)
        before_kill = await pg.queue.get(claimed.task.id)
        assert before_kill.status is TaskStatus.LEASED
        assert await pg.conn.fetchval("SELECT pg_terminate_backend($1)", pids[0])
        assert await committing == CommitResult(new_findings=1, new_tasks=1)
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED
        assert len(await pg.graph.findings(pg.run)) == 1
        assert len(await pg.events.read_after(pg.run, EventCursor(), limit=READ_ALL)) == 1

    async def test_with_retries_off_the_kill_surfaces_typed_and_nothing_is_applied(
        self, pg: Pg, database: Database
    ) -> None:
        await pg.conn.execute(INSTALL_COMMIT_GATE)
        gate = Gate(pg.conn)
        claimed = await pg.claim()
        commit = pg.full_commit(claimed, await pg.finding(claimed))
        before = await table_dump(pg.conn)
        await gate.close()
        uow = make_uow(database, retrier=make_retrier(max_attempts=1))
        committing = asyncio.create_task(uow.commit(commit, max_attempts=MAX_ATTEMPTS))
        pids = await until_blocked(pg.conn, 1)
        assert await pg.conn.fetchval("SELECT pg_terminate_backend($1)", pids[0])
        with pytest.raises(DatabaseUnavailableError):
            await committing
        await gate.open()
        assert await table_dump(pg.conn) == before


class TestReadBack(PostgresTests):
    async def test_a_merged_finding_reads_with_every_citation_in_a_stable_order(
        self, pg: Pg
    ) -> None:
        first, second = await pg.claim("a"), await pg.claim("b")
        one = await pg.finding(first)
        other = await pg.finding(second, content=OTHER_EVIDENCE_TEXT, quote=OTHER_QUOTE)
        await pg.commit(TaskCommit(lease=first.lease, findings=(one,)))
        await pg.commit(TaskCommit(lease=second.lease, findings=(other,)))
        merged = (await pg.graph.findings(pg.run))[0]
        assert merged.evidence == tuple(
            sorted((*one.evidence, *other.evidence), key=lambda c: (c.evidence_id, c.quote))
        )

    async def test_chain_search_payload_survives_the_round_trip(self, pg: Pg) -> None:
        claimed = await pg.claim()
        draft = chain_search(pg.run)
        await pg.commit(TaskCommit(lease=claimed.lease, follow_ups=(draft,)))
        assert (await pg.queue.get(draft.id)).payload == draft.payload
