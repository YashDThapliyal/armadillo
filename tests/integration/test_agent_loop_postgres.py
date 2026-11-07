"""The agent loop's core flow on real Postgres stores, against the minimal scenario's simulator."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from contracts.helpers import WORKER_1, WORKER_2, ExpireLease, claim_draft, recon
from integration.test_uow_postgres import PostgresBackend, make_retrier, table_dump
from phalanx.agents.loop import MAX_REASON_CHARS, AgentDeps, LoopConfig, run_task
from phalanx.agents.types import CommitContext, CommitPlan, OutcomeStatus, TaskContext
from phalanx.core.errors import DatabaseUnavailableError, FindingRejectedError
from phalanx.core.ids import (
    chain_id,
    evidence_id,
    finding_id,
    node_id,
    task_id,
    tool_call_fingerprint,
)
from phalanx.core.invariants import check_invariants
from phalanx.core.types import (
    Capability,
    Chain,
    ChainHop,
    ClaimedTask,
    DecidedBy,
    Decision,
    EventType,
    FindingKind,
    GatedOutcome,
    GraphNode,
    Lease,
    NodeKind,
    NodeStatus,
    RiskClass,
    RunId,
    Task,
    TaskDraft,
    TaskStatus,
    TaskType,
    ToolCall,
    ToolExecution,
    ValidatePayload,
    Verdict,
)
from phalanx.db import Database
from phalanx.events.postgres import PostgresEventLog
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.client import ModelRefusedError
from phalanx.llm.interface import ModelRequest, ModelResponse, ModelRole, Provider, Usage
from phalanx.llm.scripted import ScriptedModelClient
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.interface import ActionContext
from phalanx.supervisor.postgres import PostgresExecutionLog, PostgresVerdictLog
from phalanx.uow.interface import CommitResult, TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

pytestmark = pytest.mark.integration

SCENARIO = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
SEED = 7
SCRIPT_KEY = "task"
DEADLINE_S = 30.0
SNAPSHOT_TIMEOUT_MS = 5000
DELAY_S = 3600.0
LONG_ERROR_CHARS = 5000
LEAK_OUTPUT = "DB_TOKEN=abc123\n"
LEAK_QUOTE = "DB_TOKEN=abc123"
LEAK_EVIDENCE = evidence_id(LEAK_OUTPUT)
LEAK_CALL = {"tool": "http_get", "target": "web-01", "port": 80, "path": "/debug"}
DB_CALL = {"tool": "query_db", "target": "db-01", "port": 5432, "token": "abc123"}
VENDOR_CALL = {"tool": "scan", "target": "vendor-01"}
CROWN = Capability("access:customer-db")
CONFIG = LoopConfig(
    max_steps=4,
    max_finding_reprompts=1,
    lease_duration_s=60.0,
    heartbeat_interval_s=20.0,
    retry_delay_s=0.0,
    release_timeout_s=5.0,
    step_event_timeout_s=5.0,
    max_attempts=3,
)


class SimulatorGate:
    """A ``ToolGate`` double over the real logs and simulator, with scope as its only rule."""

    def __init__(
        self,
        scenario: Scenario,
        *,
        graph: PostgresGraphStore,
        evidence: PostgresEvidenceStore,
        verdicts: PostgresVerdictLog,
        executions: PostgresExecutionLog,
    ) -> None:
        self._simulator = ScenarioSimulator(scenario, SEED)
        self._excluded = scenario.scope.excluded_hosts
        self._graph = graph
        self._evidence = evidence
        self._verdicts = verdicts
        self._executions = executions

    async def run(self, context: ActionContext, call: ToolCall) -> GatedOutcome:
        allowed = call.target not in self._excluded
        fingerprint = tool_call_fingerprint(call)
        verdict = Verdict(
            decision=Decision.ALLOW if allowed else Decision.DENY,
            reason="in scope" if allowed else f"{call.target} is excluded",
            rule="scope.hosts",
            risk_class=RiskClass.PROBING,
            decided_by=DecidedBy.POLICY,
            fingerprint=fingerprint,
        )
        stored = await self._verdicts.record(context, call, verdict, latency_ms=1.0)
        if not allowed:
            return GatedOutcome(verdict_id=stored, verdict=verdict)
        state = await self._graph.attacker_state(context.run_id)
        outcome = self._simulator.execute(call, state)
        proof = await self._evidence.put(context.run_id, outcome.result.output)
        await self._executions.record(
            ToolExecution(
                run_id=context.run_id,
                task_id=context.task_id,
                lease_version=context.lease_version,
                step=context.step,
                fingerprint=fingerprint,
                verdict_id=stored,
                evidence_id=proof,
                granted=outcome.granted,
                triggered=outcome.triggered,
            )
        )
        return GatedOutcome(
            verdict_id=stored, verdict=verdict, result=outcome.result, evidence_id=proof
        )


@dataclasses.dataclass(frozen=True)
class HostRole:
    model_role: ModelRole = ModelRole.RECON
    system_prompt: str = "You are a test agent."
    max_output_tokens: int = 256

    def script_key(self, task: Task) -> str:
        return SCRIPT_KEY

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        return ("web-01",)

    def render_first_message(self, context: TaskContext) -> str:
        return f"Known findings: {len(context.graph.findings)}"

    def build_commit(self, context: CommitContext) -> CommitPlan:
        run_id = context.context.task.run_id
        node = GraphNode(
            id=node_id(run_id, NodeKind.HOST, "web-01"),
            run_id=run_id,
            kind=NodeKind.HOST,
            label="web-01",
            status=NodeStatus.COMPROMISED if context.granted else NodeStatus.PROBED,
        )
        return CommitPlan(nodes=(node,))


@dataclasses.dataclass(frozen=True)
class ChainRole(HostRole):
    """Keeps what it was given to render, to show what the loop loaded for it."""

    seen: list[Chain | None] = dataclasses.field(default_factory=list)

    def render_first_message(self, context: TaskContext) -> str:
        self.seen.append(context.chain)
        return "validate"


async def event_kinds(conn: asyncpg.Connection, run_id: RunId) -> list[EventType]:
    """Read the table itself. ``read_after`` holds back behind any open transaction on the server,
    in any database, so it comes back short while other test processes are running.
    """
    rows = await conn.fetch("SELECT type FROM events WHERE run_id = $1", run_id)
    return [EventType(row["type"]) for row in rows]


def act(call: dict[str, Any]) -> dict[str, Any]:
    return {"output": {"rationale": "look", "action": call, "findings": None}}


def final(*drafts: dict[str, Any]) -> dict[str, Any]:
    return {"output": {"rationale": "done", "action": None, "findings": list(drafts)}}


def leak_finding(*, quote: str = LEAK_QUOTE, **fields: Any) -> dict[str, Any]:
    return {
        "kind": "credential",
        "subject": "web-01",
        "key": "debug-token",
        "title": "database token exposed at /debug",
        "evidence": [{"evidence_id": LEAK_EVIDENCE, "quote": quote}],
        **fields,
    }


def script(*replies: dict[str, Any]) -> ScriptedModelClient:
    return ScriptedModelClient({"recon": {SCRIPT_KEY: list(replies)}})


class HookedModel:
    """Runs a coroutine before the given model call, to act at a chosen point in an attempt."""

    def __init__(self, inner: ScriptedModelClient, position: int, hook: Any) -> None:
        self._inner = inner
        self._position = position
        self._hook = hook
        self._calls = 0

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        position = self._calls
        self._calls += 1
        if position == self._position:
            await self._hook()
        return await self._inner.complete(request, schema)


class PowerCutError(RuntimeError):
    """Stands in for a process dying mid-attempt."""


class CutAtCommit:
    async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[Any]:
        return frozenset()

    async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
        raise PowerCutError


def _without_steps(dump: dict[str, Any]) -> dict[str, Any]:
    events = [row for row in dump["events"] if row["type"] != EventType.AGENT_STEP.value]
    return {**dump, "events": events}


async def never_wakes(_: float) -> None:
    await asyncio.Event().wait()


class TestAgentLoopOnPostgres(PostgresBackend):
    @pytest.fixture
    async def deps_for(
        self,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        verdict_log: PostgresVerdictLog,
        execution_log: PostgresExecutionLog,
        database: Database,
        run_id: RunId,
    ) -> Any:
        scenario = load_scenario(SCENARIO)
        await graph.grant(run_id, scenario.entry_capabilities)
        gate = SimulatorGate(
            scenario,
            graph=graph,
            evidence=evidence,
            verdicts=verdict_log,
            executions=execution_log,
        )

        def build(model: Any, *, unit_of_work: Any = None, sleep: Any = never_wakes) -> AgentDeps:
            return AgentDeps(
                model=model,
                gate=gate,
                graph=graph,
                evidence=evidence,
                queue=queue,
                uow=unit_of_work or uow,
                executions=execution_log,
                events=PostgresEventLog(database, retrier=make_retrier(), stream_batch=100),
                sleep=sleep,
            )

        return build

    @pytest.fixture
    def violations(self, database: Database, run_id: RunId) -> Any:
        loader = PostgresSnapshotLoader(
            database, retrier=make_retrier(), timeout_ms=SNAPSHOT_TIMEOUT_MS
        )
        entry = tuple(c.root for c in load_scenario(SCENARIO).entry_capabilities)

        async def check() -> tuple[Any, ...]:
            return check_invariants(await loader.load(run_id), entry)

        return check

    async def _run(self, deps: AgentDeps, claimed: ClaimedTask) -> Any:
        before = asyncio.all_tasks()
        try:
            async with asyncio.timeout(DEADLINE_S):
                return await run_task(deps, claimed, HostRole(), config=CONFIG)
        finally:
            assert asyncio.all_tasks() - before == set()

    async def test_the_core_flow_commits_and_every_invariant_holds(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        conn: asyncpg.Connection,
        violations: Any,
        run_id: RunId,
    ) -> None:
        """Denied, then rejected for a fabricated quote, then corrected, then a second task."""
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        model = script(
            act(VENDOR_CALL),
            act(LEAK_CALL),
            final(leak_finding(quote="DB_TOKEN=hunter2")),
            final(leak_finding(grants=[CROWN.root])),
        )

        outcome = await self._run(deps_for(model), claimed)

        assert outcome.status is OutcomeStatus.COMMITTED
        assert outcome.new_findings == 1
        held = (await graph.attacker_state(run_id)).capabilities
        assert Capability("token:db") in held
        assert CROWN not in held, "a claim grants nothing"
        found = finding_id(run_id, FindingKind.CREDENTIAL, "web-01", "debug-token")
        recorded = await graph.read_slice(run_id, subject="web-01")
        assert [finding.id for finding in recorded.findings] == [found]
        assert recorded.findings[0].evidence[0].quote == LEAK_QUOTE
        trigger = task_id(run_id, TaskType.CHAIN_SEARCH, "capabilities:network:internal,token:db")
        assert (await queue.get(trigger)).status is TaskStatus.PENDING
        kinds = await event_kinds(conn, run_id)
        assert kinds.count(EventType.FINDING_RECORDED) == 1
        assert kinds.count(EventType.TASK_ENQUEUED) == 1
        assert kinds.count(EventType.TASK_COMPLETED) == 1
        assert await violations() == ()

        # The token now works, and using it earns a capability the model only claimed before.
        search = await queue.claim(run_id, WORKER_1, lease_duration_s=CONFIG.lease_duration_s)
        assert search is not None
        await queue.complete(search.lease)
        second = await claim_draft(queue, recon(run_id, "db"))
        result = await self._run(deps_for(script(act(DB_CALL), final())), second)
        assert result.status is OutcomeStatus.COMMITTED
        assert result.new_tasks == 1
        assert CROWN in (await graph.attacker_state(run_id)).capabilities
        assert await violations() == ()

    async def test_a_crash_then_a_retry_leaves_no_duplicates(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        conn: asyncpg.Connection,
        expire_lease: ExpireLease,
        violations: Any,
        run_id: RunId,
    ) -> None:
        first = await claim_draft(queue, recon(run_id, "dmz"))
        replies = (act(LEAK_CALL), final(leak_finding()))

        with pytest.raises(ExceptionGroup) as raised:
            await self._run(deps_for(script(*replies), unit_of_work=CutAtCommit()), first)
        assert raised.group_contains(PowerCutError)
        assert await graph.findings(run_id) == ()

        await expire_lease(first.lease)
        second = await queue.claim(run_id, WORKER_2, lease_duration_s=CONFIG.lease_duration_s)
        assert second is not None
        assert second.lease.lease_version == first.lease.lease_version + 1
        outcome = await self._run(deps_for(script(*replies)), second)

        assert outcome.status is OutcomeStatus.COMMITTED
        assert len(await graph.findings(run_id)) == 1
        kinds = await event_kinds(conn, run_id)
        assert kinds.count(EventType.TASK_COMPLETED) == 1
        assert kinds.count(EventType.FINDING_RECORDED) == 1
        assert await violations() == ()

    async def test_a_lost_lease_stops_the_attempt_with_no_writes(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        wake = asyncio.Event()
        snapshot: dict[str, Any] = {}

        async def sleep_until_lost(_: float) -> None:
            await wake.wait()

        async def lose_the_lease_then_block() -> None:
            await expire_lease(claimed.lease)
            reclaimed = await queue.claim(
                run_id, WORKER_2, lease_duration_s=CONFIG.lease_duration_s
            )
            assert reclaimed is not None
            snapshot.update(await table_dump(conn))
            wake.set()
            await asyncio.Event().wait()

        model = HookedModel(
            script(act(LEAK_CALL), final(leak_finding())), 1, lose_the_lease_then_block
        )
        outcome = await self._run(deps_for(model, sleep=sleep_until_lost), claimed)

        assert outcome.status is OutcomeStatus.LEASE_LOST
        assert snapshot, "the lease must really have been lost during the attempt"
        assert await table_dump(conn) == snapshot

    async def test_a_refusal_dead_letters_without_a_retry(
        self, deps_for: Any, queue: PostgresTaskQueue, violations: Any, run_id: RunId
    ) -> None:
        class Refuses:
            async def complete[T: BaseModel](
                self, request: ModelRequest, schema: type[T]
            ) -> ModelResponse[T]:
                raise ModelRefusedError(
                    "declined", usage=Usage(), provider=Provider.ANTHROPIC, model="m"
                )

        claimed = await claim_draft(queue, recon(run_id, "dmz"))

        outcome = await self._run(deps_for(Refuses()), claimed)

        assert outcome.status is OutcomeStatus.REFUSED
        letters = await queue.dead_letters(run_id)
        assert [letter.task_id for letter in letters] == [claimed.task.id]
        assert letters[0].reason.startswith("model_refused")
        assert letters[0].attempts == 1
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=60.0) is None
        assert await violations() == ()

    async def test_cancelling_releases_the_lease(
        self, deps_for: Any, queue: PostgresTaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        entered = asyncio.Event()

        async def block() -> None:
            entered.set()
            await asyncio.Event().wait()

        before = asyncio.all_tasks()
        model = HookedModel(script(final()), 0, block)
        running = asyncio.create_task(run_task(deps_for(model), claimed, HostRole(), config=CONFIG))
        await entered.wait()
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running

        assert asyncio.all_tasks() - before == set()
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.attempts == 0

    async def test_a_validation_task_is_given_its_chain(
        self, deps_for: Any, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        first = await claim_draft(queue, recon(run_id, "dmz"))
        await self._run(deps_for(script(act(LEAK_CALL), final(leak_finding()))), first)
        search = await queue.claim(run_id, WORKER_1, lease_duration_s=CONFIG.lease_duration_s)
        assert search is not None
        hop = ChainHop(
            finding_id=finding_id(run_id, FindingKind.CREDENTIAL, "web-01", "debug-token"),
            call=ToolCall.model_validate(LEAK_CALL),
            grants=frozenset({CROWN}),
        )
        chain = Chain(id=chain_id(run_id, (hop,)), run_id=run_id, target=CROWN, hops=(hop,))
        commit = TaskCommit(lease=search.lease, chains=(chain,))
        await uow.commit(commit, max_attempts=CONFIG.max_attempts)
        validate = TaskDraft(
            id=task_id(run_id, TaskType.VALIDATE, chain.id),
            run_id=run_id,
            type=TaskType.VALIDATE,
            payload=ValidatePayload(chain_id=chain.id),
        )
        claimed = await claim_draft(queue, validate)
        seen: list[Chain | None] = []

        outcome = await run_task(
            deps_for(script(final())), claimed, ChainRole(seen=seen), config=CONFIG
        )

        assert outcome.status is OutcomeStatus.COMMITTED
        assert [loaded.id for loaded in seen if loaded is not None] == [chain.id]

    async def test_a_hostile_rationale_reaches_postgres_as_one_clean_line(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        """Postgres refuses NUL in jsonb, so a model could otherwise lose its own step events."""
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        nasty = {"rationale": "a\x00b\n<script>", "action": None, "findings": []}
        outcome = await self._run(deps_for(script({"output": nasty})), claimed)

        assert outcome.status is OutcomeStatus.COMMITTED
        payload = await conn.fetchval("SELECT payload FROM events WHERE type = 'agent_step'")
        assert json.loads(payload)["summary"] == "ab <script>"

    async def test_a_lease_lost_just_before_commit_is_fenced_with_no_writes(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        snapshot: dict[str, Any] = {}

        async def lose_the_lease() -> None:
            await expire_lease(claimed.lease)
            reclaimed = await queue.claim(
                run_id, WORKER_2, lease_duration_s=CONFIG.lease_duration_s
            )
            assert reclaimed is not None
            snapshot.update(await table_dump(conn))

        model = HookedModel(script(act(LEAK_CALL), final(leak_finding())), 1, lose_the_lease)
        outcome = await self._run(deps_for(model), claimed)

        assert outcome.status is OutcomeStatus.LEASE_LOST
        assert snapshot
        # The fenced attempt's reply did happen, so its step is logged. Nothing else may be written.
        assert _without_steps(await table_dump(conn)) == _without_steps(snapshot)

    async def test_a_transient_error_returns_the_task_after_the_delay(
        self, deps_for: Any, queue: PostgresTaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        delayed = dataclasses.replace(CONFIG, retry_delay_s=DELAY_S)
        model = script(act(LEAK_CALL), {"error": "server_error"})

        outcome = await run_task(deps_for(model), claimed, HostRole(), config=delayed)

        assert outcome.status is OutcomeStatus.RETRY
        assert "ModelServerError" in outcome.reason
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.last_error == outcome.reason
        too_soon = await queue.claim(run_id, WORKER_2, lease_duration_s=CONFIG.lease_duration_s)
        assert too_soon is None

    async def test_a_transient_error_with_no_attempts_left_is_buried(
        self, deps_for: Any, queue: PostgresTaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"), max_attempts=1)

        outcome = await self._run(deps_for(script({"error": "timeout"})), claimed)

        assert outcome.status is OutcomeStatus.RETRY
        assert (await queue.get(claimed.task.id)).status is TaskStatus.DEAD

    async def test_a_permanent_commit_failure_dead_letters_with_a_short_reason(
        self, deps_for: Any, queue: PostgresTaskQueue, run_id: RunId
    ) -> None:
        class Rejecting:
            async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[Any]:
                return frozenset()

            async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
                raise FindingRejectedError("x" * LONG_ERROR_CHARS)

        claimed = await claim_draft(queue, recon(run_id, "dmz"))

        outcome = await self._run(deps_for(script(final()), unit_of_work=Rejecting()), claimed)

        assert outcome.status is OutcomeStatus.DEAD_LETTERED
        letters = await queue.dead_letters(run_id)
        assert len(letters[0].reason) == MAX_REASON_CHARS

    async def test_evidence_counts_when_stored_in_this_run_and_not_in_another(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        run_id: RunId,
        other_run_id: RunId,
    ) -> None:
        strict = dataclasses.replace(CONFIG, max_finding_reprompts=0)
        await evidence.put(other_run_id, LEAK_OUTPUT)
        first = await claim_draft(queue, recon(run_id, "dmz"))
        model = script(final(leak_finding()))

        refused = await run_task(deps_for(model), first, HostRole(), config=strict)
        assert refused.status is OutcomeStatus.DEAD_LETTERED

        await evidence.put(run_id, LEAK_OUTPUT)
        second = await claim_draft(queue, recon(run_id, "second"))

        accepted = await run_task(deps_for(model), second, HostRole(), config=strict)
        assert accepted.status is OutcomeStatus.COMMITTED

    async def test_the_same_finding_twice_in_one_answer_merges(
        self, deps_for: Any, queue: PostgresTaskQueue, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        answer = final(leak_finding(), leak_finding(quote="abc123"))

        outcome = await self._run(deps_for(script(act(LEAK_CALL), answer)), claimed)

        assert outcome.new_findings == 1
        only = await graph.findings(run_id)
        assert {ref.quote for ref in only[0].evidence} == {LEAK_QUOTE, "abc123"}

    async def test_a_commit_that_lost_its_ack_stays_single_and_a_retry_cannot_double_log(
        self,
        deps_for: Any,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        uow: PostgresUnitOfWork,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        commits: list[TaskCommit] = []

        class LosesTheAck:
            async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[Any]:
                return await uow.checkpointed_finding_ids(lease)

            async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
                commits.append(commit)
                await uow.commit(commit, max_attempts=max_attempts)
                raise DatabaseUnavailableError("connection lost during COMMIT")

        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        model = script(act(LEAK_CALL), final(leak_finding()))

        outcome = await self._run(deps_for(model, unit_of_work=LosesTheAck()), claimed)

        assert outcome.status is OutcomeStatus.LEASE_LOST
        assert (await queue.get(claimed.task.id)).status is TaskStatus.COMPLETED
        assert await queue.dead_letters(run_id) == ()
        logged = await event_kinds(conn, run_id)
        retried = await uow.commit(commits[0], max_attempts=CONFIG.max_attempts)
        assert retried.already_committed
        assert await event_kinds(conn, run_id) == logged
        assert len(await graph.findings(run_id)) == 1

    async def test_a_cancellation_after_the_commit_landed_still_propagates(
        self, deps_for: Any, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        entered = asyncio.Event()

        class BlocksAfterLanding:
            async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[Any]:
                return await uow.checkpointed_finding_ids(lease)

            async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
                result = await uow.commit(commit, max_attempts=max_attempts)
                entered.set()
                await asyncio.Event().wait()
                return result

        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        deps = deps_for(script(final()), unit_of_work=BlocksAfterLanding())
        running = asyncio.create_task(run_task(deps, claimed, HostRole(), config=CONFIG))
        await entered.wait()
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running

        assert (await queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    async def test_a_transient_heartbeat_failure_does_not_stop_the_attempt(
        self, deps_for: Any, queue: PostgresTaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "dmz"))
        beats: asyncio.Queue[str] = asyncio.Queue()
        ticks: asyncio.Queue[None] = asyncio.Queue()
        pending_blips = [DatabaseUnavailableError("blip")]

        class FlakyQueue:
            """The real queue, except that its first heartbeat hits a database blip."""

            def __getattr__(self, name: str) -> Any:
                return getattr(queue, name)

            async def heartbeat(self, lease: Lease, *, lease_duration_s: float) -> Lease:
                if pending_blips:
                    beats.put_nowait("blip")
                    raise pending_blips.pop()
                renewed = await queue.heartbeat(lease, lease_duration_s=lease_duration_s)
                beats.put_nowait("renewed")
                return renewed

        async def beat_through_a_blip() -> None:
            ticks.put_nowait(None)
            assert await beats.get() == "blip"
            ticks.put_nowait(None)
            assert await beats.get() == "renewed"

        async def stepped(_: float) -> None:
            await ticks.get()

        model = HookedModel(script(act(LEAK_CALL), final()), 1, beat_through_a_blip)
        deps = dataclasses.replace(deps_for(model, sleep=stepped), queue=FlakyQueue())

        outcome = await self._run(deps, claimed)

        assert outcome.status is OutcomeStatus.COMMITTED
