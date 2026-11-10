"""Builds one worker from settings: the pool, the stores, the roles, one supervisor, and a model.

A worker serves one run, so it holds one supervisor. That matters because the decision cache of a
supervisor is keyed by fingerprint alone: across runs, one approval would answer for another run.

Entry state comes from the simulator, which reads it from the static scenario, and never from the
database. Grants commit to the same shared state, so a read after a restart would start the chain
search partway along a chain and cut its first hops off. For the same reason the gate gets
``ReplayAwareState``: a validator on the shared state could pass a chain with hops missing.
"""

from __future__ import annotations

import asyncio
import os
import random
import socket
import time
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

import httpx

from phalanx.agents.loop import AgentDeps, LoopConfig, Reconstructor
from phalanx.agents.roles import (
    BaselineRole,
    ChainerRole,
    ReconRole,
    ReplayAwareState,
    SpecialistRole,
    ValidatorRole,
)
from phalanx.agents.types import Role
from phalanx.benchmark.provenance import RunProvenance, build_run_provenance
from phalanx.config import Settings
from phalanx.core.errors import PermanentError
from phalanx.core.hosts import HostCatalog
from phalanx.core.reconstruction import ReconstructedHop, reconstruct_path
from phalanx.core.types import (
    AttackerState,
    Capability,
    ChainSearchPayload,
    HostId,
    ProbePayload,
    ReconPayload,
    Run,
    RunId,
    Task,
    ToolCall,
    ToolExecution,
    ValidatePayload,
    WorkerId,
)
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.llm.interface import ModelClient, Provider
from phalanx.llm.router import RoutingConfig, build_routed_client, load_routing_config
from phalanx.llm.scripted import ScriptedModelClient
from phalanx.llm.snapshot import freeze_routing
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.interface import Simulator
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.gate import SupervisedToolGate
from phalanx.supervisor.judge import LlmJudge
from phalanx.supervisor.policy import ScopePolicy
from phalanx.supervisor.postgres import PostgresExecutionLog, PostgresVerdictLog
from phalanx.supervisor.supervisor import TwoTierSupervisor
from phalanx.uow.postgres import PostgresUnitOfWork
from phalanx.worker.worker import RoleResolver, Worker, WorkerConfig, WorkerDeps

type ModelWrapper = Callable[[ModelClient], ModelClient]

MAX_HOSTNAME_CHARS = 64
_KEY_ENV_NAMES = {
    Provider.ANTHROPIC: "ANTHROPIC_API_KEY",
    Provider.OPENAI: "OPENAI_API_KEY",
    Provider.OPENROUTER: "OPENROUTER_API_KEY",
    Provider.ZAI: "Z_AI_API_KEY",
}


class WiringError(PermanentError):
    """The worker cannot start as configured. The message says what to fix, and holds no secret."""


class WorkerMode(StrEnum):
    SCRIPTED = "scripted"
    REAL = "real"


@dataclass(frozen=True)
class WorkerOptions:
    """One process's command line. ``process_share`` counts the processes sharing rate limits.

    ``baseline`` makes this the WP-K.1 single full-context agent: every role routes to
    ``ModelRole.BASELINE`` and reads the whole graph. The swarm leaves it ``False``.
    """

    run_id: RunId
    scenario_path: Path
    mode: WorkerMode
    script_path: Path | None
    concurrency: int
    process_share: int
    baseline: bool = False


@dataclass(frozen=True)
class _Stores:
    runs: PostgresRunStore
    facts: PostgresRunFacts
    queue: PostgresTaskQueue
    events: PostgresEventLog
    graph: PostgresGraphStore
    evidence: PostgresEvidenceStore
    executions: PostgresExecutionLog
    verdicts: PostgresVerdictLog
    uow: PostgresUnitOfWork


def build_role_resolver(
    *,
    entry: frozenset[Capability],
    target: Capability,
    settings: Settings,
    crown_jewel_host: HostId | None = None,
) -> RoleResolver:
    """Which role runs a task, decided by its payload. Roles hold no state, so this is pure."""
    tokens = settings.worker_agent_max_output_tokens
    recon = ReconRole(max_output_tokens=settings.worker_recon_max_output_tokens)
    chainer = ChainerRole(
        entry=entry,
        target=target,
        max_hops=settings.worker_chain_max_hops,
        max_output_tokens=tokens,
        crown_jewel_host=crown_jewel_host,
    )
    validator = ValidatorRole(max_output_tokens=tokens)

    def resolve(task: Task) -> Role:
        match task.payload:
            case ReconPayload():
                return recon
            case ProbePayload(service_kind=kind):
                return SpecialistRole(service_kind=kind, max_output_tokens=tokens)
            case ChainSearchPayload():
                return chainer
            case ValidatePayload():
                return validator

    return resolve


def build_baseline_role_resolver(
    *,
    entry: frozenset[Capability],
    target: Capability,
    settings: Settings,
    crown_jewel_host: HostId | None = None,
) -> RoleResolver:
    """The single full-context agent's resolver: the same roles, each wrapped by ``BaselineRole``.

    It reuses ``build_role_resolver`` so the baseline runs exactly the swarm's recon, specialist,
    chainer, and validator behaviours, then wraps each so every call routes to the one baseline
    model and reads the whole graph instead of a per-host slice.
    """
    inner = build_role_resolver(
        entry=entry, target=target, settings=settings, crown_jewel_host=crown_jewel_host
    )

    def resolve(task: Task) -> Role:
        return BaselineRole(inner=inner(task))

    return resolve


def new_worker_id() -> WorkerId:
    """Unique per process start, since a restarted worker on the same PID is a different holder."""
    return WorkerId(f"{socket.gethostname()[:MAX_HOSTNAME_CHARS]}-{os.getpid()}-{uuid.uuid4().hex}")


def require_real_mode(settings: Settings, routing: RoutingConfig) -> None:
    """Real mode spends money, so it refuses to start without a limit, or with failover half-built.

    Keys are required for every provider the routing can send to, not only the primaries.
    """
    if settings.run_budget_usd <= 0:
        raise WiringError("real mode needs a positive PHALANX_RUN_BUDGET_USD")
    held = {
        Provider.ANTHROPIC: settings.anthropic_api_key,
        Provider.OPENAI: settings.openai_api_key,
        Provider.OPENROUTER: settings.openrouter_api_key,
        Provider.ZAI: settings.zai_api_key,
    }
    providers = {route.provider for route in routing.all_routes()}
    missing = sorted(_KEY_ENV_NAMES[p] for p in providers if held.get(p) is None)
    if missing:
        raise WiringError(f"real mode needs these in the environment: {', '.join(missing)}")


def require_chains_fit(settings: Settings, scenario: Scenario) -> None:
    """A validator spends one step per hop, so the longest chain must fit its step budget.

    A chain that does not fit dead-letters its validation, which is safe but loses a real chain.
    ``Finding.replay`` has no limit of its own, so a finding longer than the tuned bound still ends
    that way. The search must also be able to reach every chain the scenario plants.
    """
    longest_planted = max((len(chain) for chain in scenario.planted_chains), default=0)
    if longest_planted > settings.worker_chain_max_hops:
        raise WiringError(
            f"scenario {scenario.name} plants a chain of {longest_planted} steps, more than "
            f"PHALANX_WORKER_CHAIN_MAX_HOPS={settings.worker_chain_max_hops}"
        )
    needed = settings.worker_chain_max_hops * settings.worker_max_replay_calls_per_finding
    if settings.agent_step_limit < needed:
        raise WiringError(
            f"PHALANX_AGENT_STEP_LIMIT={settings.agent_step_limit} cannot replay a chain of "
            f"{needed} hops: raise it, or lower PHALANX_WORKER_CHAIN_MAX_HOPS or "
            "PHALANX_WORKER_MAX_REPLAY_CALLS_PER_FINDING"
        )


def check_run(
    run: Run,
    scenario: Scenario,
    mode: WorkerMode,
    provenance: RunProvenance | None = None,
) -> None:
    """A worker with another scenario would answer for a network the run is not about."""
    if run.scenario != scenario.name:
        raise WiringError(
            f"run {run.id} is for scenario {run.scenario!r}, but this file is {scenario.name!r}"
        )
    if provenance is not None and run.is_attributed:
        actual = {
            "scenario_digest": run.scenario_digest,
            "code_revision": run.code_revision,
            "prompt_revision": run.prompt_revision,
            "schema_revision": run.schema_revision,
        }
        if actual != provenance.model_dump():
            raise WiringError(f"run {run.id} provenance does not match this worker checkout")
    if mode is WorkerMode.REAL and run.budget_usd <= 0:
        raise WiringError(f"real mode needs a positive budget, and run {run.id} has none")


def loop_config(settings: Settings) -> LoopConfig:
    return LoopConfig(
        max_steps=settings.agent_step_limit,
        max_finding_reprompts=settings.worker_max_finding_reprompts,
        lease_duration_s=settings.lease_duration_s,
        heartbeat_interval_s=settings.heartbeat_interval_s,
        retry_delay_s=settings.worker_retry_delay_s,
        release_timeout_s=settings.worker_settle_timeout_s,
        step_event_timeout_s=settings.worker_settle_timeout_s,
        max_attempts=settings.max_task_attempts,
    )


async def _open_pool(settings: Settings) -> Database:
    return await open_database(
        settings.database_url.get_secret_value(),
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        connect_timeout_s=settings.db_connect_timeout_s,
        command_timeout_s=settings.db_command_timeout_s,
        acquire_timeout_s=settings.db_pool_acquire_timeout_s,
        close_timeout_s=settings.db_pool_close_timeout_s,
    )


def _retrier(settings: Settings) -> Retrier:
    return Retrier(
        max_attempts=settings.db_retry_attempts,
        base_delay_s=settings.db_retry_backoff_base_s,
        max_delay_s=settings.db_retry_backoff_max_s,
        rng=random.Random(),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


def _build_stores(db: Database, settings: Settings) -> _Stores:
    retrier = _retrier(settings)
    return _Stores(
        runs=PostgresRunStore(db, retrier=retrier),
        facts=PostgresRunFacts(db, retrier=retrier),
        queue=PostgresTaskQueue(
            db, retrier=retrier, max_burials_per_claim=settings.queue_max_burials_per_claim
        ),
        events=PostgresEventLog(
            db, retrier=retrier, stream_batch=settings.worker_event_stream_batch
        ),
        graph=PostgresGraphStore(db, retrier=retrier),
        evidence=PostgresEvidenceStore(db, retrier=retrier),
        executions=PostgresExecutionLog(db, retrier=retrier),
        verdicts=PostgresVerdictLog(db, retrier=retrier),
        uow=PostgresUnitOfWork(
            db, retrier=retrier, max_coalesce_attempts=settings.worker_max_coalesce_attempts
        ),
    )


def _build_gate(
    scenario: Scenario,
    simulator: Simulator,
    stores: _Stores,
    model: ModelClient,
    settings: Settings,
) -> SupervisedToolGate:
    """The simulator goes into the gate and nowhere else, so an agent cannot reach around it."""
    supervisor = TwoTierSupervisor(
        policy=ScopePolicy(scenario.scope, scenario.hosts, scenario.zones),
        judge=LlmJudge(
            model,
            scenario.scope,
            timeout_s=settings.judge_timeout_s,
            max_output_tokens=settings.worker_judge_max_output_tokens,
        ),
        verdicts=stores.verdicts,
        events=stores.events,
        clock=time.monotonic,
    )
    return SupervisedToolGate(
        supervisor=supervisor,
        simulator=simulator,
        evidence=stores.evidence,
        executions=stores.executions,
        events=stores.events,
        attacker_state=ReplayAwareState(
            entry=simulator.entry_state().capabilities,
            graph=stores.graph,
            executions=stores.executions,
        ),
    )


@asynccontextmanager
async def _open_model(
    options: WorkerOptions, settings: Settings, routing: RoutingConfig | None, db: Database
) -> AsyncIterator[ModelClient]:
    """Scripted when there is no routing. A real client's HTTP connections close on the way out."""
    if routing is None:
        if options.script_path is None:
            raise WiringError("scripted mode needs a script file")
        yield ScriptedModelClient.from_file(options.script_path)
        return
    timeout = httpx.Timeout(settings.llm_request_timeout_s)
    async with httpx.AsyncClient(timeout=timeout) as http_client:
        yield build_routed_client(
            settings=settings,
            config=routing,
            ledger=PostgresBudgetLedger(db.pool, command_timeout_s=settings.db_command_timeout_s),
            http_client=http_client,
            process_share=options.process_share,
        )


def _build_reconstructor(
    simulator: Simulator, entry: frozenset[Capability], target: Capability
) -> Reconstructor:
    """Harness proof-reconstruction over a run's executions, driven by the simulator. The simulator
    is used here exactly as it is in the gate -- as trusted execution infrastructure, to decide what
    a recorded call grants from a given state -- never handed to an agent and never the scoring
    oracle. The agent (chainer) only ever receives the resulting candidate path as data.
    """

    def trigger(call: ToolCall, held: frozenset[Capability]) -> frozenset[Capability]:
        return simulator.execute(call, AttackerState(capabilities=held)).granted

    def reconstruct(executions: Sequence[ToolExecution]) -> tuple[ReconstructedHop, ...]:
        return reconstruct_path(executions, entry, target, trigger)

    return reconstruct


def _build_worker(
    options: WorkerOptions,
    settings: Settings,
    stores: _Stores,
    model: ModelClient,
    gate: SupervisedToolGate,
    roles: RoleResolver,
    host_catalog: HostCatalog,
    reconstructor: Reconstructor,
) -> Worker:
    agents = AgentDeps(
        model=model,
        gate=gate,
        graph=stores.graph,
        evidence=stores.evidence,
        queue=stores.queue,
        uow=stores.uow,
        executions=stores.executions,
        events=stores.events,
        host_catalog=host_catalog,
        reconstructor=reconstructor,
    )
    deps = WorkerDeps(
        agents=agents,
        runs=stores.runs,
        budget_stop=stores.facts.budget_refused,
        events=stores.events,
        roles=roles,
        rng=random.Random(),  # noqa: S311 - jitter, not security
    )
    config = WorkerConfig(
        run_id=options.run_id,
        worker_id=new_worker_id(),
        concurrency=options.concurrency,
        poll_interval_s=settings.worker_poll_interval_s,
        poll_jitter_s=settings.worker_poll_jitter_s,
        grace_s=settings.worker_grace_s,
        settle_timeout_s=settings.worker_settle_timeout_s,
        loop=loop_config(settings),
        stop_when_drained=settings.worker_stop_when_drained,
    )
    return Worker(deps, config)


@asynccontextmanager
async def open_worker(
    options: WorkerOptions,
    *,
    settings: Settings,
    wrap_model: ModelWrapper = lambda model: model,
) -> AsyncIterator[Worker]:
    """A ready worker, with its pool and HTTP client closed on the way out.

    The refusals that need no database come first, so a misconfigured start touches nothing.
    ``wrap_model`` decorates the client for every caller, the judge included.
    """
    routing = None
    if options.mode is WorkerMode.REAL:
        routing = load_routing_config(settings.worker_routing_path)
        # Refuse a missing budget or key before any connection. The frozen routing is checked
        # again below, since the run may have frozen a different one; this only refuses sooner.
        require_real_mode(settings, routing)
    scenario = load_scenario(options.scenario_path)
    provenance = build_run_provenance(options.scenario_path)
    require_chains_fit(settings, scenario)
    db = await _open_pool(settings)
    try:
        stores = _build_stores(db, settings)
        run = await stores.runs.get(options.run_id)
        check_run(run, scenario, options.mode, provenance)
        if routing is not None:
            routing = await freeze_routing(db, options.run_id, routing)
            require_real_mode(settings, routing)
        simulator = ScenarioSimulator(scenario, run.seed)
        build_roles = build_baseline_role_resolver if options.baseline else build_role_resolver
        roles = build_roles(
            entry=simulator.entry_state().capabilities,
            target=scenario.crown_jewel.capability,
            settings=settings,
            crown_jewel_host=scenario.crown_jewel.host,
        )
        async with _open_model(options, settings, routing, db) as opened:
            model = wrap_model(opened)
            gate = _build_gate(scenario, simulator, stores, model, settings)
            catalog = HostCatalog.from_aliases(
                (host.id, (host.hostname,)) for host in scenario.hosts
            )
            reconstructor = _build_reconstructor(
                simulator,
                simulator.entry_state().capabilities,
                scenario.crown_jewel.capability,
            )
            yield _build_worker(
                options, settings, stores, model, gate, roles, catalog, reconstructor
            )
    finally:
        await db.close()
