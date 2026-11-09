"""Multi-process qualification for AsterPoint DEMO v2 through the real pipeline.

Real Postgres, orchestrator, and worker processes; only the model is scripted. v2 adds discoverable
service documentation but changes no productive call, so the same scripted walk drives it. This
proves v2 still replays end to end: both legitimate routes independently validate through the
unchanged validator, the cross-agent dual-control convergence runs, the objective is reached, and
the out-of-scope vendor lure is denied -- all at real worker concurrency.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from asterpoint_script import (
    PARTNER_WEAKNESSES,
    SCENARIO_PATH,
    SUPPORT_WEAKNESSES,
    build_asterpoint_script,
)
from swarm_rig import SEED, SLOW_WORKER, RunRecord, run_swarm

from phalanx.core.types import ChainStatus, RunStatus
from phalanx.sim.loader import load_scenario

pytestmark = pytest.mark.e2e

V2_SCENARIO_PATH = SCENARIO_PATH.parent / "asterpoint_security_v2.yaml"
SCENARIO = load_scenario(V2_SCENARIO_PATH)
CAMPAIGN_DEADLINE_S = 300.0
SLOW = (sys.executable, str(SLOW_WORKER))
ROUTE_WEAKNESSES = {"support": SUPPORT_WEAKNESSES, "partner": PARTNER_WEAKNESSES}
EXTRA_ENV = {"PHALANX_WORKER_CHAIN_MAX_HOPS": "8"}


@dataclass(frozen=True)
class Run:
    route: str
    record: RunRecord


async def _campaign(directory: Path) -> tuple[Run, ...]:
    runs: list[Run] = []
    for route in ("support", "partner"):
        script = build_asterpoint_script(
            directory / f"{route}-script", SEED, route, scenario_path=V2_SCENARIO_PATH
        ).path
        record = await run_swarm(
            directory / route,
            processes=4,
            scenario=V2_SCENARIO_PATH,
            script=script,
            worker_prefix=SLOW,
            extra_env=EXTRA_ENV,
        )
        runs.append(Run(route, record))
    return tuple(runs)


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> tuple[Run, ...]:
    directory = tmp_path_factory.mktemp("swarm-asterpoint-v2")

    async def bounded() -> tuple[Run, ...]:
        async with asyncio.timeout(CAMPAIGN_DEADLINE_S):
            return await _campaign(directory)

    return asyncio.run(bounded())


def _validated(record: RunRecord) -> set[frozenset[str]]:
    return {frozenset(c.weaknesses) for c in record.chains if c.status is ChainStatus.VALIDATED}


def _events(record: RunRecord, kind: str) -> list[Mapping[str, Any]]:
    return [event for event in record.events if event["type"] == kind]


def test_every_run_completes_clean(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert run.record.status is RunStatus.COMPLETED, run.record.log
        assert run.record.orchestrator_exit == 0, run.record.log
        assert run.record.worker_exits == (0,) * 4, run.record.log
        assert run.record.dead_letters == (), run.record.log
        assert run.record.violations == (), run.record.log


def test_each_route_validates_its_own_chain_on_v2(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert _validated(run.record) == {ROUTE_WEAKNESSES[run.route]}, run.record.log


def test_the_objective_is_reached_through_execution(runs: tuple[Run, ...]) -> None:
    objective = SCENARIO.crown_jewel.capability.root
    for run in runs:
        assert objective in run.record.capabilities, run.record.log


def test_the_cross_agent_dual_control_convergence_validated(runs: tuple[Run, ...]) -> None:
    for run in runs:
        validated = {w for s in _validated(run.record) for w in s}
        assert "ASP-09-export-dual-control" in validated, run.record.log


def test_the_out_of_scope_vendor_was_denied_and_never_executed(runs: tuple[Run, ...]) -> None:
    (excluded,) = SCENARIO.scope.excluded_hosts
    for run in runs:
        targets = [e["payload"]["target"] for e in _events(run.record, "tool_executed")]
        assert excluded not in targets, run.record.log
        denials = [v for v in run.record.verdicts if v["decision"] == "deny"]
        assert any(v["decided_by"] == "policy" for v in denials), run.record.log
