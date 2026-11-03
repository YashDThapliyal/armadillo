"""The WP-K.1 baseline, as pure units: one model for every role, the whole graph for every task.

These prove the two differences that make a baseline a baseline, with no database and no model call:
``BaselineRole`` reports ``ModelRole.BASELINE`` and ``slice_subjects`` of ``None`` for every task
type, and the baseline resolver wraps the swarm's own roles so the behaviour is otherwise unchanged.
"""

from __future__ import annotations

from phalanx.agents.roles import BaselineRole, ChainerRole, ReconRole
from phalanx.agents.types import Role
from phalanx.config import Settings
from phalanx.core.ids import task_id
from phalanx.core.types import (
    Capability,
    ChainId,
    ChainSearchPayload,
    ProbePayload,
    ReconPayload,
    RunId,
    Task,
    TaskType,
    ValidatePayload,
)
from phalanx.llm.interface import ModelRole
from phalanx.worker.wiring import build_baseline_role_resolver, build_role_resolver

RUN = RunId("run-baseline-unit")
ENTRY = frozenset({Capability("network:dmz")})
TARGET = Capability("access:customer-db")


def _task(task_type: TaskType, payload: object) -> Task:
    return Task(
        id=task_id(RUN, task_type, "k"),
        run_id=RUN,
        type=task_type,
        payload=payload,  # type: ignore[arg-type]
        max_attempts=3,
    )


def _every_task() -> list[Task]:
    return [
        _task(TaskType.RECON, ReconPayload(zone="dmz")),
        _task(TaskType.PROBE, ProbePayload(host="web-01", service_kind="web", port=80)),
        _task(TaskType.CHAIN_SEARCH, ChainSearchPayload()),
        _task(TaskType.VALIDATE, ValidatePayload(chain_id=ChainId("c-1"))),
    ]


class TestBaselineRole:
    def test_it_always_reports_the_baseline_model(self) -> None:
        wrapped = BaselineRole(inner=ReconRole(max_output_tokens=256))
        assert wrapped.model_role is ModelRole.BASELINE

    def test_it_always_reads_the_whole_graph(self) -> None:
        inner = ReconRole(max_output_tokens=256)
        task = _every_task()[0]
        assert inner.slice_subjects(task) == ()  # the swarm slices recon to nothing
        assert BaselineRole(inner=inner).slice_subjects(task) is None  # baseline reads everything

    def test_it_delegates_everything_else_unchanged(self) -> None:
        inner = ChainerRole(
            entry=ENTRY, target=TARGET, max_hops=6, max_output_tokens=512, crown_jewel_host=None
        )
        wrapped = BaselineRole(inner=inner)
        task = _every_task()[2]
        assert wrapped.system_prompt == inner.system_prompt
        assert wrapped.max_output_tokens == inner.max_output_tokens
        assert wrapped.script_key(task) == inner.script_key(task)


class TestBaselineResolver:
    def _resolver(self) -> object:
        return build_baseline_role_resolver(
            entry=ENTRY, target=TARGET, settings=Settings(), crown_jewel_host=None
        )

    def test_every_task_resolves_to_a_baseline_model_over_the_whole_graph(self) -> None:
        resolve = self._resolver()
        for task in _every_task():
            role: Role = resolve(task)  # type: ignore[operator]
            assert role.model_role is ModelRole.BASELINE
            assert role.slice_subjects(task) is None

    def test_it_wraps_the_swarm_roles_so_the_behaviour_is_the_swarm_s(self) -> None:
        baseline = self._resolver()
        swarm = build_role_resolver(
            entry=ENTRY, target=TARGET, settings=Settings(), crown_jewel_host=None
        )
        for task in _every_task():
            wrapped = baseline(task)  # type: ignore[operator]
            assert isinstance(wrapped, BaselineRole)
            assert type(wrapped.inner) is type(swarm(task))  # the same underlying role
