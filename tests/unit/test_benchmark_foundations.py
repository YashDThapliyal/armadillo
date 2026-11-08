"""Benchmark manifests, hidden oracles, provenance, and chain-count definitions."""

from __future__ import annotations

import importlib
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from phalanx.benchmark.manifest import load_manifest, load_oracle
from phalanx.benchmark.provenance import build_run_provenance, content_digest
from phalanx.core.ids import task_id
from phalanx.core.types import (
    Capability,
    Chain,
    ChainHop,
    ChainId,
    ChainStatus,
    FindingId,
    Run,
    RunId,
    TaskType,
    ToolCall,
    ToolName,
)
from phalanx.sim.loader import load_scenario
from phalanx.worker.wiring import WiringError, WorkerMode, check_run

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
metrics = importlib.import_module("evals.metrics")
MANIFEST = REPO / "benchmarks" / "manifest.yaml"
SCENARIO = REPO / "scenarios" / "development" / "lattice_saas_dev.yaml"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
RUN = RunId("run-counts")


def _chain(label: str, status: ChainStatus) -> Chain:
    return Chain(
        id=ChainId(label),
        run_id=RUN,
        target=Capability("access:target"),
        hops=(
            ChainHop(
                finding_id=FindingId(f"finding-{label}"),
                call=ToolCall(tool=ToolName.HTTP_GET, target="host", path=f"/{label}"),
                grants=frozenset({Capability("access:target")}),
            ),
        ),
        status=status,
    )


def _event(kind: str, **payload: object) -> object:
    return metrics.EventRow(type=kind, occurred_at=NOW, payload=payload)


def test_manifest_is_development_only_and_exactly_content_addressed() -> None:
    manifest = load_manifest(MANIFEST)
    assert manifest.metric_contract == "chain-counts-v1"
    assert [(item.id, item.classification) for item in manifest.scenarios] == [
        ("lattice-saas-dev", "development"),
        ("redwood-fabric-dev", "development"),
        ("kestrel-flow-dev", "development"),
    ]
    manifest.verify_files(REPO)
    for item in manifest.scenarios:
        oracle = load_oracle(REPO / item.oracle_path)
        assert oracle.scenario.replace("_", "-") == item.id
        assert item.scenario_sha256 == content_digest(REPO / item.scenario_path)
        assert item.oracle_sha256 == content_digest(REPO / item.oracle_path)


def test_run_provenance_changes_with_exact_scenario_bytes(tmp_path: Path) -> None:
    copy = tmp_path / "scenario.yaml"
    copy.write_bytes(SCENARIO.read_bytes())
    first = build_run_provenance(copy)
    copy.write_bytes(copy.read_bytes() + b"\n")
    second = build_run_provenance(copy)
    assert first.scenario_digest != second.scenario_digest
    assert first.code_revision == second.code_revision
    assert all(len(value) == 64 for value in first.model_dump().values())


def test_worker_refuses_a_scenario_or_harness_revision_mismatch() -> None:
    scenario = load_scenario(SCENARIO)
    provenance = build_run_provenance(SCENARIO)
    run = Run(
        id=RunId("run-provenance"),
        scenario=scenario.name,
        seed=1,
        budget_usd=1,
        **provenance.model_dump(),
    )
    check_run(run, scenario, WorkerMode.SCRIPTED, provenance)
    changed = provenance.model_copy(update={"scenario_digest": "0" * 64})
    with pytest.raises(WiringError, match="provenance"):
        check_run(run, scenario, WorkerMode.SCRIPTED, changed)


def test_worker_accepts_an_unattributed_run_so_legacy_records_still_open() -> None:
    """A run created before provenance (all fields 'unattributed') is bound to no checkout, so a
    provenance-aware worker must still open it. Migration 0008 keeps this default on purpose; only
    an attributed run is checked against the worker's own revisions."""
    scenario = load_scenario(SCENARIO)
    provenance = build_run_provenance(SCENARIO)
    legacy = Run(id=RunId("run-legacy"), scenario=scenario.name, seed=1, budget_usd=1)
    assert not legacy.is_attributed
    check_run(legacy, scenario, WorkerMode.SCRIPTED, provenance)


def test_chain_count_contract_distinguishes_emissions_and_unique_outcomes() -> None:
    pending = _chain("pending", ChainStatus.PROPOSED)
    rejected = _chain("rejected", ChainStatus.REJECTED)
    validated = _chain("validated", ChainStatus.VALIDATED)
    events = (
        _event("chain_proposed", chain_id="pending"),
        _event("chain_proposed", chain_id="rejected"),
        _event("chain_proposed", chain_id="validated"),
        _event("chain_proposed", chain_id="validated"),
        _event(
            "task_claimed",
            task_id=str(task_id(RUN, TaskType.VALIDATE, pending.id)),
            task_type="validate",
        ),
    )
    assert metrics.chain_counts((pending, rejected, validated), events) == metrics.ChainCounts(
        proposed=4,
        unique=3,
        pending=1,
        attempted=3,
        rejected=1,
        validated=1,
    )


def test_chain_count_contract_rejects_an_incomplete_proposal_log() -> None:
    with pytest.raises(ValueError, match="proposal event log"):
        metrics.chain_counts((_chain("missing", ChainStatus.PROPOSED),), ())
