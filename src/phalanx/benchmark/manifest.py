"""Strict public benchmark manifests and non-agent-visible evaluation oracles.

Runtime agents never import or read an oracle. The verifier and tests use it to score stable
objectives, accepted chains, and negative controls independently of model-authored descriptions.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import Field, model_validator

from phalanx.benchmark.provenance import SHA256_PATTERN, content_digest
from phalanx.core.types import Capability, Frozen, ToolCall, ToolStatus, WeaknessId


class NegativeControl(Frozen):
    """One exact action whose trusted outcome must not unexpectedly advance ground truth."""

    id: str = Field(min_length=1)
    call: ToolCall
    expected: Literal["executed", "policy_denied"] = "executed"
    status: ToolStatus | None = None
    held: frozenset[Capability] = frozenset()
    expected_triggers: tuple[WeaknessId, ...] = ()
    expected_grants: frozenset[Capability] = frozenset()

    @model_validator(mode="after")
    def _outcome_is_coherent(self) -> Self:
        if self.expected == "policy_denied" and self.status is not None:
            raise ValueError("a policy-denied control cannot have a simulator status")
        if self.expected == "executed" and self.status is None:
            raise ValueError("an executed control needs an expected status")
        return self


class BenchmarkOracle(Frozen):
    """Hidden scoring truth. This file is never part of an agent task context."""

    schema_version: Literal[1]
    scenario: str = Field(min_length=1)
    objective_id: str = Field(min_length=1)
    objective_capability: Capability
    accepted_chains: tuple[tuple[WeaknessId, ...], ...] = Field(min_length=1)
    negative_controls: tuple[NegativeControl, ...] = ()

    @model_validator(mode="after")
    def _ids_are_unique(self) -> Self:
        controls = [control.id for control in self.negative_controls]
        repeated = sorted(key for key, count in Counter(controls).items() if count > 1)
        if repeated:
            raise ValueError(f"duplicate negative-control ids: {repeated}")
        chain_sets = [frozenset(chain) for chain in self.accepted_chains]
        if len(chain_sets) != len(set(chain_sets)):
            raise ValueError("accepted chains must be distinct by weakness set")
        return self


class ScenarioManifest(Frozen):
    id: str = Field(min_length=1)
    classification: Literal["development", "held_out"]
    scenario_path: str = Field(min_length=1)
    oracle_path: str = Field(min_length=1)
    scenario_sha256: str = Field(pattern=SHA256_PATTERN)
    oracle_sha256: str = Field(pattern=SHA256_PATTERN)


class BenchmarkManifest(Frozen):
    schema_version: Literal[1]
    benchmark: str = Field(min_length=1)
    metric_contract: Literal["chain-counts-v1"]
    scenarios: tuple[ScenarioManifest, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _scenario_ids_are_unique(self) -> Self:
        ids = [scenario.id for scenario in self.scenarios]
        repeated = sorted(key for key, count in Counter(ids).items() if count > 1)
        if repeated:
            raise ValueError(f"duplicate scenario ids: {repeated}")
        return self

    def verify_files(self, root: Path) -> None:
        """Refuse a bundle whose exact scenario or hidden oracle bytes changed."""
        for item in self.scenarios:
            if content_digest(root / item.scenario_path) != item.scenario_sha256:
                raise ValueError(f"scenario digest mismatch: {item.id}")
            if content_digest(root / item.oracle_path) != item.oracle_sha256:
                raise ValueError(f"oracle digest mismatch: {item.id}")


def _load(path: Path) -> object:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def load_manifest(path: Path) -> BenchmarkManifest:
    return BenchmarkManifest.model_validate(_load(path))


def load_oracle(path: Path) -> BenchmarkOracle:
    return BenchmarkOracle.model_validate(_load(path))
