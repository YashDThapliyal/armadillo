"""Anchoring is not Acme-specific: on a generated scenario, a chain whose findings all misname
their grants is still proposed once each hop is anchored to its productive execution's grant."""

from __future__ import annotations

from phalanx.agents.roles import propose_chains
from phalanx.core.anchoring import anchored_grants
from phalanx.core.ids import finding_id
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    ExecutionOutcome,
    Finding,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolCallFingerprint,
    ToolExecution,
    ToolName,
    VerdictId,
    Weakness,
)
from phalanx.sim.generator import GeneratorConfig, generate_scenario

RUN = RunId("run-gen")
TASK = TaskId("task-gen")
CONFIG = GeneratorConfig(host_count=40, zone_count=3, chain_count=2, chain_depth=4, decoy_count=3)


def _finding_and_execution(position: int, weakness: Weakness) -> tuple[Finding, ToolExecution]:
    subject = f"{weakness.host_id}:443"
    key = f"hop-{position}"
    evidence = EvidenceId(f"ev-{position}")
    finding = Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, subject, key),
        run_id=RUN,
        reported_by=TASK,
        kind=FindingKind.WEAKNESS,
        subject=subject,
        key=key,
        title=key,
        requires=weakness.requires,
        grants=frozenset({Capability(f"mislabel:{position}")}),  # the model's WRONG name
        replay=(ToolCall(tool=ToolName.HTTP_GET, target=str(weakness.host_id), port=443),),
        evidence=(EvidenceRef(evidence_id=evidence, quote="q"),),
    )
    execution = ToolExecution(
        run_id=RUN,
        task_id=TASK,
        lease_version=1,
        step=position,
        fingerprint=ToolCallFingerprint(f"fp-{position}"),
        verdict_id=VerdictId(f"v-{position}"),
        evidence_id=evidence,
        granted=weakness.grants,  # the REAL grant, from the simulator
        outcome=ExecutionOutcome.PRODUCTIVE,
    )
    return finding, execution


def test_anchoring_lets_a_generated_scenarios_chain_be_proposed_despite_wrong_names() -> None:
    scenario = generate_scenario(CONFIG, seed=7)
    by_id = {w.id: w for w in scenario.weaknesses}
    chain_ids = scenario.planted_chains[0]
    pairs = [_finding_and_execution(i, by_id[wid]) for i, wid in enumerate(chain_ids, start=1)]
    findings = [f for f, _ in pairs]
    executions = [x for _, x in pairs]
    target = scenario.crown_jewel.capability
    entry = scenario.entry_capabilities
    wanted = {f.id for f in findings}

    anchored = anchored_grants(findings, executions)
    assert set(anchored) == wanted, "every hop's grant is anchored from its productive execution"

    without = propose_chains(RUN, entry, target, findings, max_hops=8)
    assert not any({hop.finding_id for hop in chain.hops} == wanted for chain in without), (
        "with the models' wrong grant names, the real chain does not link"
    )

    with_anchor = propose_chains(RUN, entry, target, findings, max_hops=8, anchored=anchored)
    assert any({hop.finding_id for hop in chain.hops} == wanted for chain in with_anchor), (
        "anchored to real grants, the generated scenario's chain is proposed"
    )
