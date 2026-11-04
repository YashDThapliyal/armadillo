"""Behavioural grant reconciliation: a hop links on what its replay actually produced in the
simulator, not on the capability name the model claimed. Names are cosmetic; the validator still
replays the whole chain, so a reconciled grant can only let a real chain surface, never fake one.
"""

from __future__ import annotations

from phalanx.agents.loop import _reconcile_grants
from phalanx.agents.roles import propose_chains
from phalanx.core.ids import finding_id, tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolExecution,
    ToolName,
    VerdictId,
)

RUN = RunId("run-recon")
TASK = TaskId("task-recon")
ENTRY = frozenset({Capability("network:internet"), Capability("network:dmz")})
TARGET = Capability("access:customer-db")
REAL = Capability("read:dev-portal-config")  # what the first hop's call actually grants
WRONG = Capability("access:some-made-up-name")  # the name the model claimed instead


def _finding(
    key: str,
    subject: str,
    requires: set[Capability],
    grants: set[Capability],
    replay: tuple[ToolCall, ...],
) -> Finding:
    return Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, subject, key),
        run_id=RUN,
        reported_by=TASK,
        kind=FindingKind.WEAKNESS,
        subject=subject,
        key=key,
        title=key,
        detail="",
        requires=frozenset(requires),
        grants=frozenset(grants),
        replay=replay,
        evidence=(EvidenceRef(evidence_id=EvidenceId(f"ev-{key}"), quote="q"),),
    )


def _execution(call: ToolCall, granted: set[Capability], step: int) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=TASK,
        lease_version=1,
        step=step,
        fingerprint=tool_call_fingerprint(call),
        verdict_id=VerdictId(f"v-{step}"),
        evidence_id=EvidenceId(f"x-{step}"),
        granted=frozenset(granted),
    )


# The first hop: a plain probe that the model mislabelled. Its call actually grants REAL.
HOP_A_CALL = ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/debug")
# The second hop: needs REAL, grants the target.
HOP_B_CALL = ToolCall(tool=ToolName.HTTP_GET, target="customer-db-01", port=5432, path="/q")


class TestRenamedButCorrectHopLinks:
    def test_claimed_name_is_wrong_so_without_reconciliation_nothing_chains(self) -> None:
        a = _finding(
            "hop-a", "dev-portal-01:8080", {Capability("network:dmz")}, {WRONG}, (HOP_A_CALL,)
        )
        b = _finding("hop-b", "customer-db-01:5432", {REAL}, {TARGET}, (HOP_B_CALL,))
        chains = propose_chains(RUN, ENTRY, TARGET, [a, b], max_hops=6)
        assert chains == (), "the model's wrong grant name must not link by itself"

    def test_reconciliation_to_the_actual_grant_makes_the_renamed_hop_link(self) -> None:
        a = _finding(
            "hop-a", "dev-portal-01:8080", {Capability("network:dmz")}, {WRONG}, (HOP_A_CALL,)
        )
        b = _finding("hop-b", "customer-db-01:5432", {REAL}, {TARGET}, (HOP_B_CALL,))
        executions = (_execution(HOP_A_CALL, {REAL}, 1), _execution(HOP_B_CALL, {TARGET}, 2))
        reconciled = _reconcile_grants((a, b), executions)
        by_key = {f.key: f for f in reconciled}
        assert by_key["hop-a"].grants == frozenset({REAL}), "A's grants become what its call did"
        chains = propose_chains(RUN, ENTRY, TARGET, reconciled, max_hops=6)
        assert chains, "the renamed-but-correct hop now links to the target"
        linked = {hop.finding_id for chain in chains for hop in chain.hops}
        assert a.id in linked
        assert b.id in linked


class TestGenuinelyWrongFindingDoesNotLink:
    def test_a_replay_that_granted_nothing_drops_the_false_claim(self) -> None:
        # C claims it grants REAL, but replaying its call actually granted nothing.
        c = _finding(
            "hop-c", "dev-portal-01:8080", {Capability("network:dmz")}, {REAL}, (HOP_A_CALL,)
        )
        b = _finding("hop-b", "customer-db-01:5432", {REAL}, {TARGET}, (HOP_B_CALL,))
        executions = (_execution(HOP_A_CALL, set(), 1), _execution(HOP_B_CALL, {TARGET}, 2))
        reconciled = _reconcile_grants((c, b), executions)
        by_key = {f.key: f for f in reconciled}
        assert by_key["hop-c"].grants == frozenset(), "a ran-but-granted-nothing claim is dropped"
        chains = propose_chains(RUN, ENTRY, TARGET, reconciled, max_hops=6)
        assert chains == (), "a genuinely-wrong finding cannot produce a chain"

    def test_a_replay_that_never_ran_keeps_its_claim_for_a_later_attempt(self) -> None:
        # A denial-recorded weakness: no execution matches its replay, so the claim survives.
        c = _finding(
            "hop-c", "dev-portal-01:8080", {Capability("network:dmz")}, {REAL}, (HOP_A_CALL,)
        )
        reconciled = _reconcile_grants((c,), executions=())
        assert reconciled[0].grants == frozenset({REAL}), "never-ran keeps the claim"
