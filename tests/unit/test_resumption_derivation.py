"""The real agent path derives deferrals and wake signals from findings -- pure, no stores.

These pin that a probe defers on a credential its finding requires but the run cannot supply, that
it does not defer once the value is available, that a resumed probe never defers again (bounding the
chain), and that using a credential surfaces it as a wake signal.
"""

from __future__ import annotations

from phalanx.agents.roles.common import (
    available_credentials,
    deferred_dependencies,
    provided_credentials,
    provided_resource_hosts,
)
from phalanx.agents.types import DiscoveredIntel
from phalanx.core.ids import evidence_id
from phalanx.core.types import (
    Capability,
    EvidenceRef,
    Finding,
    FindingKind,
    ProbePayload,
    RelationType,
    ResourceRelation,
    RunId,
    Task,
    TaskId,
    TaskType,
    ToolCall,
    ToolName,
)

RUN = RunId("run-x")
CRED = Capability("secret:gate-token")
TOKEN = "gatetok_abc123"  # noqa: S105 - fictional test fixture, not a real credential


def _probe(host: str = "edge-01", *, reopened: tuple[Capability, ...] = ()) -> Task:
    return Task(
        id=TaskId("t-probe"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host=host, service_kind="http", port=443, reopened_for=reopened),
        max_attempts=3,
    )


def _finding(*, requires: frozenset[Capability], replay: tuple[ToolCall, ...] = ()) -> Finding:
    return Finding(
        id="f1",
        run_id=RUN,
        reported_by=TaskId("t-probe"),
        kind=FindingKind.SERVICE,
        subject="edge-01:443",
        key="gated",
        title="Gated endpoint",
        requires=requires,
        replay=replay,
        evidence=(EvidenceRef(evidence_id=evidence_id("o"), quote="q"),),
    )


def test_probe_defers_on_an_unavailable_required_credential() -> None:
    finding = _finding(requires=frozenset({CRED, Capability("network:edge")}))
    intel = DiscoveredIntel(held_capabilities=("network:edge",))
    deferred = deferred_dependencies(_probe(), [finding], intel, frozenset())
    assert len(deferred) == 1
    dep = deferred[0]
    assert dep.dependency == CRED
    assert dep.resume.payload.reopened_for == (CRED,)
    assert dep.resume.id != "t-probe"


def test_no_deferral_once_the_value_is_available() -> None:
    finding = _finding(requires=frozenset({CRED}))
    intel = DiscoveredIntel(observed_values=(f"{CRED.root} = {TOKEN}",))
    assert deferred_dependencies(_probe(), [finding], intel, frozenset()) == ()
    assert CRED.root in available_credentials(intel, frozenset())


def test_a_resumed_probe_never_defers_again() -> None:
    finding = _finding(requires=frozenset({CRED}))
    resumed = _probe(reopened=(CRED,))
    assert deferred_dependencies(resumed, [finding], None, frozenset()) == ()


def test_only_secret_requirements_defer() -> None:
    finding = _finding(requires=frozenset({Capability("access:some-page")}))
    assert deferred_dependencies(_probe(), [finding], None, frozenset()) == ()


def test_using_a_credential_surfaces_it_as_a_wake_signal() -> None:
    used = _finding(
        requires=frozenset({CRED}),
        replay=(ToolCall(tool=ToolName.USE_TOKEN, target="edge-01", port=443, token=TOKEN),),
    )
    provided = provided_credentials([used], frozenset())
    assert CRED in provided


def test_held_grants_are_always_a_wake_signal() -> None:
    assert CRED in provided_credentials([], frozenset({CRED}))


def test_a_task_does_not_defer_on_a_credential_it_itself_surfaces() -> None:
    """A task whose finding both requires a secret and surfaces its value (its replay carries the
    token) already makes that credential available this commit, so it must not also defer on it --
    a self-deferral would self-wake and redo the work (the Dockside keyvault redundant release)."""
    used = _finding(
        requires=frozenset({CRED}),
        replay=(ToolCall(tool=ToolName.USE_TOKEN, target="edge-01", port=443, token=TOKEN),),
    )
    assert deferred_dependencies(_probe(), [used], None, frozenset()) == ()


def test_still_defers_when_a_different_finding_needs_a_credential_it_did_not_surface() -> None:
    """The guard is scoped: surfacing one credential does not cancel a deferral on another."""
    surfaced = _finding(
        requires=frozenset({CRED}),
        replay=(ToolCall(tool=ToolName.USE_TOKEN, target="edge-01", port=443, token=TOKEN),),
    )
    other = Capability("secret:other-token")
    needs_other = Finding(
        id="f2",
        run_id=RUN,
        reported_by=TaskId("t-probe"),
        kind=FindingKind.SERVICE,
        subject="edge-01:443",
        key="other-gate",
        title="Another gated endpoint",
        requires=frozenset({other}),
        evidence=(EvidenceRef(evidence_id=evidence_id("o"), quote="q"),),
    )
    deferred = deferred_dependencies(_probe(), [surfaced, needs_other], None, frozenset())
    assert [d.dependency.root for d in deferred] == [other.root]


def test_a_credential_surfacing_finding_marks_its_host_as_a_provided_resource() -> None:
    used = _finding(
        requires=frozenset({CRED}),
        replay=(ToolCall(tool=ToolName.USE_TOKEN, target="edge-01", port=443, token=TOKEN),),
    )
    assert provided_resource_hosts([used]) == frozenset({"edge-01"})
    # A finding that names a secret but surfaces no concrete value does not mark the host.
    named_only = _finding(requires=frozenset({CRED}))
    assert provided_resource_hosts([named_only]) == frozenset()


def test_deferral_carries_related_hosts_from_structured_relations() -> None:
    finding = Finding(
        id="f1",
        run_id=RUN,
        reported_by=TaskId("t-probe"),
        kind=FindingKind.SERVICE,
        subject="edge-01:443",
        key="gated",
        title="Gated endpoint referencing a vault",
        requires=frozenset({CRED}),
        relations=(
            ResourceRelation(
                source="edge-01",
                destination="vault-01",
                relation=RelationType.REFERENCES,
                evidence=EvidenceRef(evidence_id=evidence_id("o"), quote="q"),
            ),
        ),
        evidence=(EvidenceRef(evidence_id=evidence_id("o"), quote="q"),),
    )
    deferred = deferred_dependencies(_probe("edge-01"), [finding], None, frozenset())
    assert len(deferred) == 1
    # The other resource the work is grounded on is carried; the task's own host is not.
    assert deferred[0].related_hosts == frozenset({"vault-01"})
