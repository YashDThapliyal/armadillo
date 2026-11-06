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
)
from phalanx.agents.types import DiscoveredIntel
from phalanx.core.ids import evidence_id
from phalanx.core.types import (
    Capability,
    EvidenceRef,
    Finding,
    FindingKind,
    ProbePayload,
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
