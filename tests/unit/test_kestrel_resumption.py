"""Kestrel's credential graph supports a genuine deferred-secret handoff.

The identity exchange (CLD-02) needs the build-worker token that the registry disclosure (CLD-01)
produces. This shows, with the real derivation functions, that:

  * a probe that reports needing ``secret:kestrel-build-worker-token`` -- without having surfaced a
    value for it -- parks a bounded deferral on that exact capability, and
  * the registry disclosure's execution grant is what ``provided_credentials`` publishes as the wake
    signal, matched to the deferral by exact root.

It also shows the self-surfaced-credential guard: a finding whose own replay carries the token does
NOT defer. That guard, plus the scripted model being stateless per task, is why the scripted swarm
cannot force this park/resume and serializes discovery instead. The end-to-end park -> grant -> wake
-> resume through the real unit of work is covered by the existing ``test_resumption`` suites.
"""

from __future__ import annotations

from phalanx.agents.roles.common import deferred_dependencies, provided_credentials
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    ProbePayload,
    RunId,
    Task,
    TaskId,
    TaskType,
    ToolCall,
    ToolName,
)

RUN = RunId("run-kestrel-resume")
TOKEN = Capability("secret:kestrel-build-worker-token")
IDENTITY = Capability("identity:kestrel-build-worker")


def _identity_probe() -> Task:
    return Task(
        id=TaskId("identity-probe"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host="identity-01", service_kind="http", port=8443),
        max_attempts=3,
    )


def _finding(*, replay: tuple[ToolCall, ...]) -> Finding:
    """A probe's report that the exchange needs the worker token. ``replay`` decides whether the
    finding surfaces a concrete token value (self-surfaced) or only hypothesizes the requirement."""
    return Finding(
        id=FindingId("f-identity-needs-token"),
        run_id=RUN,
        reported_by=TaskId("identity-probe"),
        kind=FindingKind.WEAKNESS,
        subject="identity-01:8443",
        key="needs-worker-token",
        title="identity exchange requires the build-worker workload token",
        requires=frozenset({Capability("network:control"), TOKEN}),
        grants=frozenset({IDENTITY}),
        replay=replay,
        evidence=(
            EvidenceRef(evidence_id=EvidenceId("ev-0"), quote="a valid workload token is required"),
        ),
    )


def test_identity_exchange_parks_a_bounded_deferral_on_the_worker_token() -> None:
    # The probe reports needing the token but has no value for it: replay carries no token.
    hypothesis = _finding(replay=())
    deferrals = deferred_dependencies(_identity_probe(), [hypothesis], None, frozenset())
    assert len(deferrals) == 1
    (dep,) = deferrals
    assert dep.dependency == TOKEN
    assert dep.resume.type is TaskType.PROBE
    assert isinstance(dep.resume.payload, ProbePayload)
    assert TOKEN in dep.resume.payload.reopened_for
    assert dep.resume.id != TaskId("identity-probe")


def test_the_registry_grant_is_the_wake_signal_for_that_exact_capability() -> None:
    # CLD-01's execution grants the token; provided_credentials publishes it as the wake capability,
    # matched to the deferral above by exact root (never fuzzily).
    provided = provided_credentials(findings=(), granted=frozenset({TOKEN}))
    assert TOKEN in provided


def test_a_self_surfaced_token_does_not_defer() -> None:
    # If the finding's own replay carries the token value, the probe is not waiting on anyone and
    # must not park -- this is why a token-bearing scripted step cannot stage a deferral.
    carried = _finding(
        replay=(
            ToolCall(
                tool=ToolName.USE_TOKEN,
                target="identity-01",
                port=8443,
                path="/token/exchange",
                token="kestrel-wl-7b21c4",  # noqa: S106 - fictional scenario token
            ),
        )
    )
    deferrals = deferred_dependencies(_identity_probe(), [carried], None, frozenset())
    assert deferrals == ()
