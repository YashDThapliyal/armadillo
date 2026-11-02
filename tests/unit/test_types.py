"""Domain models enforce their own rules, so bad data fails at the boundary it crossed."""

from collections.abc import Callable
from datetime import UTC, datetime

import pytest
from pydantic import TypeAdapter, ValidationError

from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    LeaseLostError,
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelServerError,
    ModelTimeoutError,
    PermanentError,
    ProvidersExhaustedError,
    SerializationConflictError,
    SupervisorError,
    TransientError,
)
from phalanx.core.types import (
    MAX_KEY_CHARS,
    MAX_QUOTE_CHARS,
    AttackerState,
    Capability,
    ChainSearchPayload,
    Event,
    EventDraft,
    EventType,
    EvidenceId,
    EvidenceRef,
    FindingDraft,
    FindingKind,
    GatedOutcome,
    Host,
    HostId,
    Lease,
    NodeStatus,
    ProbePayload,
    ReconPayload,
    RunId,
    Service,
    Task,
    TaskDraft,
    TaskId,
    TaskPayload,
    TaskStatus,
    TaskType,
    ToolCall,
    ToolName,
    ToolResult,
    ToolStatus,
    Verdict,
    VerdictId,
    Weakness,
    WeaknessId,
    WorkerId,
)

RUN = RunId("run-1")


def cap(text: str) -> Capability:
    return Capability(text)


@pytest.mark.parametrize("text", ["network:dmz", "token:ci-service", "read:wiki", "access:db/main"])
def test_capability_accepts_kind_value_form(text: str) -> None:
    assert str(cap(text)) == text


@pytest.mark.parametrize("text", ["", "dmz", ":dmz", "network:", "Network:dmz", "a b:c", "x:y z"])
def test_capability_rejects_anything_else(text: str) -> None:
    with pytest.raises(ValidationError):
        cap(text)


def test_capability_parts_and_set_semantics() -> None:
    capability = cap("network:dmz")
    assert (capability.kind, capability.value) == ("network", "dmz")
    assert {cap("a:b"), cap("a:b")} == {cap("a:b")}
    assert sorted([cap("b:a"), cap("a:b")]) == [cap("a:b"), cap("b:a")]


def test_attacker_state_returns_a_new_object() -> None:
    before = AttackerState(capabilities=frozenset({cap("a:b")}))
    after = before.with_capabilities(frozenset({cap("c:d")}))
    assert before.capabilities == {cap("a:b")}
    assert after.capabilities == {cap("a:b"), cap("c:d")}


def test_models_are_frozen_and_reject_unknown_fields() -> None:
    call = ToolCall(tool=ToolName.SCAN, target="dmz")
    with pytest.raises(ValidationError):
        call.target = "vendor"  # type: ignore[misc]
    with pytest.raises(ValidationError):
        ToolCall.model_validate({"tool": "scan", "target": "dmz", "force": True})


def test_host_rejects_duplicate_ports() -> None:
    web = Service(name="nginx", port=80, kind="web")
    with pytest.raises(ValidationError, match="two services"):
        Host(id=HostId("h"), hostname="h", zone="dmz", services=(web, web))


def test_weakness_must_grant_something() -> None:
    with pytest.raises(ValidationError):
        Weakness(id=WeaknessId("w"), host_id=HostId("h"), grants=frozenset())


def test_finding_without_evidence_is_rejected_at_the_schema() -> None:
    """The evidence rule starts here: a citation-free finding cannot even be constructed."""
    with pytest.raises(ValidationError):
        FindingDraft(kind=FindingKind.HOST, subject="h", key="k", title="t", evidence=())


def test_evidence_citation_needs_a_quote() -> None:
    with pytest.raises(ValidationError):
        EvidenceRef(evidence_id=EvidenceId("e"), quote="")


def test_task_payload_must_match_task_type() -> None:
    TaskDraft(id=TaskId("t"), run_id=RUN, type=TaskType.RECON, payload=ReconPayload(zone="dmz"))
    with pytest.raises(ValidationError, match="does not match"):
        TaskDraft(id=TaskId("t"), run_id=RUN, type=TaskType.VALIDATE, payload=ChainSearchPayload())


def test_task_payload_round_trips_through_its_discriminator() -> None:
    adapter: TypeAdapter[TaskPayload] = TypeAdapter(TaskPayload)
    payload = ProbePayload(host="web-01", service_kind="web", port=80)
    assert adapter.validate_json(adapter.dump_json(payload)) == payload


def test_task_round_trips_through_json() -> None:
    task = Task(
        id=TaskId("t"),
        run_id=RUN,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
        max_attempts=3,
    )
    assert Task.model_validate_json(task.model_dump_json()) == task


def _task(**fields: object) -> dict[str, object]:
    return {
        "id": "t",
        "run_id": "r",
        "type": "recon",
        "payload": {"kind": "recon", "zone": "dmz"},
        "max_attempts": 3,
        **fields,
    }


@pytest.mark.parametrize(
    "fields",
    [
        {"status": "leased"},
        {"status": "leased", "lease_owner": "w"},
        {"status": "leased", "lease_expires_at": "2026-11-02T00:00:00Z"},
        {"status": "leased", "lease_owner": "w", "lease_expires_at": "2026-11-02T00:00:00Z"},
        {"status": "pending", "lease_owner": "w"},
        {"status": "completed", "lease_expires_at": "2026-11-02T00:00:00Z"},
        {"attempts": 4},
    ],
)
def test_task_rejects_states_the_database_rejects(fields: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Task.model_validate(_task(**fields))


def test_valid_leased_task_is_accepted() -> None:
    task = Task.model_validate(
        _task(
            status="leased",
            lease_owner="w",
            lease_expires_at="2026-11-02T00:00:00Z",
            lease_version=1,
            attempts=1,
        )
    )
    assert task.status is TaskStatus.LEASED


@pytest.mark.parametrize(
    "build",
    [
        lambda: EvidenceRef(evidence_id=EvidenceId("e"), quote="x" * (MAX_QUOTE_CHARS + 1)),
        lambda: FindingDraft(
            kind=FindingKind.HOST,
            subject="s" * (MAX_KEY_CHARS + 1),
            key="k",
            title="t",
            evidence=(EvidenceRef(evidence_id=EvidenceId("e"), quote="q"),),
        ),
        lambda: FindingDraft(
            kind=FindingKind.HOST,
            subject="s",
            key="k" * (MAX_KEY_CHARS + 1),
            title="t",
            evidence=(EvidenceRef(evidence_id=EvidenceId("e"), quote="q"),),
        ),
        lambda: Capability("a:" + "b" * MAX_KEY_CHARS),
    ],
    ids=["quote", "subject", "key", "capability"],
)
def test_values_used_in_unique_indexes_are_bounded(build: Callable[[], object]) -> None:
    with pytest.raises(ValidationError):
        build()


def _verdict(decision: str) -> Verdict:
    return Verdict.model_validate(
        {
            "decision": decision,
            "reason": "r",
            "rule": "x",
            "risk_class": "read_only",
            "decided_by": "policy",
            "fingerprint": "f",
        }
    )


def _result() -> ToolResult:
    return ToolResult(tool=ToolName.SCAN, target="a", status=ToolStatus.OK, output="x")


def test_gated_outcome_cannot_run_a_denied_call() -> None:
    with pytest.raises(ValidationError, match="exactly when"):
        GatedOutcome(
            verdict_id=VerdictId("v"),
            verdict=_verdict("deny"),
            result=_result(),
            evidence_id=EvidenceId("e"),
        )
    with pytest.raises(ValidationError, match="exactly when"):
        GatedOutcome(verdict_id=VerdictId("v"), verdict=_verdict("allow"))
    with pytest.raises(ValidationError, match="exactly when"):
        GatedOutcome(verdict_id=VerdictId("v"), verdict=_verdict("allow"), result=_result())
    GatedOutcome(verdict_id=VerdictId("v"), verdict=_verdict("deny"))


def test_gated_outcome_never_serializes_ground_truth() -> None:
    gated = GatedOutcome(
        verdict_id=VerdictId("v"),
        verdict=_verdict("allow"),
        result=_result(),
        evidence_id=EvidenceId("e"),
        granted=frozenset({cap("secret:answer")}),
        triggered=(WeaknessId("secret-weakness"),),
    )
    assert gated.granted == {cap("secret:answer")}
    for rendered in (gated.model_dump_json(), repr(gated), str(gated.model_dump())):
        assert "secret" not in rendered


def test_lease_version_starts_at_one() -> None:
    """Version 0 means never claimed, so a lease at version 0 could fence nothing."""
    with pytest.raises(ValidationError):
        Lease(
            task_id=TaskId("t"),
            run_id=RUN,
            worker_id=WorkerId("w"),
            lease_version=0,
            expires_at=datetime.now(UTC),
        )


def test_node_status_rank_only_orders_forward() -> None:
    assert NodeStatus.DISCOVERED.rank < NodeStatus.PROBED.rank < NodeStatus.COMPROMISED.rank


def test_verdict_allowed_tracks_decision() -> None:
    verdict = Verdict.model_validate(
        {
            "decision": "deny",
            "reason": "vendor-01 is out of scope",
            "rule": "scope.zones",
            "risk_class": "read_only",
            "decided_by": "policy",
            "fingerprint": "f",
        }
    )
    assert not verdict.allowed


def test_event_cursor_comes_from_the_stored_position() -> None:
    draft = EventDraft(run_id=RUN, type=EventType.RUN_STARTED)
    event = Event(**draft.model_dump(), tx=7, seq=3, occurred_at=datetime.now(UTC))
    assert (event.cursor.tx, event.cursor.seq) == (7, 3)


@pytest.mark.parametrize(
    "error",
    [
        DatabaseUnavailableError("x"),
        SerializationConflictError("x"),
        ModelTimeoutError("x"),
        ModelRateLimitedError("x", retry_after_s=1.0),
        ModelServerError("x"),
        ProvidersExhaustedError("x"),
    ],
)
def test_transient_errors_are_retryable(error: Exception) -> None:
    assert isinstance(error, TransientError)
    assert not isinstance(error, PermanentError)


@pytest.mark.parametrize(
    "error",
    [
        LeaseLostError("t", 1),
        MalformedModelOutputError("x"),
        BudgetExhaustedError("x"),
        SupervisorError("x"),
    ],
)
def test_permanent_errors_are_not_retryable(error: Exception) -> None:
    assert isinstance(error, PermanentError)
    assert not isinstance(error, TransientError)
