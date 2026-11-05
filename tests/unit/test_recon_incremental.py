"""Incremental reconnaissance scheduling (Option B).

Zone discovery enumerates hosts and fans out a bounded, idempotent per-host recon task each; each
per-host recon independently publishes that host's service findings and the specialist probes they
justify. These exercise the pure role/commit layer -- no model, no store -- so they prove the
*scheduling shape* (what becomes eligible, when) deterministically. The whole-swarm wiring is
covered by the integration sweep. Coverage parity against the old single-task recon is asserted so
the finer division loses no finding or probe.
"""

from __future__ import annotations

from phalanx.agents.roles import ReconRole, recon_draft
from phalanx.agents.roles.common import discovery_follow_ups, recon_host_draft
from phalanx.agents.types import CommitContext, TaskContext
from phalanx.core.ids import evidence_id, finding_id, task_id
from phalanx.core.types import (
    Capability,
    EvidenceRef,
    Finding,
    FindingKind,
    GraphSlice,
    ReconPayload,
    RunId,
    Task,
    TaskId,
    TaskType,
)

RUN = RunId("run-recon")
OWN = TaskId("own")
RECON = ReconRole(max_output_tokens=4096)
EV = EvidenceRef(evidence_id=evidence_id("scan output"), quote="Host is up.")


def _finding(kind: FindingKind, subject: str, key: str) -> Finding:
    return Finding(
        id=finding_id(RUN, kind, subject, key),
        run_id=RUN,
        reported_by=OWN,
        kind=kind,
        subject=subject,
        key=key,
        title=key,
        evidence=(EV,),
    )


def _zone_task(zone: str = "internal") -> Task:
    return Task(
        id=task_id(RUN, TaskType.RECON, zone),
        run_id=RUN,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone),
        max_attempts=1,
    )


def _host_task(zone: str, host: str) -> Task:
    draft = recon_host_draft(RUN, zone, host)
    return Task(id=draft.id, run_id=RUN, type=TaskType.RECON, payload=draft.payload, max_attempts=1)


def _commit(
    task: Task, findings: tuple[Finding, ...], granted: frozenset[Capability] = frozenset()
):
    context = CommitContext(
        context=TaskContext(task=task, graph=GraphSlice()), findings=findings, granted=granted
    )
    return RECON.build_commit(context)


HOSTS = ("ci-runner-03", "ws-01", "ws-02")


def test_zone_discovery_fans_out_a_per_host_recon_per_host() -> None:
    hosts = tuple(_finding(FindingKind.HOST, h, h) for h in HOSTS)
    plan = _commit(_zone_task(), hosts)
    assert {d.id for d in plan.follow_ups} == {
        recon_host_draft(RUN, "internal", h).id for h in HOSTS
    }
    assert all(d.type is TaskType.RECON and d.payload.host for d in plan.follow_ups)  # type: ignore[union-attr]
    assert not any(
        d.type is TaskType.PROBE for d in plan.follow_ups
    )  # probes come from per-host recon


def test_per_host_recon_queues_a_probe_per_service() -> None:
    services = (
        _finding(FindingKind.SERVICE, "ci-runner-03:9000", "agent"),
        _finding(FindingKind.SERVICE, "ci-runner-03:22", "ssh"),
    )
    plan = _commit(_host_task("internal", "ci-runner-03"), services)
    assert {d.id for d in plan.follow_ups} == {
        task_id(RUN, TaskType.PROBE, "ci-runner-03:9000"),
        task_id(RUN, TaskType.PROBE, "ci-runner-03:22"),
    }
    assert all(d.type is TaskType.PROBE for d in plan.follow_ups)


def test_an_early_hosts_recon_publishes_independently_of_later_hosts() -> None:
    # Zone discovery eligible both hosts' recon tasks; the early host's recon then yields its probe
    # using ONLY its own observation -- it does not need the late host's recon to have run.
    zone = _commit(_zone_task(), tuple(_finding(FindingKind.HOST, h, h) for h in ("early", "late")))
    assert {d.id for d in zone.follow_ups} == {
        recon_host_draft(RUN, "internal", "early").id,
        recon_host_draft(RUN, "internal", "late").id,
    }
    early = _commit(
        _host_task("internal", "early"), (_finding(FindingKind.SERVICE, "early:443", "web"),)
    )
    assert {d.id for d in early.follow_ups} == {task_id(RUN, TaskType.PROBE, "early:443")}
    # "late" has not been recon'd; its probe does not exist yet -- no premature availability.
    assert task_id(RUN, TaskType.PROBE, "late:443") not in {d.id for d in early.follow_ups}


def test_per_host_recon_ids_are_deterministic_and_idempotent() -> None:
    assert (
        recon_host_draft(RUN, "internal", "ci-runner-03").id
        == recon_host_draft(RUN, "internal", "ci-runner-03").id
    )
    assert recon_host_draft(RUN, "internal", "a").id != recon_draft(RUN, "internal").id
    # Re-running zone discovery re-emits the same per-host recon ids: enqueue is a no-op (dedup).
    hosts = tuple(_finding(FindingKind.HOST, h, h) for h in HOSTS)
    first = {d.id for d in _commit(_zone_task(), hosts).follow_ups}
    assert first == {d.id for d in _commit(_zone_task(), hosts).follow_ups}
    # A zone task never queues itself.
    assert _zone_task().id not in first


def test_coverage_parity_with_the_batch_recon() -> None:
    # Same observed hosts+services as one old zone recon would have seen. The union of per-host
    # recon probes must equal the probe set the old single task produced -- no coverage lost.
    services_by_host = {
        "ci-runner-03": (("ci-runner-03:9000", "agent"),),
        "ws-01": (("ws-01:3389", "rdp"),),
        "ws-02": (("ws-02:3389", "rdp"), ("ws-02:445", "smb")),
    }
    all_service_findings = tuple(
        _finding(FindingKind.SERVICE, subj, key)
        for svcs in services_by_host.values()
        for subj, key in svcs
    )
    old_probes = {d.id for d in discovery_follow_ups(RUN, OWN, all_service_findings, frozenset())}
    new_probes: set[TaskId] = set()
    for host, svcs in services_by_host.items():
        findings = tuple(_finding(FindingKind.SERVICE, subj, key) for subj, key in svcs)
        new_probes |= {d.id for d in _commit(_host_task("internal", host), findings).follow_ups}
    assert new_probes == old_probes
    # And zone discovery covers exactly those hosts.
    host_findings = tuple(_finding(FindingKind.HOST, h, h) for h in services_by_host)
    assert {d.id for d in _commit(_zone_task(), host_findings).follow_ups} == {
        recon_host_draft(RUN, "internal", h).id for h in services_by_host
    }


def test_zone_discovery_still_expands_a_newly_granted_zone() -> None:
    # A real (execution-granted) network capability still opens that zone's discovery, as before.
    plan = _commit(
        _zone_task("dmz"),
        (_finding(FindingKind.HOST, "gw-01", "gw-01"),),
        granted=frozenset({Capability("network:internal")}),
    )
    assert recon_draft(RUN, "internal").id in {d.id for d in plan.follow_ups}
    assert recon_host_draft(RUN, "dmz", "gw-01").id in {d.id for d in plan.follow_ups}
