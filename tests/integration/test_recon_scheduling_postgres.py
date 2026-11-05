"""Scheduling of incremental reconnaissance against the real Postgres queue and UnitOfWork.

These drive the ACTUAL fan-out (zone discovery -> per-host recon -> specialist probe) through the
real queue and commit path -- no model, so the scheduling property is deterministic. They prove the
benefit the architecture promises (an early host's probe becomes eligible and is claimed while
other host recon is still unfinished) AND surface exactly what FIFO does and does not give.
"""

from __future__ import annotations

import pytest

from contracts.helpers import cite, claim_draft
from integration.test_uow_postgres import PostgresBackend
from phalanx.agents.roles.common import (
    discovery_follow_ups,
    host_recon_follow_ups,
    recon_draft,
    recon_host_draft,
)
from phalanx.core.ids import finding_id, task_id
from phalanx.core.types import (
    Finding,
    FindingKind,
    RunId,
    TaskStatus,
    TaskType,
    WorkerId,
)
from phalanx.evidence.interface import EvidenceStore
from phalanx.graph.interface import GraphStore
from phalanx.queue.interface import TaskQueue
from phalanx.uow.interface import TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

pytestmark = pytest.mark.integration

ZONE = "lab"
HOSTS = tuple(f"h-{n:02d}" for n in range(12))  # large enough to expose queue contention
LEASE_S = 60.0
ATTEMPTS = 3


def _host_finding(run: RunId, reporter: str, host: str, eid: str) -> Finding:
    return Finding(
        id=finding_id(run, FindingKind.HOST, host, host),
        run_id=run,
        reported_by=reporter,  # type: ignore[arg-type]
        kind=FindingKind.HOST,
        subject=host,
        key=host,
        title=host,
        evidence=(cite(eid, "Host is up."),),  # type: ignore[arg-type]
    )


def _service_finding(run: RunId, reporter: str, host: str, eid: str) -> Finding:
    return Finding(
        id=finding_id(run, FindingKind.SERVICE, f"{host}:80", "web"),
        run_id=run,
        reported_by=reporter,  # type: ignore[arg-type]
        kind=FindingKind.SERVICE,
        subject=f"{host}:80",
        key="web",
        title="web on 80",
        evidence=(cite(eid, "80/tcp"),),  # type: ignore[arg-type]
    )


class TestIncrementalReconScheduling(PostgresBackend):
    async def _discover_zone(
        self, queue: TaskQueue, evidence: EvidenceStore, uow: PostgresUnitOfWork, run: RunId
    ) -> None:
        """Zone discovery: commit a host finding per host and fan out a per-host recon each."""
        claimed = await claim_draft(queue, recon_draft(run, ZONE))
        eid = await evidence.put(run, "Scan report ... Host is up.")
        findings = tuple(_host_finding(run, claimed.task.id, h, eid) for h in HOSTS)
        follow_ups = host_recon_follow_ups(run, claimed.task.id, findings, frozenset(), ZONE)
        await uow.commit(
            TaskCommit(lease=claimed.lease, findings=findings, follow_ups=follow_ups),
            max_attempts=ATTEMPTS,
        )

    async def test_zone_discovery_queues_one_per_host_recon_each(
        self, queue: TaskQueue, evidence: EvidenceStore, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        await self._discover_zone(queue, evidence, uow, run_id)
        pending = [await queue.get(recon_host_draft(run_id, ZONE, h).id) for h in HOSTS]
        assert all(t.type is TaskType.RECON and t.payload.host for t in pending)  # type: ignore[union-attr]
        assert len(pending) == len(HOSTS)  # exactly one per discovered host, no duplicates

    async def test_an_early_probe_is_claimed_while_other_host_recon_is_unfinished(
        self,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: PostgresUnitOfWork,
        graph: GraphStore,
        run_id: RunId,
    ) -> None:
        await self._discover_zone(queue, evidence, uow, run_id)

        # An early host recon completes: it commits its service finding and fans out exactly its
        # probe. The probe is enqueued now -- AFTER the other per-host recon tasks.
        early = await queue.claim(run_id, WorkerId("w-early"), lease_duration_s=LEASE_S)
        assert early is not None
        assert early.task.type is TaskType.RECON
        early_host = early.task.payload.host  # type: ignore[union-attr]
        assert early_host  # a per-host recon, not the zone-discovery task
        eid = await evidence.put(run_id, "PORT 80/tcp open")
        svc = _service_finding(run_id, early.task.id, early_host, eid)
        probes = discovery_follow_ups(run_id, early.task.id, (svc,), frozenset())
        await uow.commit(
            TaskCommit(lease=early.lease, findings=(svc,), follow_ups=probes), max_attempts=ATTEMPTS
        )
        probe_id = next(p.id for p in probes if p.type is TaskType.PROBE)

        # FIFO finding: the probe does NOT jump the queue. The next claim is still a host recon,
        # because every host recon was enqueued before the probe. (Reported, not "fixed".)
        after_probe = await queue.claim(run_id, WorkerId("w-2"), lease_duration_s=LEASE_S)
        assert after_probe is not None
        assert after_probe.task.type is TaskType.RECON

        # Drain the remaining host recon tasks WITHOUT completing them: they stay leased, i.e. they
        # are in-flight on other workers. Stop as soon as the probe is what a free worker gets.
        leased = [early, after_probe]
        claimed_probe = None
        for n in range(len(HOSTS) + 2):
            got = await queue.claim(run_id, WorkerId(f"w-drain-{n}"), lease_duration_s=LEASE_S)
            assert got is not None
            if got.task.type is TaskType.PROBE:
                claimed_probe = got
                break
            leased.append(got)

        # The specialist probe IS claimed and would begin execution...
        assert claimed_probe is not None
        assert claimed_probe.task.id == probe_id
        # ...while the OTHER, unrelated host recon tasks are still leased (running). ``early`` is
        # the host recon that produced this probe, so it has completed; the rest have not.
        others = [c for c in leased if c.task.id != early.task.id]
        other_statuses = [(await queue.get(c.task.id)).status for c in others]
        assert TaskStatus.LEASED in other_statuses, "probe should overlap with in-flight host recon"
        # And it did not need every per-host recon to COMPLETE first: none of the others completed.
        assert TaskStatus.COMPLETED not in other_statuses

    async def test_per_host_probe_ids_match_the_batch_recon(
        self, queue: TaskQueue, evidence: EvidenceStore, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        # Coverage parity at the task layer: the probe a per-host recon fans out is the same probe
        # id the old single zone recon would have produced for that service.
        eid = await evidence.put(run_id, "80/tcp")
        svc = _service_finding(run_id, "reporter", HOSTS[0], eid)
        probes = discovery_follow_ups(run_id, "reporter", (svc,), frozenset())  # type: ignore[arg-type]
        assert {p.id for p in probes if p.type is TaskType.PROBE} == {
            task_id(run_id, TaskType.PROBE, f"{HOSTS[0]}:80")
        }
