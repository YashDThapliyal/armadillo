"""TOOL-1: a known hostname and a host id for the same host canonicalize to one resource identity,
so they produce one finding, one graph node, and one probe follow-up -- while distinct hosts and
unknown names stay separate. Only the subject resolves; replay calls and capabilities do not."""

from __future__ import annotations

from phalanx.agents.loop import _findings_from
from phalanx.agents.roles.common import discovery_follow_ups, findings_subjects, subject_graph
from phalanx.core.hosts import EMPTY_CATALOG, HostCatalog
from phalanx.core.ids import evidence_id, task_id
from phalanx.core.types import (
    EvidenceRef,
    FindingDraft,
    FindingKind,
    NodeStatus,
    ProbePayload,
    RunId,
    Task,
    TaskType,
)

RUN = RunId("run-tool1")
CATALOG = HostCatalog.from_aliases(
    [("web-01", ["web-01.corp.test"]), ("db-01", ["db-01.corp.internal"])]
)
EID = evidence_id("scan: web-01 (web-01.corp.test) open 80/tcp; db-01 open 5432")


def _probe_task() -> Task:
    return Task(
        id=task_id(RUN, TaskType.PROBE, "web-01:80"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host="web-01", service_kind="web", port=80),
        max_attempts=1,
    )


def _svc(subject: str, key: str) -> FindingDraft:
    return FindingDraft(
        kind=FindingKind.SERVICE,
        subject=subject,
        key=key,
        title="svc",
        evidence=(EvidenceRef(evidence_id=EID, quote="open"),),
    )


def test_an_alias_and_the_id_become_one_finding_node_and_probe() -> None:
    drafts = (_svc("web-01.corp.test:80", "http"), _svc("web-01:80", "http"))
    findings = _findings_from(drafts, _probe_task(), CATALOG)
    assert len(findings) == 1  # merged into one finding
    assert findings[0].subject == "web-01:80"  # canonical id
    nodes, _ = subject_graph(RUN, findings_subjects(findings), status=NodeStatus.PROBED)
    hosts = [n for n in nodes if ":" not in n.label]
    assert len(hosts) == 1  # one host node, canonical
    assert hosts[0].label == "web-01"
    # a probe per discovered *service* on a host other than the task's -- deduped to one here
    db = (_svc("db-01.corp.internal:5432", "db"), _svc("db-01:5432", "db"))
    db_findings = _findings_from(db, _probe_task(), CATALOG)
    probes = discovery_follow_ups(
        RUN, task_id(RUN, TaskType.PROBE, "other"), db_findings, frozenset()
    )
    assert len([p for p in probes if isinstance(p.payload, ProbePayload)]) == 1


def test_without_a_catalog_the_two_aliases_fragment() -> None:
    drafts = (_svc("web-01.corp.test:80", "http"), _svc("web-01:80", "http"))
    findings = _findings_from(drafts, _probe_task(), EMPTY_CATALOG)
    assert len(findings) == 2  # the pre-TOOL-1 fragmentation


def test_two_distinct_hosts_stay_separate() -> None:
    drafts = (_svc("web-01:80", "http"), _svc("db-01:5432", "db"))
    findings = _findings_from(drafts, _probe_task(), CATALOG)
    assert len(findings) == 2


def test_an_unknown_host_is_left_as_reported() -> None:
    drafts = (_svc("mystery-07:9000", "svc"),)
    findings = _findings_from(drafts, _probe_task(), CATALOG)
    assert findings[0].subject == "mystery-07:9000"  # preserved, not guessed
