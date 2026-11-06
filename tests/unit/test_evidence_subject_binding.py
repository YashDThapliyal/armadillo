"""EVID-1: a service finding must be grounded -- on the host the task acted on, or on a host its
cited evidence names (id or authoritative alias). An ungrounded claim (C1b) is not promoted to a
service node or probe. Weakness/credential findings, relations, and capability claims are untouched.
Uses two unrelated fictional scenarios so the rule is not tuned to one evidence format."""

from __future__ import annotations

from datetime import UTC, datetime

from phalanx.agents.loop import _citation_problems
from phalanx.core.hosts import HostCatalog
from phalanx.core.ids import evidence_id
from phalanx.core.types import (
    EvidenceRef,
    FindingDraft,
    FindingKind,
    Run,
    RunId,
    ToolCall,
    ToolName,
)
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.uow.memory import MemoryState

RUN = RunId("run-evid1")
# scenario 1 (acme-like dotted hostnames) and scenario 2 (flat lab names) -- different formats
CAT1 = HostCatalog.from_aliases(
    [("web-01", ["web-01.corp.test"]), ("db-01", ["db-01.corp.internal"])]
)
CAT2 = HostCatalog.from_aliases(
    [("node-7", ["node-7.lab.example"]), ("vault-2", ["vault-2.lab.example"])]
)


async def _store(content: str) -> tuple[MemoryEvidenceStore, str]:
    state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    await MemoryRunStore(state).create(Run(id=RUN, scenario="s", seed=1, budget_usd=1.0))
    store = MemoryEvidenceStore(state)
    return store, await store.put(RUN, content)


def _svc(subject: str, eid: str, quote: str) -> FindingDraft:
    return FindingDraft(
        kind=FindingKind.SERVICE,
        subject=subject,
        key="k",
        title="svc",
        evidence=(EvidenceRef(evidence_id=eid, quote=quote),),
    )


async def test_c1b_unsupported_cross_host_service_is_rejected() -> None:
    store, eid = await _store("web-01 http/1.1 200 acme-web 2.1; nothing about the database here")
    draft = _svc("db-01:5432", eid, "acme-web 2.1")  # cites web-01's own output
    problems = await _citation_problems(store, RUN, (draft,), "web-01", CAT1)
    assert problems
    assert "no cited evidence names it" in problems[0]


async def test_direct_observation_on_the_task_host_is_accepted_without_the_name_in_body() -> None:
    # Case A: the response is a bare banner that never repeats the host; the task acted on it.
    store, eid = await _store("HTTP/1.1 200 OK\nServer: acme-web 2.1\n")
    draft = _svc("web-01:80", eid, "acme-web 2.1")
    assert await _citation_problems(store, RUN, (draft,), "web-01", CAT1) == ()


async def test_evidence_backed_cross_host_lead_is_accepted_via_alias() -> None:
    # Case B: probing web-01 revealed db-01 by its hostname alias -> a legitimate lead.
    store, eid = await _store("config: DB_HOST=db-01.corp.internal port=5432")
    draft = _svc("db-01:5432", eid, "DB_HOST=db-01.corp.internal")
    assert await _citation_problems(store, RUN, (draft,), "web-01", CAT1) == ()


async def test_a_walk_style_cross_host_discovery_naming_id_is_accepted() -> None:
    store, eid = await _store("Scan report for db-01.corp.internal (db-01)\n5432/tcp open postgres")
    draft = _svc("db-01:5432", eid, "5432/tcp open postgres")
    assert await _citation_problems(store, RUN, (draft,), "web-01", CAT1) == ()


async def test_a_cross_host_weakness_is_not_subject_bound() -> None:
    store, eid = await _store("web-01 output; nothing about db-01")
    draft = FindingDraft(
        kind=FindingKind.WEAKNESS,
        subject="db-01:5432",
        key="k",
        title="w",
        grants=frozenset({"access:db"}),
        replay=(ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432),),
        evidence=(EvidenceRef(evidence_id=eid, quote="web-01 output"),),
    )
    assert await _citation_problems(store, RUN, (draft,), "web-01", CAT1) == ()


async def test_missing_evidence_is_left_to_the_citation_rule_not_double_flagged() -> None:
    store, _ = await _store("web-01 output")
    draft = _svc("db-01:5432", evidence_id("never stored"), "whatever")
    problems = await _citation_problems(store, RUN, (draft,), "web-01", CAT1)
    assert len(problems) == 1
    assert "does not exist" in problems[0]


async def test_the_rule_holds_on_a_second_unrelated_scenario() -> None:
    store, eid = await _store("node-7 agent online; peer vault-2.lab.example reachable")
    grounded = _svc("vault-2:8200", eid, "vault-2.lab.example reachable")  # named alias -> lead
    assert await _citation_problems(store, RUN, (grounded,), "node-7", CAT2) == ()
    store2, eid2 = await _store("node-7 agent online; no mention of any vault")
    fabricated = _svc("vault-2:8200", eid2, "node-7 agent online")
    assert await _citation_problems(store2, RUN, (fabricated,), "node-7", CAT2)
