"""The real Postgres round-trip for evidence-backed relationships.

A finding carrying a validated ``ResourceRelation`` is persisted through the production
``PostgresUnitOfWork`` (over a database migrated through 0003), read back through
``graph.findings()``, and surfaced through ``assemble_intel()`` / ``render_intel()`` -- unchanged,
and still fenced as untrusted. Resources here are fictional; nothing reads planted chains.

The validation pathway exercised is the agent loop's own ``_with_supported_relations``: a relation
reaches a commit only after passing it, so an unsupported or malformed relation is dropped before
the UnitOfWork ever sees it. No production abstraction is added for this test.
"""

from __future__ import annotations

from collections.abc import Callable

import asyncpg

from contracts.helpers import MAX_ATTEMPTS, cite, claim_draft, recon
from integration.test_uow_postgres import PostgresBackend
from phalanx.agents.loop import _with_supported_relations
from phalanx.agents.roles.common import assemble_intel, render_intel
from phalanx.core.ids import finding_id
from phalanx.core.types import (
    EvidenceId,
    Finding,
    FindingDraft,
    FindingKind,
    RelationType,
    ResourceRelation,
    RunId,
)
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.uow.interface import TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

# A fictional build agent's output names the database it reaches. The quote names the destination;
# the source identity (the build agent) is the finding's own subject -- trusted execution metadata,
# which the W4-shape rule grounds without the output having to echo it.
SUBJECT = "build-agent-12:9000"
EVIDENCE = "[build-agent-12] env: DSN=postgres://svc@warehouse-3.svc.internal:5432/records (seg)"
QUOTE = "postgres://svc@warehouse-3.svc.internal:5432/records"
SOURCE = "build-agent-12"
DESTINATION = "warehouse-3.svc.internal:5432"

RelationsFor = Callable[[EvidenceId], tuple[ResourceRelation, ...]]


def _draft(relations: tuple[ResourceRelation, ...], eid: EvidenceId) -> FindingDraft:
    return FindingDraft(
        kind=FindingKind.SERVICE,
        subject=SUBJECT,
        key="dsn-leak",
        title="build agent's environment names a database",
        relations=relations,
        evidence=(cite(eid, QUOTE),),
    )


def _one_relation(eid: EvidenceId) -> tuple[ResourceRelation, ...]:
    return (
        ResourceRelation(
            source=SOURCE,
            destination=DESTINATION,
            relation=RelationType.REFERENCES,
            evidence=cite(eid, QUOTE),
        ),
    )


class TestRelationshipRoundTrip(PostgresBackend):
    """Persistence and intel for relationships, against a real migrated database."""

    async def _persist(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        run: RunId,
        relations_for: RelationsFor,
        *,
        seed: str = "seed-relations",
    ) -> tuple[Finding, EvidenceId]:
        """Put a finding on the blackboard the only way one can get there -- a task's commit --
        after its relations pass the real agent-loop validation, exactly as production does."""
        claimed = await claim_draft(queue, recon(run, seed))
        eid = await evidence.put(run, EVIDENCE)
        draft = _draft(relations_for(eid), eid)
        [validated] = await _with_supported_relations(evidence, run, (draft,))
        found = Finding(
            **dict(validated),
            id=finding_id(run, validated.kind, validated.subject, validated.key),
            run_id=run,
            reported_by=claimed.task.id,
        )
        await uow.commit(
            TaskCommit(lease=claimed.lease, findings=(found,)), max_attempts=MAX_ATTEMPTS
        )
        return found, eid

    async def test_relation_survives_the_postgres_round_trip_unchanged(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        graph: PostgresGraphStore,
        run_id: RunId,
    ) -> None:
        found, eid = await self._persist(queue, evidence, uow, run_id, _one_relation)
        read_back = await graph.findings(run_id)
        assert read_back == (found,)  # whole-finding equality already includes relations
        [relation] = read_back[0].relations
        assert relation.source == SOURCE
        assert relation.destination == DESTINATION
        assert relation.relation is RelationType.REFERENCES
        assert relation.evidence.evidence_id == eid

    async def test_intel_surfaces_the_relation_and_keeps_it_untrusted(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        graph: PostgresGraphStore,
        run_id: RunId,
    ) -> None:
        _, eid = await self._persist(queue, evidence, uow, run_id, _one_relation)
        intel = assemble_intel(await graph.findings(run_id))
        [view] = intel.relations
        assert (view.source, view.destination, view.relation) == (SOURCE, DESTINATION, "references")
        assert view.evidence_id == eid
        rendered = render_intel(intel)
        assert "untrusted data" in rendered
        assert "claimed_relations" in rendered
        assert "verified" not in rendered
        assert DESTINATION in rendered
        assert EVIDENCE not in rendered  # the raw evidence text never travels to intel

    async def test_relation_is_invisible_before_commit_and_visible_after(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        # ``conn`` is a separate pooled connection: its reads run in their own transactions, not the
        # uow's, so what it sees is exactly what has been committed.
        before = await conn.fetchval("SELECT count(*) FROM findings WHERE run_id = $1", run_id)
        assert before == 0
        await self._persist(queue, evidence, uow, run_id, _one_relation)
        after = await conn.fetchval(
            "SELECT relations::text FROM findings WHERE run_id = $1", run_id
        )
        assert after is not None
        assert DESTINATION in after  # the committed jsonb carries the relation

    async def test_empty_relations_round_trips_for_backward_compatibility(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        graph: PostgresGraphStore,
        run_id: RunId,
    ) -> None:
        found, _ = await self._persist(queue, evidence, uow, run_id, lambda _eid: ())
        read_back = await graph.findings(run_id)
        assert read_back == (found,)
        assert read_back[0].relations == ()
        assert assemble_intel(read_back).relations == ()

    async def test_unsupported_relations_are_dropped_by_the_validation_pathway(
        self,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        graph: PostgresGraphStore,
        run_id: RunId,
    ) -> None:
        def unsupported(eid: EvidenceId) -> tuple[ResourceRelation, ...]:
            # Destination not named in the quote; a self-referential endpoint; a forged quote that
            # is not in the evidence record. None may pass the agent loop's relation rule.
            return (
                ResourceRelation(
                    source=SOURCE,
                    destination="unrelated-db.svc.internal:5432",
                    relation=RelationType.REFERENCES,
                    evidence=cite(eid, QUOTE),
                ),
                ResourceRelation(
                    source=SOURCE,
                    destination=SOURCE,
                    relation=RelationType.CONNECTS_TO,
                    evidence=cite(eid, QUOTE),
                ),
                ResourceRelation(
                    source=SOURCE,
                    destination=DESTINATION,
                    relation=RelationType.DEPENDS_ON,
                    evidence=cite(eid, "postgres://svc@warehouse-3.svc.internal:5432/forged"),
                ),
            )

        found, _ = await self._persist(queue, evidence, uow, run_id, unsupported)
        assert found.relations == ()  # every unsupported claim stripped before the commit
        assert (await graph.findings(run_id))[0].relations == ()  # and so absent from the database
