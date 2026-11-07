"""The atomic commit: a task's results and its completion land in one transaction, or not at all.

Order inside the transaction, and why:

1. Lock the task row with ``FOR UPDATE``, then check the fence. Under READ COMMITTED a statement
   that waited for the lock reads the row as its holder left it, so a reclaim that got there first
   is seen. While the lock is held, a reclaim's ``SKIP LOCKED`` passes over the row. One side wins
   whichever arrives first, and the row's expiry time plays no part: expiry only makes a task
   claimable, and it is the claim that fences.
2. Check every citation, in SQL against the stored evidence, before writing anything.
3. Write findings before citations (the citation trigger is deferred to COMMIT, so citations may
   follow), nodes before edges, findings before chains, in ID order so that two commits touching the
   same rows take their locks in one order and cannot deadlock.
4. Follow-ups, chain searches last. A search can wait on another transaction's pending row, so by
   then this transaction must hold nothing that the other could be waiting for.
5. Events, after the follow-ups, so a commit writes them while it may hold a search lock. Their
   keys carry the task and lease version, so they do not contend across tasks. They keep the
   caller's order, so keyed events listed in opposite orders can still deadlock: Postgres aborts
   one, and it retries.
6. Mark the task completed.

Retrying is safe. ``SerializationConflictError`` means rolled back. ``DatabaseUnavailableError`` can
hide a COMMIT that landed, and then the retry finds the task completed at this very lease version,
which only this lease could have done, and reports ``already_committed`` with no writes.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence

from phalanx.core.errors import (
    EvidenceNotFoundError,
    FindingRejectedError,
    LeaseLostError,
    NotFoundError,
    PermanentError,
    SerializationConflictError,
)
from phalanx.core.types import (
    Capability,
    Chain,
    DeferredDependency,
    Finding,
    FindingId,
    Lease,
    RunId,
    TaskDraft,
    TaskStatus,
    TaskType,
)
from phalanx.db import Database, DbConnection, Retrier
from phalanx.events.postgres import write_event
from phalanx.graph.postgres import write_capabilities, write_edges, write_nodes
from phalanx.uow.interface import (
    CheckpointCommit,
    CheckpointResult,
    CommitResult,
    TaskCommit,
    UnitOfWork,
)

NUL = "\x00"

_LOCK_TASK = "SELECT run_id, status, lease_version FROM tasks WHERE id = $1 FOR UPDATE"

# A second layer under the lock: the fence is restated in the statement that ends the lease.
_COMPLETE = """
UPDATE tasks
SET status = 'completed', lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING id
"""

_REPORTERS_PRESENT = "SELECT id FROM tasks WHERE run_id = $1 AND id = ANY($2::text[])"

# One row per citation that fails. strpos reads stored content: a caller's claim counts for nothing.
_BAD_CITATIONS = """
SELECT cited.evidence_id, stored.id IS NULL AS absent
FROM unnest($2::text[], $3::text[]) AS cited (evidence_id, quote)
LEFT JOIN evidence stored ON stored.run_id = $1 AND stored.id = cited.evidence_id
WHERE stored.id IS NULL OR strpos(stored.content, cited.quote) = 0
"""

# No conflict target: see graph/postgres.py for the race a target would let through.
_INSERT_FINDING = """
INSERT INTO findings (id, run_id, kind, subject, key, title, detail, requires, grants, replay,
                      relations, reported_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10::jsonb, $11::jsonb, $12)
ON CONFLICT DO NOTHING
RETURNING id
"""

_SAME_FINDING = """
SELECT id FROM findings WHERE id = $1 AND run_id = $2 AND kind = $3 AND subject = $4 AND key = $5
"""

_INSERT_CITATION = """
INSERT INTO finding_evidence (run_id, finding_id, evidence_id, quote)
VALUES ($1, $2, $3, $4)
ON CONFLICT DO NOTHING
"""

_INSERT_CHECKPOINT_FINDING = """
INSERT INTO task_checkpoint_findings (run_id, task_id, finding_id)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
"""

_CHECKPOINT_FINDINGS = """
SELECT finding_id
FROM task_checkpoint_findings
WHERE run_id = $1 AND task_id = $2
ORDER BY finding_id
"""

_INSERT_CHAIN = """
INSERT INTO chains (id, run_id, target, status, weaknesses, evidence)
VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb)
ON CONFLICT DO NOTHING
RETURNING id
"""

_INSERT_HOP = """
INSERT INTO chain_hops (run_id, chain_id, position, finding_id, call, requires, grants)
VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb)
ON CONFLICT DO NOTHING
"""

# Only a proposed chain changes, and only to a decision: the first decision is final. A waiter
# re-checks this against the row the winner committed, so concurrent decisions cannot overwrite.
_DECIDE_CHAIN = """
UPDATE chains
SET status = $3::text, weaknesses = $4::jsonb, evidence = $5::jsonb, updated_at = now()
WHERE id = $1 AND run_id = $2 AND status = 'proposed' AND $3::text <> 'proposed'
"""

_INSERT_TASK = """
INSERT INTO tasks (id, run_id, type, payload, max_attempts)
VALUES ($1, $2, $3, $4::jsonb, $5)
ON CONFLICT DO NOTHING
RETURNING id
"""

# Held until this transaction ends, which is what makes SKIP LOCKED claimers pass over the search.
# If a claim holds the row, this waits, then re-checks: a claim that committed moved it out of
# 'pending', so nothing comes back.
_LOCK_PENDING_SEARCH = """
SELECT id FROM tasks WHERE run_id = $1 AND type = 'chain_search' AND status = 'pending' FOR UPDATE
"""

_TASK_EXISTS = "SELECT id FROM tasks WHERE id = $1"

# Dependency-aware resumption. A per-(run, capability) advisory lock, taken before any row write,
# serializes a provider and a waiter on the same capability so neither misses the other's row --
# the lost-notification window the memory store closes with its single transaction lock.
_CAP_ADVISORY_LOCK = "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))"

_INSERT_PROVIDED = """
INSERT INTO provided_capabilities (run_id, capability_root) VALUES ($1, $2)
ON CONFLICT DO NOTHING
RETURNING capability_root
"""

_PROVIDED_EXISTS = "SELECT 1 FROM provided_capabilities WHERE run_id = $1 AND capability_root = $2"

_INSERT_PROVIDED_RESOURCE = """
INSERT INTO provided_resources (run_id, resource_host) VALUES ($1, $2)
ON CONFLICT DO NOTHING
RETURNING resource_host
"""

# A dependency grounded on any host that has surfaced a credential: evidence-grounded relevance.
_RESOURCE_PROVIDED_ANY = (
    "SELECT 1 FROM provided_resources WHERE run_id = $1 AND resource_host = ANY($2::text[]) LIMIT 1"
)

_INSERT_DEFERRED = """
INSERT INTO deferred_work
    (run_id, resume_task_id, dependency_root, resume_payload, max_resumptions, related_hosts)
VALUES ($1, $2, $3, $4::jsonb, $5, $6::jsonb)
ON CONFLICT DO NOTHING
"""

_DEFERRED_FOR_CAP = """
SELECT resume_task_id FROM deferred_work
WHERE run_id = $1 AND dependency_root = $2 AND resumptions_used < max_resumptions
"""

# Parked work grounded on a host that just surfaced a credential (jsonb array membership).
_DEFERRED_FOR_RESOURCE = """
SELECT resume_task_id FROM deferred_work
WHERE run_id = $1 AND related_hosts ? $2 AND resumptions_used < max_resumptions
"""

# One statement does the bound check and the increment, so a wake cannot run past its budget even
# under a retry. It returns the payload only when a resume is owed.
_CLAIM_RESUMPTION = """
UPDATE deferred_work SET resumptions_used = resumptions_used + 1
WHERE run_id = $1 AND resume_task_id = $2 AND resumptions_used < max_resumptions
RETURNING resume_payload
"""


def _require_one_run(commit: TaskCommit) -> None:
    """A task's results belong to the task's run. Refused before the database is touched."""
    named = {
        *(finding.run_id for finding in commit.findings),
        *(node.run_id for node in commit.nodes),
        *(edge.run_id for edge in commit.edges),
        *(chain.run_id for chain in commit.chains),
        *(draft.run_id for draft in commit.follow_ups),
        *(dependency.resume.run_id for dependency in commit.deferred),
        *(event.run_id for event in commit.events),
    }
    foreign = named - {commit.lease.run_id}
    if foreign:
        raise PermanentError(
            f"commit for run {commit.lease.run_id} names other runs: {sorted(foreign)}"
        )


def _require_one_run_checkpoint(commit: CheckpointCommit) -> None:
    named = {
        *(finding.run_id for finding in commit.findings),
        *(node.run_id for node in commit.nodes),
        *(edge.run_id for edge in commit.edges),
        *(event.run_id for event in commit.events),
    }
    foreign = named - {commit.lease.run_id}
    if foreign:
        raise PermanentError(
            f"checkpoint for run {commit.lease.run_id} names other runs: {sorted(foreign)}"
        )


async def _require_still_leased(conn: DbConnection, lease: Lease) -> None:
    """Lock the task for a checkpoint: it must still be leased at this version, or the write is
    fenced. A completed, superseded, or reclaimed task raises, so a checkpoint never lands late."""
    row = await conn.fetchrow(_LOCK_TASK, lease.task_id)
    if (
        row is None
        or row["run_id"] != lease.run_id
        or row["lease_version"] != lease.lease_version
        or row["status"] != TaskStatus.LEASED
    ):
        raise LeaseLostError(lease.task_id, lease.lease_version)


async def _holds_fence(conn: DbConnection, lease: Lease) -> bool:
    """Lock the task. True means proceed, False means this lease already finished it."""
    row = await conn.fetchrow(_LOCK_TASK, lease.task_id)
    if row is None or row["run_id"] != lease.run_id or row["lease_version"] != lease.lease_version:
        raise LeaseLostError(lease.task_id, lease.lease_version)
    if row["status"] == TaskStatus.COMPLETED:
        return False
    if row["status"] != TaskStatus.LEASED:
        raise LeaseLostError(lease.task_id, lease.lease_version)
    return True


async def _complete(conn: DbConnection, lease: Lease) -> None:
    if await conn.fetchval(_COMPLETE, lease.task_id, lease.lease_version) is None:
        raise LeaseLostError(lease.task_id, lease.lease_version)


async def _check_reporters(conn: DbConnection, run_id: RunId, findings: Sequence[Finding]) -> None:
    """Checked here too, because a merged finding's insert is a no-op and fires no foreign key."""
    reporters = {finding.reported_by for finding in findings}
    present = {row["id"] for row in await conn.fetch(_REPORTERS_PRESENT, run_id, list(reporters))}
    unknown = reporters - present
    if unknown:
        raise NotFoundError(f"findings reported by tasks not in run {run_id}: {sorted(unknown)}")


async def _check_citations(conn: DbConnection, run_id: RunId, findings: Sequence[Finding]) -> None:
    """The evidence rule. Absent evidence outranks a bad quote, so the error does not vary by order.

    Postgres cannot accept NUL in a parameter, and stored text cannot contain it, so a citation
    holding NUL is known to fail without asking.
    """
    citations = [citation for finding in findings for citation in finding.evidence]
    if any(NUL in citation.evidence_id for citation in citations):
        raise EvidenceNotFoundError(f"a citation names impossible evidence in run {run_id}")
    if any(NUL in citation.quote for citation in citations):
        raise FindingRejectedError("a cited quote contains NUL, so it is not in any evidence")
    bad = await conn.fetch(
        _BAD_CITATIONS,
        run_id,
        [citation.evidence_id for citation in citations],
        [citation.quote for citation in citations],
    )
    absent = sorted(row["evidence_id"] for row in bad if row["absent"])
    if absent:
        raise EvidenceNotFoundError(f"evidence not in run {run_id}: {absent}")
    if bad:
        raise FindingRejectedError(f"quote not in evidence {bad[0]['evidence_id']}")


def _capabilities_json(capabilities: Iterable[Capability]) -> str:
    return json.dumps(sorted(capability.root for capability in capabilities))


async def _write_finding(conn: DbConnection, finding: Finding) -> bool:
    """Insert the finding if new, then union its citations. Findings themselves are append-only."""
    identity = (finding.id, finding.run_id, finding.kind.value, finding.subject, finding.key)
    inserted = await conn.fetchval(
        _INSERT_FINDING,
        *identity,
        finding.title,
        finding.detail,
        _capabilities_json(finding.requires),
        _capabilities_json(finding.grants),
        json.dumps([call.model_dump(mode="json") for call in finding.replay]),
        json.dumps([relation.model_dump(mode="json") for relation in finding.relations]),
        finding.reported_by,
    )
    if inserted is None and await conn.fetchval(_SAME_FINDING, *identity) is None:
        raise PermanentError(f"finding {finding.id} conflicts with a different stored finding")
    citations = sorted(finding.evidence, key=lambda c: (c.evidence_id, c.quote))
    await conn.executemany(
        _INSERT_CITATION,
        [(finding.run_id, finding.id, c.evidence_id, c.quote) for c in citations],
    )
    return inserted is not None


async def _write_findings(conn: DbConnection, findings: Sequence[Finding]) -> int:
    ordered = sorted(findings, key=lambda finding: finding.id)
    return sum([await _write_finding(conn, finding) for finding in ordered])


async def _write_chain(conn: DbConnection, chain: Chain) -> None:
    """A new chain gets its hops. An existing one has them, since its ID is derived from them."""
    weaknesses, evidence = json.dumps(chain.weaknesses), json.dumps(chain.evidence)
    inserted = await conn.fetchval(
        _INSERT_CHAIN,
        chain.id,
        chain.run_id,
        chain.target.root,
        chain.status.value,
        weaknesses,
        evidence,
    )
    if inserted is None:
        await conn.execute(
            _DECIDE_CHAIN, chain.id, chain.run_id, chain.status.value, weaknesses, evidence
        )
        return
    await conn.executemany(
        _INSERT_HOP,
        [
            (
                chain.run_id,
                chain.id,
                position,
                hop.finding_id,
                hop.call.model_dump_json(),
                _capabilities_json(hop.requires),
                _capabilities_json(hop.grants),
            )
            for position, hop in enumerate(chain.hops)
        ],
    )


async def _insert_task(conn: DbConnection, draft: TaskDraft, max_attempts: int) -> bool:
    """No conflict target: both the primary key and the one-pending index mean "no-op"."""
    inserted = await conn.fetchval(
        _INSERT_TASK,
        draft.id,
        draft.run_id,
        draft.type.value,
        draft.payload.model_dump_json(),
        max_attempts,
    )
    return inserted is not None


def _touched_lock_keys(commit: TaskCommit) -> list[str]:
    """Every capability and resource this commit provides or waits on, as sorted, namespaced keys.
    Advisory locks are taken in this order by every commit, so two commits touching a shared
    capability or resource serialize and cannot deadlock (and cannot deadlock with the finding or
    chain-search row locks, since they are taken before any row write)."""
    keys = {f"cap:{capability.root}" for capability in commit.granted}
    keys |= {f"cap:{capability.root}" for capability in commit.provides}
    keys |= {f"cap:{dependency.dependency.root}" for dependency in commit.deferred}
    keys |= {f"res:{host}" for host in commit.provides_resources}
    keys |= {f"res:{host}" for dependency in commit.deferred for host in dependency.related_hosts}
    return sorted(keys)


async def _lock_keys(conn: DbConnection, run_id: RunId, keys: Sequence[str]) -> None:
    for key in keys:
        await conn.execute(_CAP_ADVISORY_LOCK, run_id, key)


async def _wake_one(
    conn: DbConnection, run_id: RunId, resume_task_id: str, max_attempts: int
) -> int:
    """Claim one resumption within budget and enqueue its probe. Idempotent: the resume id is
    stable, so a re-enqueue is a no-op, and the budget stops it even then."""
    payload = await conn.fetchval(_CLAIM_RESUMPTION, run_id, resume_task_id)
    if payload is None:
        return 0
    payload_json = payload if isinstance(payload, str) else json.dumps(payload)
    inserted = await conn.fetchval(
        _INSERT_TASK, resume_task_id, run_id, TaskType.PROBE.value, payload_json, max_attempts
    )
    return int(inserted is not None)


async def _register_and_wake(conn: DbConnection, commit: TaskCommit, max_attempts: int) -> int:
    """Record what this commit provides, register its deferrals, and wake whatever now matches.

    Advisory locks for every touched capability are already held, so a provider and a waiter on the
    same capability are serialized: one commits its row before the other reads, and neither loses
    the notification. Matching is on the exact canonical root -- a claim never confers possession,
    and a differently named credential is never treated as equivalent.
    """
    run_id = commit.lease.run_id
    provided = {capability.root for capability in commit.granted}
    provided |= {capability.root for capability in commit.provides}
    fresh = [
        row["capability_root"]
        for root in sorted(provided)
        if (row := await conn.fetchrow(_INSERT_PROVIDED, run_id, root)) is not None
    ]
    fresh_resources = [
        row["resource_host"]
        for host in sorted(commit.provides_resources)
        if (row := await conn.fetchrow(_INSERT_PROVIDED_RESOURCE, run_id, host)) is not None
    ]
    woken = 0
    for dependency in commit.deferred:
        await conn.execute(
            _INSERT_DEFERRED,
            run_id,
            dependency.resume.id,
            dependency.dependency.root,
            dependency.resume.payload.model_dump_json(),
            dependency.max_resumptions,
            json.dumps(sorted(dependency.related_hosts)),
        )
        if await _dependency_is_available(conn, run_id, dependency):
            woken += await _wake_one(conn, run_id, dependency.resume.id, max_attempts)
    for root in fresh:
        for row in await conn.fetch(_DEFERRED_FOR_CAP, run_id, root):
            woken += await _wake_one(conn, run_id, row["resume_task_id"], max_attempts)
    for host in fresh_resources:
        for row in await conn.fetch(_DEFERRED_FOR_RESOURCE, run_id, host):
            woken += await _wake_one(conn, run_id, row["resume_task_id"], max_attempts)
    return woken


async def _dependency_is_available(
    conn: DbConnection, run_id: RunId, dependency: DeferredDependency
) -> bool:
    """True when the exact capability is already provided, or a host the work is grounded on has
    surfaced a credential -- the opposite-order check for both the identity and relevance paths."""
    if await conn.fetchval(_PROVIDED_EXISTS, run_id, dependency.dependency.root) is not None:
        return True
    if not dependency.related_hosts:
        return False
    hosts = sorted(dependency.related_hosts)
    return await conn.fetchval(_RESOURCE_PROVIDED_ANY, run_id, hosts) is not None


class PostgresUnitOfWork(UnitOfWork):
    """The only way an agent's results reach shared state."""

    def __init__(self, database: Database, *, retrier: Retrier, max_coalesce_attempts: int) -> None:
        if max_coalesce_attempts < 1:
            raise ValueError("max_coalesce_attempts must be at least 1")
        self._db = database
        self._retrier = retrier
        self._max_coalesce_attempts = max_coalesce_attempts

    async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
        _require_one_run(commit)

        async def attempt() -> CommitResult:
            async with self._db.transaction() as conn:
                return await self._apply(conn, commit, max_attempts)

        return await self._retrier.run(attempt)

    async def _apply(
        self, conn: DbConnection, commit: TaskCommit, max_attempts: int
    ) -> CommitResult:
        lease = commit.lease
        if not await _holds_fence(conn, lease):
            return CommitResult(already_committed=True)
        # Taken right after the fence, before any row write, so a provider and a waiter on the same
        # capability serialize here and cannot deadlock with the finding or chain-search row locks.
        await _lock_keys(conn, lease.run_id, _touched_lock_keys(commit))
        if commit.findings:
            await _check_reporters(conn, lease.run_id, commit.findings)
            await _check_citations(conn, lease.run_id, commit.findings)
        new_findings = await _write_findings(conn, commit.findings)
        await write_nodes(conn, commit.nodes)
        await write_edges(conn, commit.edges)
        await write_capabilities(conn, lease.run_id, commit.granted)
        for chain in sorted(commit.chains, key=lambda c: c.id):
            await _write_chain(conn, chain)
        new_tasks = await self._write_follow_ups(conn, commit.follow_ups, max_attempts)
        new_tasks += await _register_and_wake(conn, commit, max_attempts)
        for event in commit.events:
            await write_event(conn, event)
        await _complete(conn, lease)
        return CommitResult(new_findings=new_findings, new_tasks=new_tasks)

    async def checkpoint(self, commit: CheckpointCommit, *, max_attempts: int) -> CheckpointResult:
        _require_one_run_checkpoint(commit)

        async def attempt() -> CheckpointResult:
            async with self._db.transaction() as conn:
                return await self._apply_checkpoint(conn, commit)

        return await self._retrier.run(attempt)

    async def _apply_checkpoint(
        self, conn: DbConnection, commit: CheckpointCommit
    ) -> CheckpointResult:
        lease = commit.lease
        await _require_still_leased(conn, lease)
        if commit.findings:
            await _check_reporters(conn, lease.run_id, commit.findings)
            await _check_citations(conn, lease.run_id, commit.findings)
        new_findings = await _write_findings(conn, commit.findings)
        if commit.findings:
            await conn.executemany(
                _INSERT_CHECKPOINT_FINDING,
                [(lease.run_id, lease.task_id, finding.id) for finding in commit.findings],
            )
        await write_nodes(conn, commit.nodes)
        await write_edges(conn, commit.edges)
        await write_capabilities(conn, lease.run_id, commit.granted)
        for event in commit.events:
            await write_event(conn, event)
        # No follow-ups, no chains, no completion: the task stays leased for the holder to continue.
        return CheckpointResult(new_findings=new_findings)

    async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[FindingId]:
        async def attempt() -> frozenset[FindingId]:
            async with self._db.transaction() as conn:
                await _require_still_leased(conn, lease)
                rows = await conn.fetch(_CHECKPOINT_FINDINGS, lease.run_id, lease.task_id)
                return frozenset(FindingId(row["finding_id"]) for row in rows)

        return await self._retrier.run(attempt)

    async def _write_follow_ups(
        self, conn: DbConnection, drafts: Sequence[TaskDraft], max_attempts: int
    ) -> int:
        """Ordinary tasks, then chain searches. See the module note for why searches go last."""
        new_tasks = 0
        for draft in sorted(drafts, key=lambda d: (d.type is TaskType.CHAIN_SEARCH, d.id)):
            if draft.type is TaskType.CHAIN_SEARCH:
                new_tasks += await self._coalesce_chain_search(conn, draft, max_attempts)
            else:
                new_tasks += await _insert_task(conn, draft, max_attempts)
        return new_tasks

    async def _coalesce_chain_search(
        self, conn: DbConnection, draft: TaskDraft, max_attempts: int
    ) -> bool:
        """Add a chain search, or make sure the pending one will see this commit's results.

        If the insert adds nothing, a search is pending or this ID exists already. A pending search
        must not start until this transaction ends, or it could read the graph without these
        results. So it is locked, whatever its ID, which makes claimers skip it. The lock can come
        back empty because a claim moved the search out of pending between the two statements, or
        was holding it and has now committed. That search may have read the graph already, so this
        trigger needs a search of its own, and the insert is tried again.

        Only an ID that exists with no search pending is a plain duplicate of an earlier trigger.

        Bounded, because each pass can lose to a new claim. Running out rolls the whole commit back
        as a conflict, and the retry starts clean.
        """
        for _ in range(self._max_coalesce_attempts):
            if await _insert_task(conn, draft, max_attempts):
                return True
            if await conn.fetchval(_LOCK_PENDING_SEARCH, draft.run_id) is not None:
                return False
            if await conn.fetchval(_TASK_EXISTS, draft.id) is not None:
                return False
        raise SerializationConflictError(
            f"chain search in run {draft.run_id} kept moving during {self._max_coalesce_attempts}"
            " attempts to join or replace it"
        )
