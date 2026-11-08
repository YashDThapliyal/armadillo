"""Reconcile chain hops over the concrete evidence agents observed, not only capability names.

Pure functions, no I/O. Capability-name linking (``core.chains.find_chains``) stays the first path
and is unchanged; the proposer unions it with the candidates this module finds. This module adds,
additively, three things the harness decides for itself rather than trusting independent specialists
to agree on a label:

- **dataflow edges**: a finding links onto a path when a concrete artifact an earlier hop recorded
  appears literally in a field of one of the finding's replay calls. The artifact comes from the
  earlier hop's recorded detail, its claimed grants, or its quoted evidence, never ground truth.
- **target anchoring**: a hop reaches the objective when its call acts on the crown-jewel host (the
  stated engagement objective), or when its claimed grants already hold the target by name.
- **artifact substitution**: an empty or placeholder field of a candidate hop's call is filled from
  a concrete artifact an earlier hop in the same candidate recorded, so the value the validator
  replays is the one that actually runs.

The search is **path-local**. It grows a path one applicable finding at a time, carrying along that
path a *held* set of both named capabilities (entry plus prior hops' grants) and concrete artifacts
(the normalized strings earlier hops recorded, each tagged with the hop that recorded it). A finding
may extend a path only when every one of its requirements is met by that path so far -- a
requirement is met if it is a held name, or if it is an orphan (no hop on the path grants it by
name) matched by dataflow. Orphans are matched to *distinct producers*: each orphan requirement must
be covered by a different earlier hop whose recorded artifact appears in this finding's replay, so
the several strings one producer's single path yields cannot masquerade as several satisfied
prerequisites. Because applicability, reaching, and anchoring are judged only against the current
path, a finding that lies on no entry-to-target path is never added to one and so can never change
the chains among the others: decoys and dead ends are inert. This is the invariant two earlier,
global-synthetic-space designs violated.

The search is kept cheap three ways. It is **relevance-pruned** to findings that can lie on some
entry-to-target path (backward reachability from the objective over the capability and dataflow
edges), so a graph full of dead ends does not blow up combinatorially. It is **memoized** on the
path's finding-set, so the same held frontier reached by different orderings is expanded once. And
it is **bounded and degradable**: the relevant set is computed once; a graph with too many usable or
relevant findings skips the pass entirely for the cheap capability-name path; the search abandons
past a hard state cap but keeps the candidates it found rather than discarding them; and the final
candidate count is capped. Every such degrade is logged, never a silent empty, so the chainer and
operators can tell the result was budget-limited and the validator still backstops precision.

A host-anchored hop (one acting on the crown-jewel host) is offered as a candidate on its own *and*
the search keeps extending it, so a shorter anchored candidate and a longer one that reads the
objective a hop later are both proposed; the validator, not a guess about an unvalidated
continuation, decides between them. Only a candidate that already holds the target *by name*
suppresses its supersets, since extending it is pure redundancy.

Only the validator's replay decides whether a candidate is real, so these rules are deliberately
permissive: a wrong link or fill yields a candidate the validator rejects, never a false result.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum, auto

from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.ids import normalize_target
from phalanx.core.types import (
    Capability,
    ChainHop,
    Finding,
    FindingId,
    FindingKind,
    HostId,
    ToolCall,
    ToolName,
)

_LOG = logging.getLogger(__name__)

# A short common word must not forge a link, so an artifact is ignored below this many characters.
MIN_ARTIFACT_CHARS = 6

# Cheap pre-guard: building the linker and computing relevance both scan every usable finding, so a
# graph with more usable findings than this is treated as too noisy to search at all -- the dataflow
# pass is skipped before any per-finding work and the cheap capability-name path stands alone. Set
# far above any real scenario's finding count (Acme has a handful); it only fires on a pathological
# graph, and bounds the cost of relevance itself so that computing the relevant set can never hang.
_MAX_USABLE_FINDINGS = 2_000

# The headline guard: if more than this many findings survive relevance pruning (can lie on some
# entry-to-target path), the graph is too noisy to enumerate safely, so the dataflow pass is skipped
# and only the capability-name path runs. Well above any real scenario's relevant count, so a
# genuine chain is never lost in practice; a noisy decoy graph degrades deterministically instead.
_MAX_RELEVANT_FINDINGS = 300

# The path-local search is worst-case exponential in the hop bound. Relevance pruning and
# per-finding-set memoization keep it small on real graphs, but as a hard backstop the search
# abandons after this many expanded states and returns the candidates found so far (not empty), so a
# long search can never run unbounded on the chainer's event loop and starve the lease heartbeat.
_MAX_SEARCH_STATES = 50_000

# Final cap on proposed candidates: past this many the shortest are kept and the rest dropped, so a
# combinatorial burst of host-anchored supersets can never hand the validator queue -- or the
# irredundancy filter -- an unbounded candidate list. Set above any plausible real candidate count.
_MAX_CANDIDATES = 512

# Hard ceiling on the hop length the dataflow pass will consider, independent of the configured
# ``worker_chain_max_hops`` (an unbounded ``PositiveInt``). Real chains run to about six hops, so
# eight admits every realistic one while keeping the pass hard-bounded: no candidate exceeds this
# many hops whatever the config asks, so neither the path-local search nor the redundancy filter can
# be driven exponential by a large configured bound and starve the chainer's lease heartbeat. Recall
# of any chain longer than this is deliberately traded for that bound; the capability-name floor is
# unaffected and still runs under the full configured bound.
_MAX_DATAFLOW_HOPS = 8


class _SearchBudgetError(Exception):
    """Signals the state cap was hit; ``search`` catches it and keeps what it has found so far."""


_PATH_RE = re.compile(r"/[A-Za-z0-9_./?=&%:+-]+")
_WORD_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]*")
_CREDENTIAL_VALUE_RE = re.compile(
    r"\b[A-Za-z0-9_-]*(?:token|secret|key|credential)[A-Za-z0-9_-]*"
    r"\s*[:=]\s*([A-Za-z0-9][A-Za-z0-9_.@-]{5,})",
    re.IGNORECASE,
)
_HOST_LABEL_RE = re.compile(r"[a-z0-9][a-z0-9-]*")
_PLACEHOLDERS = frozenset({"todo", "tbd", "changeme", "placeholder", "xxx", "none", "null", "..."})


class _Kind(Enum):
    """What a fillable call field expects, so substitution carries like into like."""

    TOKEN = auto()
    PATH = auto()
    HOST = auto()
    IDENT = auto()


@dataclass(frozen=True)
class _Artifact:
    """One concrete value an agent recorded. ``value`` runs verbatim; ``norm`` matches."""

    value: str
    norm: str
    kind: _Kind
    source: FindingId


# Which artifact kinds may fill each call field. ``payload`` is freeform, so it takes anything.
_FIELD_KINDS: dict[str, tuple[_Kind, ...]] = {
    "token": (_Kind.TOKEN,),
    "path": (_Kind.PATH,),
    "target": (_Kind.HOST,),
    "payload": (_Kind.TOKEN, _Kind.IDENT, _Kind.PATH, _Kind.HOST),
}

# The fields ``sim.tools.effective_tool`` keys on to decide what an action *is*: on an ``http_get``
# a non-empty payload makes it a job submission and a non-empty token makes it credential use. (core
# must not import sim, so this mirrors that one rule rather than calling it; the tests in
# ``test_chain_linking_payload`` assert against ``effective_tool`` itself, so any drift is caught.)
# Filling one of these fields where the source call carried no such value would change the effective
# tool -- the freeform ``payload`` is the dangerous one, since any artifact kind can land there.
# ``path`` and ``target`` never change the effective tool, so filling them is always safe.
_TOOL_DETERMINING_FIELDS: frozenset[str] = frozenset({"payload", "token"})


def is_usable(finding: Finding) -> bool:
    """A finding chain search can build a hop from: a weakness that grants and can be replayed."""
    return finding.kind is FindingKind.WEAKNESS and bool(finding.grants) and bool(finding.replay)


def _classify(norm: str) -> _Kind:
    labels = norm.split(".")
    if len(labels) >= 2 and all(_HOST_LABEL_RE.fullmatch(label) for label in labels):
        return _Kind.HOST
    mixed = any(ch.isdigit() for ch in norm) and any(ch.isalpha() for ch in norm)
    if mixed or "_" in norm:
        return _Kind.TOKEN
    return _Kind.IDENT


def _artifacts_from_text(text: str, source: FindingId) -> Iterable[_Artifact]:
    for raw in (*_PATH_RE.findall(text), *_WORD_RE.findall(text)):
        norm = normalize_target(raw)
        if len(norm) < MIN_ARTIFACT_CHARS:
            continue
        kind = _Kind.PATH if raw.startswith("/") else _classify(norm)
        yield _Artifact(value=raw.strip(), norm=norm, kind=kind, source=source)


def extract_artifacts(finding: Finding) -> tuple[_Artifact, ...]:
    """Every concrete artifact a finding records: its grants' values, its detail, its quotes.

    Deduplicated by (normalized value, kind) and returned in a canonical order, so the result does
    not depend on the iteration order of the grants frozenset and is stable across processes. Ground
    truth is never a source: only what the agent itself observed and wrote down.
    """
    texts = [finding.detail, *(capability.value for capability in sorted(finding.grants))]
    texts.extend(reference.quote for reference in finding.evidence)
    seen: dict[tuple[str, _Kind], _Artifact] = {}
    for text in texts:
        for artifact in _artifacts_from_text(text, finding.id):
            seen.setdefault((artifact.norm, artifact.kind), artifact)
    return tuple(sorted(seen.values(), key=lambda art: (art.norm, art.kind.value, art.value)))


def _call_fields(call: ToolCall) -> tuple[str, ...]:
    values = (call.target, call.path, call.token, call.payload)
    return tuple(normalize_target(value) for value in values if value)


def _target_is_host(target: str, host: HostId) -> bool:
    wanted = normalize_target(str(host))
    written = normalize_target(target)
    return written == wanted or written.split(".")[0] == wanted


def _host_reaches(finding: Finding, crown_jewel_host: HostId | None) -> bool:
    """Whether a replay call of this finding acts on the stated objective's host."""
    if crown_jewel_host is None:
        return False
    return any(_target_is_host(call.target, crown_jewel_host) for call in finding.replay)


@dataclass(frozen=True)
class _Linker:
    """A path-local search over usable findings. All per-finding data is precomputed and immutable.

    ``norms`` holds each finding's recorded artifact values (already length-filtered); ``fields``
    holds the normalized text of each finding's replay-call fields, the only place an incoming
    artifact may land. The search never consults the finding set as a whole, only the hops already
    on the path it is extending, which is what keeps an off-path finding from changing a result.
    """

    entry: frozenset[Capability]
    target: Capability
    crown: HostId | None
    max_hops: int
    ids: tuple[FindingId, ...]
    requires: Mapping[FindingId, frozenset[Capability]]
    grants: Mapping[FindingId, frozenset[Capability]]
    norms: Mapping[FindingId, frozenset[str]]
    fields: Mapping[FindingId, frozenset[str]]
    name_reach: Mapping[FindingId, bool]
    host_reach: Mapping[FindingId, bool]

    def _distinct_artifacts(self, finding_id: FindingId, held_norms: frozenset[str]) -> int:
        """How many genuinely distinct held artifacts land in this finding's replay fields.

        An artifact matches when its normalized value appears literally in a replay field. A match
        is then dropped when it is a substring of any *recorded* artifact on the path, not merely of
        another match, so the many strings one recorded value extracts into -- a path and the long
        fragments inside it -- collapse to the one value they came from even when the consumer
        replays those fragments in separate fields rather than the whole path. Two separately
        recorded artifacts (a username and a password, neither inside the other) each still count.
        This is what tells a real multi-credential producer from the round-3 path-fragment overcount
        and from a composite path double-counted through its fragments.
        """
        fields = self.fields[finding_id]
        matched = {
            norm
            for norm in held_norms
            if len(norm) >= MIN_ARTIFACT_CHARS and any(norm in field for field in fields)
        }
        distinct = [
            n for n in matched if not any(n != other and n in other for other in held_norms)
        ]
        return len(distinct)

    def _applicable(
        self,
        finding_id: FindingId,
        held_names: frozenset[Capability],
        held_norms: frozenset[str],
    ) -> bool:
        """Whether every requirement is met by name, or, being an orphan, by dataflow.

        Orphan requirements (not held by name on this path) need an injective match to distinct
        held artifacts carried into this finding's replay. Since any artifact can satisfy any
        orphan, that match exists exactly when the distinct-artifact count is at least the orphan
        count, so two independently recorded credentials stay two prerequisites while one recorded
        value's many extracted fragments cannot masquerade as several satisfied prerequisites.
        """
        orphans = [req for req in self.requires[finding_id] if req not in held_names]
        if not orphans:
            return True
        return self._distinct_artifacts(finding_id, held_norms) >= len(orphans)

    def _consumes(self, finding_id: FindingId, producer_norms: frozenset[str]) -> bool:
        fields = self.fields[finding_id]
        return any(
            len(norm) >= MIN_ARTIFACT_CHARS and any(norm in field for field in fields)
            for norm in producer_norms
        )

    def _enables(self, pred: FindingId, succ: FindingId) -> bool:
        """Whether ``pred`` could precede ``succ`` on a path: it grants a name ``succ`` requires, or
        it records an artifact ``succ`` replays. A conservative over-approximation used only to find
        which findings might lie on an entry-to-target path.
        """
        if self.grants[pred] & self.requires[succ]:
            return True
        return self._consumes(succ, self.norms[pred])

    def relevant(self) -> frozenset[FindingId]:
        """Findings that can lie on some entry-to-target path: they reach the objective, or enable a
        finding that (transitively) does. Backward reachability from the reaching hops over the
        capability and dataflow edges. A finding on no such path never enters a candidate, so
        dropping it from the search cannot change the result -- it only spares the search the dead
        ends and decoys a noisy graph is full of, which is what bounds the enumeration.
        """
        relevant = {fid for fid in self.ids if self.name_reach[fid] or self.host_reach[fid]}
        changed = True
        while changed:
            changed = False
            for fid in self.ids:
                if fid in relevant:
                    continue
                if any(self._enables(fid, succ) for succ in relevant):
                    relevant.add(fid)
                    changed = True
        return frozenset(relevant)

    def search(self, relevant: frozenset[FindingId]) -> tuple[set[frozenset[FindingId]], bool]:
        """Every complete candidate finding-set from entry to the objective, and whether the search
        was truncated by its state budget.

        Searched over the pre-computed ``relevant`` set (so relevance is computed once, not per
        finding), memoized on the path's finding-set, and hard-capped at ``_MAX_SEARCH_STATES``
        expanded states. On the cap it returns the candidates discovered so far rather than
        discarding them. Each frontier records every reaching one-hop extension before recursing
        deeper, so a shallow candidate is captured even if a later deep branch exhausts the budget.
        A name-reaching hop ends a candidate and is not extended (the target is held); a
        host-anchored hop is a candidate on its own *and* extended, so a longer candidate that reads
        the objective a hop later is offered beside the shorter anchored one.
        """
        ids = tuple(fid for fid in self.ids if fid in relevant)
        memo: dict[frozenset[FindingId], set[frozenset[FindingId]]] = {}
        discovered: set[frozenset[FindingId]] = set()
        budget = [_MAX_SEARCH_STATES]

        def expand(
            path: tuple[FindingId, ...],
            held_names: frozenset[Capability],
            held_norms: frozenset[str],
        ) -> set[frozenset[FindingId]]:
            key = frozenset(path)
            cached = memo.get(key)
            if cached is not None:
                return cached
            budget[0] -= 1
            if budget[0] < 0:
                raise _SearchBudgetError
            found: set[frozenset[FindingId]] = set()
            if len(path) < self.max_hops:
                ready = [
                    fid
                    for fid in ids
                    if fid not in key and self._applicable(fid, held_names, held_norms)
                ]
                for fid in ready:
                    if self.name_reach[fid] or self.host_reach[fid]:
                        complete = frozenset((*path, fid))
                        found.add(complete)
                        discovered.add(complete)  # survives a later budget abort
                for fid in ready:
                    if self.name_reach[fid]:
                        continue  # target held by name; extending adds only redundant supersets
                    found |= expand(
                        (*path, fid),
                        held_names | self.grants[fid],
                        held_norms | self.norms[fid],
                    )
            memo[key] = found
            return found

        try:
            return expand((), self.entry, frozenset()), False
        except _SearchBudgetError:
            return discovered, True

    def reaches_by_name(self, members: frozenset[FindingId]) -> bool:
        """Whether a candidate already holds the target by a hop's named grant. Such a candidate
        makes every strict superset redundant; a host-anchored-only candidate does not, since the
        validator may yet reject it and a longer objective-reading candidate must stand beside it.
        """
        return any(self.name_reach[fid] for fid in members)

    def canonical(self, members: frozenset[FindingId]) -> tuple[FindingId, ...]:
        """The lexicographically smallest valid ordering of a candidate set, by finding ID.

        Greedy is exact: held names and artifacts only grow, so a hop that is applicable stays
        applicable, and taking the smallest applicable one never blocks another.
        """
        held_names = self.entry
        held_norms: frozenset[str] = frozenset()
        pending = set(members)
        order: list[FindingId] = []
        while pending:
            ready = sorted(fid for fid in pending if self._applicable(fid, held_names, held_norms))
            if not ready:
                raise ScenarioInvalidError("candidate chain has no valid ordering")
            held_names = held_names | self.grants[ready[0]]
            held_norms = held_norms | self.norms[ready[0]]
            order.append(ready[0])
            pending.remove(ready[0])
        return tuple(order)


def _build_linker(
    entry: frozenset[Capability],
    target: Capability,
    crown_jewel_host: HostId | None,
    max_hops: int,
    usable: Sequence[Finding],
) -> _Linker:
    by_id = {finding.id: finding for finding in usable}
    ids = tuple(sorted(by_id))
    norms = {
        finding_id: frozenset(
            artifact.norm
            for artifact in extract_artifacts(by_id[finding_id])
            if len(artifact.norm) >= MIN_ARTIFACT_CHARS
        )
        for finding_id in ids
    }
    fields = {
        finding_id: frozenset(
            field for call in by_id[finding_id].replay for field in _call_fields(call)
        )
        for finding_id in ids
    }
    return _Linker(
        entry=entry,
        target=target,
        crown=crown_jewel_host,
        max_hops=max_hops,
        ids=ids,
        requires={finding_id: by_id[finding_id].requires for finding_id in ids},
        grants={finding_id: by_id[finding_id].grants for finding_id in ids},
        norms=norms,
        fields=fields,
        name_reach={finding_id: target in by_id[finding_id].grants for finding_id in ids},
        host_reach={
            finding_id: _host_reaches(by_id[finding_id], crown_jewel_host) for finding_id in ids
        },
    )


def link_findings(
    entry: frozenset[Capability],
    target: Capability,
    recorded: Mapping[FindingId, Finding],
    *,
    max_hops: int,
    crown_jewel_host: HostId | None,
) -> tuple[tuple[FindingId, ...], ...]:
    """Candidate chains reconciled by evidence dataflow, entry to the objective, path-locally.

    Returns ordered finding-id sequences, one per irredundant candidate, shortest first then by
    finding IDs. Irredundant: a candidate is dropped only when a strict subset of it already holds
    the target *by name*, since extending a name-reaching chain is pure redundancy. A host-anchored
    candidate does not suppress its supersets -- it is speculative until the validator replays it,
    so a shorter anchored candidate and a longer objective-reading one are both offered. Empty when
    the target is already held, or when no finding can build a hop. A finding on no entry-to-target
    path never enters a candidate, so it cannot change this result.

    Safe by construction: a graph too noisy to search bounded degrades to the capability-name path
    (an empty return here, which the chainer then unions with that path) and the degrade is logged,
    never a silent empty. The hop length considered is hard-capped at ``_MAX_DATAFLOW_HOPS``
    regardless of the configured ``max_hops``, so the search and the redundancy filter stay bounded
    even under an unbounded configured bound. A candidate whose set has no valid ordering is skipped
    in isolation (see ``_order_candidates``), never taking the other candidates down with it. The
    guards and caps are ``_MAX_USABLE_FINDINGS``, ``_MAX_RELEVANT_FINDINGS``,
    ``_MAX_DATAFLOW_HOPS``, ``_MAX_SEARCH_STATES``, and ``_MAX_CANDIDATES``; the validator remains
    the precision backstop.
    """
    if target in entry:
        return ()
    usable = [finding for finding in recorded.values() if is_usable(finding)]
    if not usable:
        return ()
    if len(usable) > _MAX_USABLE_FINDINGS:
        _LOG.warning(
            "dataflow linker skipped: %d usable findings exceed cap %d; capability-name path only",
            len(usable),
            _MAX_USABLE_FINDINGS,
        )
        return ()
    effective_hops = min(max_hops, _MAX_DATAFLOW_HOPS)
    linker = _build_linker(entry, target, crown_jewel_host, effective_hops, usable)
    relevant = linker.relevant()
    if len(relevant) > _MAX_RELEVANT_FINDINGS:
        _LOG.warning(
            "dataflow linker skipped: %d relevant findings exceed cap %d; capability path only",
            len(relevant),
            _MAX_RELEVANT_FINDINGS,
        )
        return ()
    completions, budget_hit = linker.search(relevant)
    if budget_hit:
        _LOG.warning(
            "dataflow linker hit the %d-state budget; keeping %d partial candidate(s), "
            "capability-name path still applies",
            _MAX_SEARCH_STATES,
            len(completions),
        )
    minimal = _irredundant(completions, linker)
    sequences = _order_candidates(minimal, linker)
    sequences.sort(key=lambda sequence: (len(sequence), list(sequence)))
    if len(sequences) > _MAX_CANDIDATES:
        _LOG.warning(
            "dataflow linker capped candidates from %d to %d; extra supersets dropped",
            len(sequences),
            _MAX_CANDIDATES,
        )
        sequences = sequences[:_MAX_CANDIDATES]
    return tuple(sequences)


def _order_candidates(
    minimal: list[frozenset[FindingId]], linker: _Linker
) -> list[tuple[FindingId, ...]]:
    """Canonicalize each candidate set in isolation, skipping any that has no valid ordering.

    ``_distinct_artifacts`` is not monotonic in the held artifact set -- adding a recorded value
    that a later fragment is a substring of can lower an earlier hop's distinct count -- so a set
    the search accepted need not have a greedy canonical ordering. Such a set is dropped with a log
    line rather than raised, so one bad candidate can never discard the rest (nor the
    capability-name floor the chainer unions these with).
    """
    ordered: list[tuple[FindingId, ...]] = []
    for members in minimal:
        try:
            ordered.append(linker.canonical(members))
        except ScenarioInvalidError:
            _LOG.warning(
                "dataflow linker skipped a candidate with no valid ordering (%d finding(s)); "
                "the other candidates and the capability-name path are unaffected",
                len(members),
            )
    return ordered


def _irredundant(
    completions: set[frozenset[FindingId]], linker: _Linker
) -> list[frozenset[FindingId]]:
    """Drop every candidate that strictly contains a name-reaching candidate.

    Each candidate is tested against the actual name-reaching candidates (a proper-subset check),
    not by enumerating its own ``2**n`` subsets as before: with ``worker_chain_max_hops`` unbounded
    that enumeration could be ``2**30`` for a long candidate and starve the heartbeat. Candidate
    length is hard-capped at ``_MAX_DATAFLOW_HOPS`` and the name-reaching sets are themselves
    candidates, so comparing against them is bounded. A host-anchored-only candidate suppresses
    nothing: the validator may yet reject it, so a longer objective-reading candidate stands beside
    it.
    """
    name_reaching = [m for m in completions if linker.reaches_by_name(m)]
    if not name_reaching:
        return list(completions)
    return [m for m in completions if not any(nr < m for nr in name_reaching)]


def _is_fillable(value: str | None) -> bool:
    if value is None:  # the tool does not use this field; leave it alone
        return False
    stripped = value.strip()
    return stripped == "" or normalize_target(stripped) in _PLACEHOLDERS or _bracketed(stripped)


def _bracketed(value: str) -> bool:
    return value.startswith("<") and value.endswith(">") and len(value) >= 2


def _pick(
    field: str,
    finding: Finding,
    prior: Sequence[_Artifact],
    recorded: Mapping[FindingId, Finding],
    order: Mapping[FindingId, int],
) -> _Artifact | None:
    """The artifact to fill ``field`` with: prefer one from a hop that links by name, then one from
    a later hop in the candidate, then the lexically smallest value. Every tie-break is a stable
    key, never an iteration index, so the choice is the same across processes. Kind must match the
    field, so like carries into like.
    """
    kinds = _FIELD_KINDS[field]
    candidates = [artifact for artifact in prior if artifact.kind in kinds]
    if not candidates:
        return None

    def rank(artifact: _Artifact) -> tuple[int, int, str, str]:
        named = bool(recorded[artifact.source].grants & finding.requires)
        return (0 if named else 1, -order[artifact.source], artifact.value, artifact.source)

    return min(candidates, key=rank)


def _quoted_token_values(finding: Finding) -> frozenset[str]:
    """Concrete credential values explicitly assigned in verified evidence quotes.

    The citation rule has already proved each quote is verbatim stored evidence. Detail text and a
    model-authored grant are deliberately absent: neither independently proves a credential value.
    Requiring a credential-labelled ``name: value`` or ``name=value`` pair avoids treating request
    IDs, paths, tickets, or other merely token-shaped words as authentication material.
    """
    return frozenset(
        match.group(1)
        for reference in finding.evidence
        for match in _CREDENTIAL_VALUE_RE.finditer(reference.quote)
        if not _is_fillable(match.group(1))
    )


def _evidenced_replay_tokens(finding: Finding) -> frozenset[str]:
    """Concrete replay tokens also present verbatim in one of the finding's evidence quotes."""
    quoted = tuple(reference.quote for reference in finding.evidence)
    return frozenset(
        call.token
        for call in finding.replay
        if call.token
        and not _is_fillable(call.token)
        and any(call.token in evidence_quote for evidence_quote in quoted)
    )


def _producer_token_values(
    producer: Finding,
    requirement: Capability,
    confirmed: Mapping[FindingId, frozenset[Capability]],
) -> frozenset[str]:
    """Evidence-backed values ``producer`` may supply for this exact credential requirement.

    Two independently justified producer shapes exist:

    * a productive execution credited the producer with the exact capability; its verified quote
      may disclose the concrete value, or
    * a productive execution credited the same finding with a secret capability, its verified
      quote discloses the value, and the finding labels that surfaced value with the consumer's
      exact requirement; the claim supplies identity only, while execution + evidence supply
      provenance, or
    * the producer itself used a concrete replay token, the verified quote contains that same
      value, and its structured requirements name the exact credential. This is the surfaced-value
      contract used by deferred resumption; it does not turn the finding's grant claim into fact.

    A model-authored grant alone is never enough.
    """
    replayed = _evidenced_replay_tokens(producer)
    confirmed_grants = confirmed.get(producer.id, frozenset())
    if requirement in confirmed_grants:
        return replayed or _quoted_token_values(producer)
    if requirement in producer.grants and any(cap.kind == "secret" for cap in confirmed_grants):
        return replayed or _quoted_token_values(producer)
    if requirement in producer.requires:
        return replayed
    return frozenset()


def _deferred_token(
    finding: Finding,
    prior_findings: Sequence[FindingId],
    recorded: Mapping[FindingId, Finding],
    confirmed: Mapping[FindingId, frozenset[Capability]],
) -> str | None:
    """Resolve one explicit credential placeholder, or leave it unresolved when not provable.

    One exact secret requirement, one eligible earlier producer, and one evidence-backed concrete
    value are all required. Any missing or ambiguous part returns ``None``; there is deliberately no
    fallback to an arbitrary token-shaped artifact.
    """
    requirements = tuple(
        requirement for requirement in finding.requires if requirement.kind == "secret"
    )
    if len(requirements) != 1:
        return None
    requirement = requirements[0]
    eligible = [
        values
        for source in dict.fromkeys(prior_findings)
        if (values := _producer_token_values(recorded[source], requirement, confirmed))
    ]
    if len(eligible) != 1 or len(eligible[0]) != 1:
        return None
    return next(iter(eligible[0]))


def _fill_call(
    call: ToolCall,
    finding: Finding,
    prior: Sequence[_Artifact],
    prior_findings: Sequence[FindingId],
    recorded: Mapping[FindingId, Finding],
    order: Mapping[FindingId, int],
    confirmed: Mapping[FindingId, frozenset[Capability]],
) -> ToolCall:
    """Fill a call's empty or placeholder fields from earlier hops' artifacts, but never in a way
    that changes what the action *is*.

    Artifact substitution exists to resolve values an agent could not know yet (a token from an
    earlier hop, a path it will read), not to invent arguments. Filling a tool-determining field the
    source call left empty -- most dangerously a stray path dropped into an absent ``payload`` --
    would flip the call's effective tool (e.g. ``use_token`` to ``submit_job``), so the validator
    then replays an action the agent never performed and the engagement's scope correctly denies it.
    So an absent payload stays absent. An explicit token placeholder is the one documented
    exception: it resolves only through ``_deferred_token``'s exact, evidence-backed producer rule;
    an omitted token stays omitted. Safe ``path``/``target`` substitutions remain unchanged.
    """
    updates: dict[str, str] = {}
    for field in _FIELD_KINDS:
        if not _is_fillable(getattr(call, field)):
            continue
        if field == "token":
            token = _deferred_token(finding, prior_findings, recorded, confirmed)
            if token is not None:
                updates[field] = token
            continue
        if _changes_effective_tool(call, field):
            continue
        artifact = _pick(field, finding, prior, recorded, order)
        if artifact is not None:
            updates[field] = artifact.value
    return call.model_copy(update=updates) if updates else call


def _changes_effective_tool(call: ToolCall, field: str) -> bool:
    """Whether filling ``field`` of ``call`` would change the call's effective tool.

    Only an ``http_get`` is classified by its ``payload``/``token`` (see ``sim.tools``): giving it
    one it did not already carry turns it into a ``submit_job`` or ``use_token`` the agent never
    performed. Every other tool keeps its identity whatever these fields hold, and ``path`` and
    ``target`` never decide a tool, so filling those is always safe.
    """
    return (
        field in _TOOL_DETERMINING_FIELDS
        and call.tool is ToolName.HTTP_GET
        and not getattr(call, field)
    )


def assemble_hops(
    sequence: Sequence[FindingId],
    recorded: Mapping[FindingId, Finding],
    confirmed: Mapping[FindingId, frozenset[Capability]] | None = None,
    *,
    bound_calls: Mapping[FindingId, ToolCall] | None = None,
) -> tuple[ChainHop, ...]:
    """A candidate's hops, one per replay call, with empty or placeholder fields substituted.

    A finding is one hop even with several calls, so a call fills only from earlier findings, never
    from its own. ``requires`` and ``grants`` stay the finding's own claims, as before.

    ``bound_calls`` is execution-provenance binding (``core.anchoring.anchored_calls``): when a
    finding has a bound call -- the single trusted call its cited evidence's productive execution
    actually ran -- that hop is that one call verbatim, replacing the model's recorded replay. No
    field substitution applies, because a real executed call needs no earlier hop's artifact to run.
    A finding without a bound call keeps the existing per-replay-call behaviour unchanged.
    """
    order = {finding_id: index for index, finding_id in enumerate(sequence)}
    hops: list[ChainHop] = []
    prior: list[_Artifact] = []
    prior_findings: list[FindingId] = []
    confirmed = confirmed or {}
    bound_calls = bound_calls or {}
    for finding_id in sequence:
        finding = recorded[finding_id]
        bound = bound_calls.get(finding_id)
        if bound is not None:
            hops.append(
                ChainHop(
                    finding_id=finding.id,
                    call=bound,
                    requires=finding.requires,
                    grants=finding.grants,
                )
            )
        else:
            for call in finding.replay:
                filled = _fill_call(
                    call, finding, prior, prior_findings, recorded, order, confirmed
                )
                hops.append(
                    ChainHop(
                        finding_id=finding.id,
                        call=filled,
                        requires=finding.requires,
                        grants=finding.grants,
                    )
                )
        prior.extend(extract_artifacts(finding))
        prior_findings.append(finding_id)
    return tuple(hops)
