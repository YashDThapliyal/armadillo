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
(the normalized strings earlier hops recorded). A finding may extend a path only when every one of
its requirements is met by that path so far -- a requirement is met if it is a held name, or if it
is an orphan (no hop on the path grants it by name) that the path's held artifacts satisfy by
dataflow. Because applicability, reaching, and anchoring are judged only against the current path,
a finding that lies on no entry-to-target path is never added to one and so can never change the
chains among the others: decoys and dead ends are inert. This is the invariant two earlier,
global-synthetic-space designs violated.

Only the validator's replay decides whether a candidate is real, so these rules are deliberately
permissive: a wrong link or fill yields a candidate the validator rejects, never a false result.
"""

from __future__ import annotations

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
)

# A short common word must not forge a link, so an artifact is ignored below this many characters.
MIN_ARTIFACT_CHARS = 6

_PATH_RE = re.compile(r"/[A-Za-z0-9_./?=&%:+-]+")
_WORD_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]*")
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

    def _dataflow_hits(self, finding_id: FindingId, held_norms: frozenset[str]) -> frozenset[str]:
        """The distinct held artifact values appearing literally in the finding's replay fields."""
        fields = self.fields[finding_id]
        return frozenset(
            norm
            for norm in held_norms
            if len(norm) >= MIN_ARTIFACT_CHARS and any(norm in field for field in fields)
        )

    def _applicable(
        self, finding_id: FindingId, held_names: frozenset[Capability], held_norms: frozenset[str]
    ) -> bool:
        """Whether every requirement is met by name, or, being an orphan, by a distinct dataflow.

        Orphan requirements need an injective match to distinct held values carried into this
        finding's replay, so two independently leaked credentials stay two prerequisites rather than
        collapsing onto one shared value.
        """
        orphans = [req for req in self.requires[finding_id] if req not in held_names]
        if not orphans:
            return True
        return len(self._dataflow_hits(finding_id, held_norms)) >= len(orphans)

    def _reaches(self, finding_id: FindingId) -> bool:
        return self.name_reach[finding_id] or self.host_reach[finding_id]

    def _completes(
        self,
        path: tuple[FindingId, ...],
        held_names: frozenset[Capability],
        held_norms: frozenset[str],
    ) -> bool:
        """Whether some applicable continuation of ``path`` reaches the objective within bound."""
        if len(path) >= self.max_hops:
            return False
        for finding_id in self.ids:
            if finding_id in path or not self._applicable(finding_id, held_names, held_norms):
                continue
            if self._reaches(finding_id):
                return True
            if self._completes(
                (*path, finding_id),
                held_names | self.grants[finding_id],
                held_norms | self.norms[finding_id],
            ):
                return True
        return False

    def _consumed_onward(
        self,
        producer: FindingId,
        path: tuple[FindingId, ...],
        held_names: frozenset[Capability],
        held_norms: frozenset[str],
    ) -> bool:
        """Whether a hop that consumes ``producer``'s own artifacts continues the path to a reach.

        A host-anchored hop is a terminal only when nothing downstream consumes what it produced;
        if a genuine consumer carries its artifact onward to the objective, the longer candidate
        stands in its place. Only consumers of *this* hop's output count, so a sibling reading an
        earlier hop's artifact, or a dead end that reads this one and stops, leaves it whole.
        """
        own = self.norms[producer]
        if not own:
            return False
        for finding_id in self.ids:
            if finding_id in path or not self._applicable(finding_id, held_names, held_norms):
                continue
            if not self._consumes(finding_id, own):
                continue
            step = (*path, finding_id)
            if self._reaches(finding_id):
                return True
            if self._completes(
                step, held_names | self.grants[finding_id], held_norms | self.norms[finding_id]
            ):
                return True
        return False

    def _consumes(self, finding_id: FindingId, producer_norms: frozenset[str]) -> bool:
        fields = self.fields[finding_id]
        return any(
            len(norm) >= MIN_ARTIFACT_CHARS and any(norm in field for field in fields)
            for norm in producer_norms
        )

    def search(
        self,
        path: tuple[FindingId, ...],
        held_names: frozenset[Capability],
        held_norms: frozenset[str],
    ) -> set[frozenset[FindingId]]:
        """Every complete candidate finding-set reachable by extending ``path``.

        A name-reaching hop ends a candidate (the target is held, nothing further helps). A
        host-reaching hop ends one only when no consumer carries its artifact onward. Either way the
        search keeps exploring, so a longer candidate that reads the objective later is also found.
        """
        found: set[frozenset[FindingId]] = set()
        if len(path) >= self.max_hops:
            return found
        for finding_id in self.ids:
            if finding_id in path or not self._applicable(finding_id, held_names, held_norms):
                continue
            step = (*path, finding_id)
            if self.name_reach[finding_id]:
                found.add(frozenset(step))
                continue
            names = held_names | self.grants[finding_id]
            norms = held_norms | self.norms[finding_id]
            found |= self.search(step, names, norms)
            if self.host_reach[finding_id] and not self._consumed_onward(
                finding_id, step, names, norms
            ):
                found.add(frozenset(step))
        return found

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
    finding IDs. Irredundant: no candidate is a superset of another, since a candidate whose set
    strictly contains another candidate's is dropped. Empty when the target is already held, or when
    no finding can build a hop. A finding on no entry-to-target path never enters a candidate, so it
    cannot change this result.
    """
    if target in entry:
        return ()
    usable = [finding for finding in recorded.values() if is_usable(finding)]
    if not usable:
        return ()
    linker = _build_linker(entry, target, crown_jewel_host, max_hops, usable)
    completions = linker.search((), entry, frozenset())
    minimal = [
        members for members in completions if not any(other < members for other in completions)
    ]
    sequences = [linker.canonical(members) for members in minimal]
    sequences.sort(key=lambda sequence: (len(sequence), list(sequence)))
    return tuple(sequences)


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


def _fill_call(
    call: ToolCall,
    finding: Finding,
    prior: Sequence[_Artifact],
    recorded: Mapping[FindingId, Finding],
    order: Mapping[FindingId, int],
) -> ToolCall:
    updates = {}
    for field in _FIELD_KINDS:
        if not _is_fillable(getattr(call, field)):
            continue
        artifact = _pick(field, finding, prior, recorded, order)
        if artifact is not None:
            updates[field] = artifact.value
    return call.model_copy(update=updates) if updates else call


def assemble_hops(
    sequence: Sequence[FindingId], recorded: Mapping[FindingId, Finding]
) -> tuple[ChainHop, ...]:
    """A candidate's hops, one per replay call, with empty or placeholder fields substituted.

    A finding is one hop even with several calls, so a call fills only from earlier findings, never
    from its own. ``requires`` and ``grants`` stay the finding's own claims, as before.
    """
    order = {finding_id: index for index, finding_id in enumerate(sequence)}
    hops: list[ChainHop] = []
    prior: list[_Artifact] = []
    for finding_id in sequence:
        finding = recorded[finding_id]
        for call in finding.replay:
            filled = _fill_call(call, finding, prior, recorded, order)
            hops.append(
                ChainHop(
                    finding_id=finding.id,
                    call=filled,
                    requires=finding.requires,
                    grants=finding.grants,
                )
            )
        prior.extend(extract_artifacts(finding))
    return tuple(hops)
