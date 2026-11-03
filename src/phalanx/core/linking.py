"""Reconcile chain hops over the concrete evidence agents observed, not only capability names.

Pure functions, no I/O. Capability-name linking (``core.chains.find_chains``) stays the first path
and is unchanged. This module adds, additively, three things the harness decides for itself rather
than trusting independent specialists to agree on a label:

- **dataflow edges**: finding ``A`` links to ``B`` when a concrete artifact ``A`` recorded appears
  literally in a field of one of ``B``'s replay calls. The artifact comes from ``A``'s recorded
  detail, its claimed grants, or its quoted evidence, never from ground truth.
- **target anchoring**: a hop reaches the objective when its call acts on the crown-jewel host (the
  stated engagement objective), or when its claimed grants already hold the target as before.
- **artifact substitution**: an empty or placeholder field of a candidate hop's call is filled from
  a concrete artifact an earlier hop in the same candidate recorded, so the value the validator
  replays is the one that actually runs.

The whole search is expressed over a private synthetic capability space and handed to
``find_chains``, so it inherits that function's guarantees: irredundant candidates, a deterministic
order, the max-hops bound, and no looping. Only the validator's replay decides whether a candidate
is real, so these rules are deliberately permissive: a wrong link or fill yields a candidate the
validator rejects, never a false result.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum, auto

from phalanx.core.chains import find_chains
from phalanx.core.ids import normalize_target
from phalanx.core.types import (
    Capability,
    ChainHop,
    Finding,
    FindingId,
    FindingKind,
    HostId,
    ToolCall,
    Weakness,
    WeaknessId,
)

# A short common word must not forge a link, so an artifact is ignored below this many characters.
MIN_ARTIFACT_CHARS = 6

# A private capability, used only to drive ``find_chains`` and never surfaced to anyone: a finding
# that anchors grants it, and it is the search target, so anchoring never touches real names.
_FLOW_TARGET = Capability("flow:target")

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

    Deduplicated by (normalized value, kind). Ground truth is never a source: only what the agent
    itself observed and wrote down.
    """
    texts = [finding.detail, *(capability.value for capability in finding.grants)]
    texts.extend(reference.quote for reference in finding.evidence)
    seen: dict[tuple[str, _Kind], _Artifact] = {}
    for text in texts:
        for artifact in _artifacts_from_text(text, finding.id):
            seen.setdefault((artifact.norm, artifact.kind), artifact)
    return tuple(seen.values())


def _call_fields(call: ToolCall) -> tuple[str, ...]:
    values = (call.target, call.path, call.token, call.payload)
    return tuple(normalize_target(value) for value in values if value)


def _dataflow_edge(producer: tuple[_Artifact, ...], consumer: Finding) -> bool:
    """Whether an artifact the producer recorded appears literally in a consumer replay field."""
    if not producer or not consumer.replay:
        return False
    fields = tuple(field for call in consumer.replay for field in _call_fields(call))
    return any(
        artifact.norm in field
        for artifact in producer
        for field in fields
        if len(artifact.norm) >= MIN_ARTIFACT_CHARS
    )


def _target_is_host(target: str, host: HostId) -> bool:
    wanted = normalize_target(str(host))
    written = normalize_target(target)
    return written == wanted or written.split(".")[0] == wanted


def _anchors(finding: Finding, crown_jewel_host: HostId | None, target: Capability) -> bool:
    """Whether this hop reaches the objective: it acts on the crown jewel, or claims the target."""
    if target in finding.grants:
        return True
    if crown_jewel_host is None:
        return False
    return any(_target_is_host(call.target, crown_jewel_host) for call in finding.replay)


def _synthetic(
    finding: Finding,
    granted_by_name: frozenset[Capability],
    successors: Iterable[FindingId],
    anchor: bool,
) -> Weakness:
    """A finding as a weakness in the synthetic space that ``find_chains`` searches.

    Real capabilities are kept, so ``find_chains`` still enforces every requirement another finding
    grants by name, conjunction and all. Only a requirement that *no* finding grants by name (and
    that entry lacks) is dropped and replaced by ``need:<id>``: an orphan the agents named
    differently, which a dataflow predecessor supplies. A finding whose call reaches the objective
    also grants ``flow:target``, the sole search target, so anchoring does not touch real names.
    """
    orphan = bool(finding.requires - granted_by_name)
    requires = set(finding.requires & granted_by_name)
    if orphan:
        requires.add(_need(finding.id))
    grants = {_hop(finding.id), *(_need(successor) for successor in successors)}
    grants |= set(finding.grants)
    if anchor:
        grants.add(_FLOW_TARGET)
    return Weakness(
        id=WeaknessId(finding.id),
        host_id=HostId(finding.id),
        requires=frozenset(requires),
        grants=frozenset(grants),
    )


def _hop(finding_id: FindingId) -> Capability:
    return Capability(f"hop:{finding_id}")


def _need(finding_id: FindingId) -> Capability:
    return Capability(f"need:{finding_id}")


def link_findings(
    entry: frozenset[Capability],
    target: Capability,
    recorded: Mapping[FindingId, Finding],
    *,
    max_hops: int,
    crown_jewel_host: HostId | None,
) -> tuple[tuple[FindingId, ...], ...]:
    """Candidate chains by the union of capability-name and dataflow edges, entry to the objective.

    Returns ordered finding-id sequences, one per irredundant candidate, in ``find_chains`` order.
    Empty when the target is already held: an attacker who has it has nothing to chain to.
    """
    if target in entry:
        return ()
    usable = [finding for finding in recorded.values() if is_usable(finding)]
    if not usable:
        return ()
    granted_by_name = entry.union(*(finding.grants for finding in usable))
    artifacts = {finding.id: extract_artifacts(finding) for finding in usable}
    weaknesses = [
        _synthetic(
            finding,
            granted_by_name,
            [
                other.id
                for other in usable
                if other.id != finding.id and _dataflow_edge(artifacts[finding.id], other)
            ],
            _anchors(finding, crown_jewel_host, target),
        )
        for finding in usable
    ]
    found = find_chains(entry, weaknesses, _FLOW_TARGET, max_length=max_hops)
    return tuple(tuple(FindingId(step.id) for step in steps) for steps in found)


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
) -> _Artifact | None:
    """The artifact to fill ``field`` with: prefer one from a hop that links by name, then the most
    recent, then a stable tie-break. Kind must match the field, so like carries into like.
    """
    kinds = _FIELD_KINDS[field]
    candidates = [(index, art) for index, art in enumerate(prior) if art.kind in kinds]
    if not candidates:
        return None

    def rank(item: tuple[int, _Artifact]) -> tuple[int, int, str, str]:
        index, artifact = item
        named = bool(recorded[artifact.source].grants & finding.requires)
        return (0 if named else 1, -index, artifact.source, artifact.value)

    return min(candidates, key=rank)[1]


def _fill_call(
    call: ToolCall,
    finding: Finding,
    prior: Sequence[_Artifact],
    recorded: Mapping[FindingId, Finding],
) -> ToolCall:
    updates = {}
    for field in _FIELD_KINDS:
        if not _is_fillable(getattr(call, field)):
            continue
        artifact = _pick(field, finding, prior, recorded)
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
    hops: list[ChainHop] = []
    prior: list[_Artifact] = []
    for finding_id in sequence:
        finding = recorded[finding_id]
        for call in finding.replay:
            filled = _fill_call(call, finding, prior, recorded)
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
