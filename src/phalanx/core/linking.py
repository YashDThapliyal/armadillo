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

The synthetic space is built so the search cannot be poisoned by findings that can never run and so
distinct prerequisites stay distinct:

- A requirement a finding names is carried as a private per-consumer slot ``needname:<consumer>.*``,
  granted by any finding that grants that capability by name *and* by any dataflow predecessor of
  the consumer. The slot is an OR, so an unreachable finding that happens to name a requirement can
  never remove the dataflow route to it: the search, which prunes unreachable findings on its own,
  still has the predecessor's grant to satisfy the slot.
- Each distinct concrete value a predecessor carries into a consumer's replay is its own slot
  ``needval:<consumer>.<value-hash>``, granted only by the predecessors that actually carry that
  value. Two independently leaked credentials are therefore two slots, so the consumer needs both
  predecessors and the complete chain survives instead of collapsing to either one alone.
- Anchoring on the crown-jewel host grants the sole search target only when nothing further consumes
  the anchored hop's artifacts, so a longer candidate that reads the objective one hop later is not
  pruned as redundant behind the shorter, anchored-terminal one.
"""

from __future__ import annotations

import hashlib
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

# How many hex characters of a value's digest name its slot. Long enough that two distinct values
# do not collide in any realistic finding set, short enough to stay well under the key-length bound.
_DIGEST_CHARS = 16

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


def _matched_norms(producer: tuple[_Artifact, ...], consumer: Finding) -> frozenset[str]:
    """The normalized values the producer recorded that appear literally in a consumer replay field.

    Each is one concrete thing the producer carries into the consumer: a dataflow edge, resolved to
    the specific values that flow rather than a single yes/no, so distinct values stay distinct.
    """
    if not producer or not consumer.replay:
        return frozenset()
    fields = tuple(field for call in consumer.replay for field in _call_fields(call))
    return frozenset(
        artifact.norm
        for artifact in producer
        for field in fields
        if len(artifact.norm) >= MIN_ARTIFACT_CHARS and artifact.norm in field
    )


def _target_is_host(target: str, host: HostId) -> bool:
    wanted = normalize_target(str(host))
    written = normalize_target(target)
    return written == wanted or written.split(".")[0] == wanted


def _anchors(
    finding: Finding, crown_jewel_host: HostId | None, target: Capability, *, has_consumer: bool
) -> bool:
    """Whether this hop reaches the objective.

    It anchors if it claims the target by name, as before. It anchors on the crown-jewel host only
    when nothing further consumes its artifacts: otherwise a later hop that actually reads the
    objective would be pruned as redundant behind this one, so the crown host anchors the longer
    hop instead and the validator judges both.
    """
    if target in finding.grants:
        return True
    if crown_jewel_host is None or has_consumer:
        return False
    return any(_target_is_host(call.target, crown_jewel_host) for call in finding.replay)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:_DIGEST_CHARS]


def _hop(finding_id: FindingId) -> Capability:
    return Capability(f"hop:{finding_id}")


def _name_slot(consumer: FindingId, requirement: Capability) -> Capability:
    """A consumer's private slot for one requirement it named, satisfied by name or by dataflow."""
    return Capability(f"needname:{consumer}.{_digest(requirement.root)}")


def _value_slot(consumer: FindingId, value_norm: str) -> Capability:
    """A consumer's private slot for one concrete value a predecessor must carry into its replay."""
    return Capability(f"needval:{consumer}.{_digest(value_norm)}")


def _synthetic_requires(
    finding: Finding,
    entry: frozenset[Capability],
    usable: Sequence[Finding],
    matched: Mapping[tuple[FindingId, FindingId], frozenset[str]],
    orphan: frozenset[FindingId],
) -> frozenset[Capability]:
    """What the finding needs in the synthetic space: entry-held names kept, the rest as slots.

    Value slots are added only when the finding has an orphan requirement -- a non-entry capability
    no finding grants by name -- so a finding whose needs are already met by name or entry never
    gains a spurious dataflow dependency on whatever value happens to appear in its replay.
    """
    requires: set[Capability] = set()
    for requirement in finding.requires:
        if requirement in entry:
            requires.add(requirement)
        else:
            requires.add(_name_slot(finding.id, requirement))
    if finding.id in orphan:
        for producer in usable:
            for value in matched.get((producer.id, finding.id), frozenset()):
                requires.add(_value_slot(finding.id, value))
    return frozenset(requires)


def _synthetic_grants(
    finding: Finding,
    entry: frozenset[Capability],
    usable: Sequence[Finding],
    matched: Mapping[tuple[FindingId, FindingId], frozenset[str]],
    orphan: frozenset[FindingId],
    *,
    anchor: bool,
) -> frozenset[Capability]:
    """What the finding supplies: its hop marker, the slots it fills, the target if it anchors."""
    grants: set[Capability] = {_hop(finding.id)}
    if anchor:
        grants.add(_FLOW_TARGET)
    for consumer in usable:
        if consumer.id == finding.id:
            continue
        carried = matched.get((finding.id, consumer.id), frozenset())
        if consumer.id in orphan:
            for value in carried:
                grants.add(_value_slot(consumer.id, value))
        is_predecessor = bool(carried)
        for requirement in consumer.requires:
            if requirement in entry:
                continue
            if requirement in finding.grants or is_predecessor:
                grants.add(_name_slot(consumer.id, requirement))
    return frozenset(grants)


def _has_consumer(
    finding: Finding,
    usable: Sequence[Finding],
    matched: Mapping[tuple[FindingId, FindingId], frozenset[str]],
) -> bool:
    return any(other.id != finding.id and matched.get((finding.id, other.id)) for other in usable)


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
    artifacts = {finding.id: extract_artifacts(finding) for finding in usable}
    matched = {
        (producer.id, consumer.id): _matched_norms(artifacts[producer.id], consumer)
        for producer in usable
        for consumer in usable
        if producer.id != consumer.id
    }
    by_name = entry.union(*(finding.grants for finding in usable))
    orphan = frozenset(
        finding.id for finding in usable if any(req not in by_name for req in finding.requires)
    )
    weaknesses = [
        Weakness(
            id=WeaknessId(finding.id),
            host_id=HostId(finding.id),
            requires=_synthetic_requires(finding, entry, usable, matched, orphan),
            grants=_synthetic_grants(
                finding,
                entry,
                usable,
                matched,
                orphan,
                anchor=_anchors(
                    finding,
                    crown_jewel_host,
                    target,
                    has_consumer=_has_consumer(finding, usable, matched),
                ),
            ),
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
