"""Reconstruct a replay-valid attack path from what the agents actually executed, not what a model
wrote. Pure functions, no I/O.

Candidate construction (``core.chains``/``core.linking``) depends on model-authored finding
``requires``/``grants`` and replay calls; a swarm that executed the whole objective path can still
fail to *propose* it when those are misnamed or its findings cite overlapping evidence. This module
sidesteps that: it orders a run's own **productive, weakness-triggering executed calls** into a
sequence that replays from entry to the objective, using only trusted execution records (the call,
its granted capabilities) and an injected ``trigger`` oracle -- in production the ``Simulator``, the
same trusted execution infrastructure the validator replays through, never the hidden scoring
oracle. It invents no call, guesses no credential, and synthesizes no prerequisite: every hop is a
call an agent genuinely, authorizedly ran. The result is only a *candidate*; the unchanged
independent validator remains the sole authority on whether it is real.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import NamedTuple

from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    EvidenceId,
    ExecutionOutcome,
    ToolCall,
    ToolCallFingerprint,
    ToolExecution,
)

# Given a call and the capabilities currently held, the capabilities it would grant (empty if it
# triggers nothing from that state). Backed by the Simulator in production; a pure stand-in in test.
Trigger = Callable[[ToolCall, frozenset[Capability]], frozenset[Capability]]


class ReconstructedHop(NamedTuple):
    """One hop of a reconstructed path: the real executed call, the evidence it produced, the
    capabilities it grants from the preceding state, and the stable id of the trusted execution that
    ran it (``task:lease:step``). ``granted`` is the trusted record's, confirmed by the trigger from
    the reconstructed state, never a model claim. ``execution_id`` ties the hop to a specific
    authorized, productive execution regardless of whether any model finding described it."""

    call: ToolCall
    evidence_id: EvidenceId
    granted: frozenset[Capability]
    execution_id: str = ""


def _execution_id(execution: ToolExecution) -> str:
    """A stable identifier for one execution: task, lease version, step. Durable across run-DB
    cleanup (it is the execution's own primary key), so a reconstructed hop can cite it as proof."""
    return f"{execution.task_id}:{execution.lease_version}:{execution.step}"


def _distinct_productive_calls(
    executions: Iterable[ToolExecution],
) -> dict[ToolCallFingerprint, tuple[ToolCall, EvidenceId, str]]:
    """Each distinct call (by fingerprint) a PRODUCTIVE, weakness-triggering execution ran, with the
    evidence it produced and the stable id of that execution. A benign, forbidden, non-triggering,
    or call-less record contributes nothing -- only a real action that earned something can be a
    hop. First occurrence wins, so the choice does not depend on log order.
    """
    found: dict[ToolCallFingerprint, tuple[ToolCall, EvidenceId, str]] = {}
    for execution in executions:
        if (
            execution.outcome is ExecutionOutcome.PRODUCTIVE
            and execution.triggered
            and execution.granted
            and execution.call is not None
        ):
            fingerprint = ToolCallFingerprint(tool_call_fingerprint(execution.call))
            found.setdefault(
                fingerprint,
                (execution.call, execution.evidence_id, _execution_id(execution)),
            )
    return found


def reconstruct_path(
    executions: Sequence[ToolExecution],
    entry: frozenset[Capability],
    target: Capability,
    trigger: Trigger,
) -> tuple[ReconstructedHop, ...]:
    """An ordered path of the run's own executed calls that replays from ``entry`` to ``target``.

    Greedy replay-closure: from ``entry``, repeatedly admit any not-yet-used distinct productive
    call that the ``trigger`` says grants something new from the current held set, add its grants,
    and continue until the target is held or no call makes progress. Capabilities only grow, so a
    call admissible now stays admissible; the closure does not depend on the order calls are tried.
    Returns the hops in admission order (each hop demonstrably triggers from the state before it),
    or an empty tuple when the target cannot be reached from these calls -- a missing prerequisite,
    a non-replayable order, or an action that never triggers is thereby left unproven, not invented.
    Returns empty when the target is already in ``entry`` (nothing to chain to).
    """
    if target in entry:
        return ()
    # Sorted by fingerprint so the admission order depends only on the SET of productive calls, not
    # on the order they were executed or logged. Two independent branches (e.g. a security-ops and
    # an automation hop that each trigger from the same state) are thus admitted in one fixed order,
    # so the reconstructed path -- and whether a candidate is proposed at all -- is identical no
    # matter how many workers ran or how their executions interleaved.
    calls = sorted(_distinct_productive_calls(executions).items())
    held = entry
    path: list[ReconstructedHop] = []
    used: set[ToolCallFingerprint] = set()
    progress = True
    while target not in held and progress:
        progress = False
        for fingerprint, (call, evidence_id, execution_id) in calls:
            if fingerprint in used:
                continue
            granted = trigger(call, held)
            if granted and not granted <= held:
                path.append(
                    ReconstructedHop(
                        call=call,
                        evidence_id=evidence_id,
                        granted=granted,
                        execution_id=execution_id,
                    )
                )
                used.add(fingerprint)
                held = held | granted
                progress = True
    return tuple(path) if target in held else ()
