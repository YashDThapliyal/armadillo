"""What a chaos run will do to itself, derived entirely from one seed.

The seed chooses the faults, so a failing run can be repeated from its seed alone. It does not
choose the simulator's seed: a script's evidence IDs are hashes of what the simulator prints under
the seed the script was written for, so that one stays fixed and the clean run shares it.

Three facts about model errors decide what may be injected without changing results:

- A scripted reply is chosen by counting assistant messages, and an error adds no message. A retried
  task restarts its conversation and reaches the same position, so an error in a script alone fires
  on every attempt and dead-letters the task. ``FaultingModel`` therefore fires each one only once.
- ``MALFORMED`` raises a ``PermanentError``, which dead-letters at once. Only transient kinds count.
- A judge that errors makes the supervisor fail closed. Nobody decided, so the attempt retries with
  nothing committed, and the results must still match a clean run. Every plan makes it fail once.
  A judge request holds one user message, so only its first reply can ever be asked for.
"""

from __future__ import annotations

import hashlib
import random
from collections.abc import Mapping, Sequence
from enum import StrEnum
from pathlib import Path
from typing import Any, Self

import yaml
from pydantic import Field

from phalanx.core.types import Frozen
from phalanx.llm.interface import ModelRole
from phalanx.llm.scripted import InjectedError, ScriptedModelClient

type Script = Mapping[str, Mapping[str, Sequence[Mapping[str, Any]]]]

TRANSIENT_ERRORS = (InjectedError.TIMEOUT, InjectedError.RATE_LIMITED, InjectedError.SERVER_ERROR)
JUDGE_POSITION = 0
# Beyond the faults themselves: a loaded machine can let a healthy lease expire.
ATTEMPT_MARGIN = 3
_CLAIM_NAME_CHARS = 32


class FaultKind(StrEnum):
    KILL_WORKER = "kill_worker"
    MODEL_ERROR = "model_error"
    DROP_CONNECTIONS = "drop_connections"


class ModelFault(Frozen):
    """One scripted reply that errors, the first time anyone asks for it."""

    role: ModelRole
    key: str
    position: int = Field(ge=0)
    error: InjectedError

    @property
    def label(self) -> str:
        return f"{self.role.value}/{self.key}#{self.position}:{self.error.value}"

    @property
    def claim_name(self) -> str:
        """A file name, since a script key can hold characters a file name should not."""
        return hashlib.sha256(self.label.encode()).hexdigest()[:_CLAIM_NAME_CHARS]

    @property
    def where(self) -> str:
        """How the scripted client names this reply in its error message."""
        return f"{self.role.value}/{self.key!r}"


class TimedFault(Frozen):
    """A kill or a connection drop, due once this many tasks have completed."""

    kind: FaultKind
    after_completed: int = Field(ge=0)


class PlanShape(Frozen):
    """How much chaos. ``latest_trigger`` must leave tasks to run when the last fault comes due."""

    kills: int = Field(default=2, ge=0)
    drops: int = Field(default=2, ge=0)
    model_errors: int = Field(default=4, ge=0)
    latest_trigger: int = Field(default=3, ge=0)


class ChaosPlan(Frozen):
    seed: int
    timed: tuple[TimedFault, ...]
    model: tuple[ModelFault, ...]

    @classmethod
    def generate(cls, seed: int, script: Script, shape: PlanShape | None = None) -> Self:
        chosen = shape if shape is not None else PlanShape()
        rng = random.Random(seed)  # noqa: S311 - reproducibility, not security
        kinds = (FaultKind.KILL_WORKER,) * chosen.kills + (
            FaultKind.DROP_CONNECTIONS,
        ) * chosen.drops
        timed = tuple(
            sorted(
                (
                    TimedFault(kind=kind, after_completed=rng.randint(0, chosen.latest_trigger))
                    for kind in kinds
                ),
                key=lambda fault: (fault.after_completed, fault.kind.value),
            )
        )
        model = tuple(
            ModelFault(role=role, key=key, position=position, error=rng.choice(TRANSIENT_ERRORS))
            for role, key, position in _chosen_replies(rng, script, chosen.model_errors)
        )
        return cls(seed=seed, timed=timed, model=model)

    def task_attempts(self) -> int:
        """Enough attempts that no task can dead-letter from faults alone.

        Each fault costs any one task at most one attempt: a kill strands it once, an injected error
        fires once, and a drop interrupts one attempt. With every fault landing on the same task, it
        still has its one clean attempt left, so a dead letter under this limit is a real finding.
        """
        return len(self.timed) + len(self.model) + 1 + ATTEMPT_MARGIN


def read_script(path: Path) -> Script:
    """The raw script, checked by the client that will replay it."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    ScriptedModelClient(raw, source=str(path))
    script: Script = raw
    return script


def _faultable_replies(script: Script) -> tuple[tuple[ModelRole, str, int], ...]:
    """Every reply a request can reach, in sorted order, so the seed alone decides the sample."""
    return tuple(
        sorted(
            (ModelRole(role), key, position)
            for role, by_key in script.items()
            for key, replies in by_key.items()
            for position in range(len(replies))
            if ModelRole(role) is not ModelRole.JUDGE or position == JUDGE_POSITION
        )
    )


def _chosen_replies(
    rng: random.Random, script: Script, count: int
) -> tuple[tuple[ModelRole, str, int], ...]:
    """A judge reply first, if the script has one, as a sample could leave the judge out."""
    replies = _faultable_replies(script)
    if count > len(replies):
        raise ValueError(f"the script has only {len(replies)} replies that can error")
    judged = tuple(reply for reply in replies if reply[0] is ModelRole.JUDGE)[: min(count, 1)]
    rest = tuple(reply for reply in replies if reply not in judged)
    return (*judged, *rng.sample(rest, count - len(judged)))


def faulted_script(script: Script, faults: Sequence[ModelFault]) -> dict[str, Any]:
    """The script with each fault's reply replaced by the scripted client's injected error."""
    errors = {(f.role.value, f.key, f.position): f.error.value for f in faults}
    return {
        role: {
            key: [
                {"error": errors[(role, key, position)]}
                if (role, key, position) in errors
                else dict(reply)
                for position, reply in enumerate(replies)
            ]
            for key, replies in by_key.items()
        }
        for role, by_key in script.items()
    }


def faults_in_script(script: Script) -> tuple[ModelFault, ...]:
    """Reads back what ``faulted_script`` wrote, so a worker needs only the script file."""
    return tuple(
        ModelFault(
            role=ModelRole(role), key=key, position=position, error=InjectedError(reply["error"])
        )
        for role, by_key in script.items()
        for key, replies in by_key.items()
        for position, reply in enumerate(replies)
        if reply.get("error") is not None
    )
