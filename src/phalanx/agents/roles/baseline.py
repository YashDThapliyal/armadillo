"""The baseline role wrapper: one strong model over the whole graph, for a lone full-context agent.

WP-K.1 compares a single agent that sees everything against the per-host-sliced swarm. A baseline
agent plays the same recon, specialist, chainer, and validator behaviours the swarm does -- it must
still discover, probe, propose a chain, and validate it -- but two things change for every task:

- ``model_role`` is always ``ModelRole.BASELINE``, so every call routes to the one strong model the
  routing reserves, not the swarm's cheaper per-role mix.
- ``slice_subjects`` is always ``None``, the whole attack graph, so knowledge is never stuck on one
  host: a specialist on one service still sees every secret, host, and capability found so far.

Everything else -- the system prompt, the output budget, the script key, and the pure
``build_commit`` -- is the wrapped role's own. The baseline is the same work, not a reimplementation
of it, so a change to any role changes the baseline the same way.
"""

from __future__ import annotations

from dataclasses import dataclass

from phalanx.agents.types import CommitContext, CommitPlan, Role, TaskContext
from phalanx.core.types import Task
from phalanx.llm.interface import ModelRole


@dataclass(frozen=True)
class BaselineRole:
    """Wraps a swarm role so every call uses the baseline model and reads the whole graph."""

    inner: Role

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.BASELINE

    @property
    def system_prompt(self) -> str:
        return self.inner.system_prompt

    @property
    def max_output_tokens(self) -> int:
        return self.inner.max_output_tokens

    def script_key(self, task: Task) -> str:
        return self.inner.script_key(task)

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        """The whole graph, always: a baseline agent is never sliced to one host."""
        return None

    def render_first_message(self, context: TaskContext) -> str:
        return self.inner.render_first_message(context)

    def build_commit(self, context: CommitContext) -> CommitPlan:
        return self.inner.build_commit(context)
