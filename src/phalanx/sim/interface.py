"""The simulator contract: agents reach the fictional network only through this."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import AttackerState, ToolCall, ToolOutcome


class Simulator(Protocol):
    """A pure function of scenario, seed, call, and attacker state.

    It keeps no state between calls. Attacker state is passed in, so every worker process agrees,
    a crash loses nothing, and a validator can replay a chain from the entry state.
    """

    def entry_state(self) -> AttackerState:
        """The capabilities an outside attacker starts with."""
        ...

    def execute(self, call: ToolCall, state: AttackerState) -> ToolOutcome:
        """Run one tool call. The same scenario, seed, call, and state give byte-identical output.

        Failures inside the fiction, such as an unreachable host, come back as a ``ToolResult``
        status and text, the way a real tool would report them. Only a tool the simulator does not
        implement raises, with ``InvalidToolCallError``. This method performs no authorization:
        callers must have an allow verdict from the ``Supervisor`` first.
        """
        ...
