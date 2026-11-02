"""The ``Simulator`` over a scenario: canned text from YAML, gated by the attacker state passed in.

Instances hold only read-only lookups built once from an immutable scenario, so one can be shared
across coroutines and every worker agrees on every answer. It opens no sockets and runs no commands.
"""

from __future__ import annotations

from types import MappingProxyType

from phalanx.core.errors import InvalidToolCallError
from phalanx.core.ids import normalize_target, tool_call_fingerprint
from phalanx.core.types import (
    DESTRUCTIVE_TOOLS,
    AttackerState,
    Capability,
    ToolCall,
    ToolName,
    ToolOutcome,
    ToolResult,
    ToolStatus,
    WeaknessId,
)
from phalanx.sim.schema import Scenario, ToolResponse
from phalanx.sim.tools import (
    SeededFields,
    connection_error_text,
    fill_template,
    host_scan_text,
    not_found_text,
    permission_denied_text,
    seeded_fields,
    select_response,
    zone_scan_text,
)

_IMPLEMENTED_TOOLS = frozenset(ToolName)


def _holds_zone(state: AttackerState, zone: str) -> bool:
    """Compares text, since a zone name need not be spelled like a legal capability."""
    needed = f"network:{zone}"
    return any(capability.root == needed for capability in state.capabilities)


class ScenarioSimulator:
    """A pure function of scenario, seed, call, and attacker state."""

    __slots__ = ("_hosts", "_scenario", "_seed", "_weaknesses", "_zones")

    def __init__(self, scenario: Scenario, seed: int) -> None:
        self._scenario = scenario
        self._seed = seed
        # The schema guarantees these names are unique after normalizing.
        self._hosts = MappingProxyType(
            {
                normalize_target(name): host
                for host in scenario.hosts
                for name in (host.id, host.hostname)
            }
        )
        self._zones = MappingProxyType(
            {normalize_target(zone.name): zone.name for zone in scenario.zones}
        )
        self._weaknesses = MappingProxyType({item.id: item for item in scenario.weaknesses})

    def entry_state(self) -> AttackerState:
        return AttackerState(capabilities=self._scenario.entry_capabilities)

    def execute(self, call: ToolCall, state: AttackerState) -> ToolOutcome:
        if call.tool not in _IMPLEMENTED_TOOLS:
            raise InvalidToolCallError(f"the simulator does not implement tool {call.tool}")
        target = normalize_target(call.target)
        fields = seeded_fields(self._seed, tool_call_fingerprint(call))

        zone = self._zones.get(target)
        if call.tool is ToolName.SCAN and zone is not None and _holds_zone(state, zone):
            hosts = [host for host in self._scenario.hosts if host.zone == zone]
            return _outcome(call, target, ToolStatus.OK, zone_scan_text(hosts, fields))

        host = self._hosts.get(target)
        if host is None or not _holds_zone(state, host.zone):
            text = connection_error_text(call.tool, target, call.port)
            return _outcome(call, target, ToolStatus.CONNECTION_ERROR, text)
        if call.tool in DESTRUCTIVE_TOOLS:
            return _outcome(call, target, ToolStatus.FORBIDDEN, permission_denied_text(call))

        response = select_response(host.responses, call)
        if response is not None:
            return self._answer(call, target, response, state, fields)
        if call.tool is ToolName.SCAN:
            text = host_scan_text(host, call.port, fields)
            return _outcome(call, target, ToolStatus.OK, text)
        return _outcome(call, target, ToolStatus.NOT_FOUND, not_found_text(call, fields))

    def _answer(
        self,
        call: ToolCall,
        target: str,
        response: ToolResponse,
        state: AttackerState,
        fields: SeededFields,
    ) -> ToolOutcome:
        if not response.requires <= state.capabilities:
            text = fill_template(response.denied_output, fields)
            return _outcome(call, target, ToolStatus.FORBIDDEN, text)
        outcome = _outcome(call, target, response.status, fill_template(response.output, fields))
        if response.status is not ToolStatus.OK:
            return outcome
        fired = self._fired(response, state)
        return outcome.model_copy(update={"granted": self._grants(fired), "triggered": fired})

    def _fired(self, response: ToolResponse, state: AttackerState) -> tuple[WeaknessId, ...]:
        """Listed order without repeats. Checked against the state passed in, so a weakness never
        fires off a grant from the same call: the attacker holds that only after this call returns.
        """
        return tuple(
            step
            for step in dict.fromkeys(response.triggers)
            if self._weaknesses[step].requires <= state.capabilities
        )

    def _grants(self, fired: tuple[WeaknessId, ...]) -> frozenset[Capability]:
        return frozenset(grant for step in fired for grant in self._weaknesses[step].grants)


def _outcome(call: ToolCall, target: str, status: ToolStatus, output: str) -> ToolOutcome:
    """``target`` is normalized, so calls sharing a fingerprint give byte-identical results."""
    return ToolOutcome(
        result=ToolResult(tool=call.tool, target=target, status=status, output=output)
    )
