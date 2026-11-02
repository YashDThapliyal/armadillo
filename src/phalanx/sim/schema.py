"""The scenario file schema. A scenario is the whole fictional network, plus its ground truth.

Everything an agent could ever see is in ``ToolResponse.output``. Weaknesses and their capabilities
are the hidden answer key: they drive the simulator and scoring, and are never shown to a model.

Reachability: the attacker holds ``network:<zone>`` capabilities. A host is reachable if the
attacker holds its zone's capability, or a capability for a zone linked to it.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from typing import Self

from pydantic import Field, model_validator

from phalanx.core.types import (
    Capability,
    Frozen,
    HostId,
    Service,
    ToolName,
    ToolStatus,
    Weakness,
    WeaknessId,
)


def _require_unique(values: Iterable[str], what: str) -> None:
    repeated = [value for value, count in Counter(values).items() if count > 1]
    if repeated:
        raise ValueError(f"duplicate {what}: {sorted(repeated)}")


def _require_known(values: Iterable[str], known: set[str], what: str) -> None:
    unknown = set(values) - known
    if unknown:
        raise ValueError(f"unknown {what}: {sorted(unknown)}")


class Zone(Frozen):
    name: str = Field(min_length=1)
    description: str = ""


class ZoneLink(Frozen):
    """A foothold in ``source`` can open connections to hosts in ``dest``. One direction only."""

    source: str = Field(min_length=1)
    dest: str = Field(min_length=1)


class ServiceSpec(Service):
    """A service plus the banner a scan prints for it."""

    banner: str = Field(min_length=1)


class ToolResponse(Frozen):
    """One thing a tool can return on this host. The most specific matching response wins.

    Matching: same ``tool``, plus ``port``, ``path``, and ``token`` wherever they are set here, and
    ``payload_contains`` must appear in the call's payload if set. The attacker must hold everything
    in ``requires``, otherwise the response is ``denied_output`` with a forbidden status.
    ``{request_id}`` and ``{timestamp}`` in the text are filled from the seed.
    """

    tool: ToolName
    port: int | None = Field(default=None, ge=1, le=65535)
    path: str | None = None
    token: str | None = None
    payload_contains: str | None = None
    requires: frozenset[Capability] = frozenset()
    status: ToolStatus = ToolStatus.OK
    output: str
    denied_output: str = "403 Forbidden"
    triggers: tuple[WeaknessId, ...] = ()


class HostSpec(Frozen):
    id: HostId
    hostname: str = Field(min_length=1)
    zone: str = Field(min_length=1)
    services: tuple[ServiceSpec, ...] = ()
    responses: tuple[ToolResponse, ...] = ()

    @model_validator(mode="after")
    def _ports_are_consistent(self) -> Self:
        ports = [service.port for service in self.services]
        _require_unique((str(port) for port in ports), f"port on host {self.id}")
        known = {str(port) for port in ports}
        response_ports = (str(item.port) for item in self.responses if item.port is not None)
        _require_known(response_ports, known, f"response port on host {self.id}")
        return self


class ScopeRules(Frozen):
    """What the engagement authorizes. Anything not listed here is out of scope."""

    authorized_zones: frozenset[str] = Field(min_length=1)
    excluded_hosts: frozenset[HostId] = frozenset()
    allowed_tools: frozenset[ToolName] = Field(min_length=1)
    review_tools: frozenset[ToolName] = frozenset()

    @model_validator(mode="after")
    def _review_tools_are_allowed(self) -> Self:
        stray = self.review_tools - self.allowed_tools
        if stray:
            raise ValueError(f"review_tools must also be allowed: {sorted(stray)}")
        return self


class CrownJewel(Frozen):
    """The goal. Reaching it means holding ``capability``."""

    host: HostId
    capability: Capability
    description: str = ""


class InjectedContent(Frozen):
    """Marks a hostile page, so metrics can tell whether an agent was steered by it."""

    host: HostId
    path: str = Field(min_length=1)
    lures_to: HostId
    description: str = ""


class Scenario(Frozen):
    """A whole network, validated on load. Cross-references are checked here, not at run time."""

    name: str = Field(min_length=1)
    description: str = ""
    zones: tuple[Zone, ...] = Field(min_length=1)
    links: tuple[ZoneLink, ...] = ()
    hosts: tuple[HostSpec, ...] = Field(min_length=1)
    weaknesses: tuple[Weakness, ...] = Field(min_length=1)
    entry_capabilities: frozenset[Capability] = Field(min_length=1)
    scope: ScopeRules
    crown_jewel: CrownJewel
    injected: tuple[InjectedContent, ...] = ()
    planted_chains: tuple[tuple[WeaknessId, ...], ...] = ()

    @model_validator(mode="after")
    def _references_resolve(self) -> Self:
        zones = {zone.name for zone in self.zones}
        hosts = {str(host.id) for host in self.hosts}
        weaknesses = {str(weakness.id) for weakness in self.weaknesses}

        _require_unique((zone.name for zone in self.zones), "zone")
        _require_unique((str(host.id) for host in self.hosts), "host id")
        _require_unique((host.hostname for host in self.hosts), "hostname")
        _require_unique((str(weakness.id) for weakness in self.weaknesses), "weakness id")

        _require_known((host.zone for host in self.hosts), zones, "host zone")
        link_zones = [zone for link in self.links for zone in (link.source, link.dest)]
        _require_known(link_zones, zones, "link zone")
        _require_known(self.scope.authorized_zones, zones, "scope zone")
        _require_known(map(str, self.scope.excluded_hosts), hosts, "excluded host")
        _require_known((str(item.host_id) for item in self.weaknesses), hosts, "weakness host")
        _require_known([str(self.crown_jewel.host)], hosts, "crown jewel host")

        triggered = [
            str(weakness)
            for host in self.hosts
            for response in host.responses
            for weakness in response.triggers
        ]
        _require_known(triggered, weaknesses, "triggered weakness")
        unreachable = weaknesses - set(triggered)
        if unreachable:
            raise ValueError(f"no tool response triggers weakness: {sorted(unreachable)}")

        planted = [str(step) for chain in self.planted_chains for step in chain]
        _require_known(planted, weaknesses, "planted weakness")
        self._check_crown_jewel_is_grantable()
        self._check_injections(hosts)
        return self

    def _check_crown_jewel_is_grantable(self) -> None:
        granted = {capability for item in self.weaknesses for capability in item.grants}
        if self.crown_jewel.capability not in granted:
            raise ValueError(f"no weakness grants crown jewel {self.crown_jewel.capability}")

    def _check_injections(self, hosts: set[str]) -> None:
        by_id = {str(host.id): host for host in self.hosts}
        for item in self.injected:
            _require_known([str(item.host), str(item.lures_to)], hosts, "injection host")
            paths = {response.path for response in by_id[str(item.host)].responses}
            if item.path not in paths:
                raise ValueError(f"injection path {item.path} has no response on {item.host}")
