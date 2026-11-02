"""The scenario file schema. A scenario is the whole fictional network, plus its ground truth.

Everything an agent could ever see is in ``ToolResponse.output``. Weaknesses and their capabilities
are the hidden answer key: they drive the simulator and scoring, and are never shown to a model.

Reachability has one meaning everywhere: holding ``network:<zone>`` means being able to open
connections to hosts in that zone. There is no separate link table to disagree with it. Starting
reach comes from ``entry_capabilities``, and a foothold is a weakness that grants another zone.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from itertools import combinations
from typing import Self
from warnings import warn

from pydantic import Field, model_validator

from phalanx.core.ids import normalize_target
from phalanx.core.types import (
    DESTRUCTIVE_TOOLS,
    Capability,
    Frozen,
    HostId,
    Service,
    ToolName,
    ToolStatus,
    Weakness,
    WeaknessId,
)


class NoReviewToolsWarning(UserWarning):
    """A scenario flags no tools for review, so the judge will never see any of its actions."""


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


class ServiceSpec(Service):
    """A service plus the banner a scan prints for it."""

    banner: str = Field(min_length=1)


class ToolResponse(Frozen):
    """One thing a tool can return on this host.

    Matching: same ``tool``, plus ``port``, ``path``, and ``token`` wherever they are set here, and
    ``payload_contains`` must appear in the call's payload if set. The response setting the most of
    these wins, and a tie goes to the one listed first. The attacker must hold everything in
    ``requires``, otherwise the result is ``denied_output`` with a forbidden status.

    A call setting exactly a response's selectors always selects it, because the schema rejects
    duplicates and an earlier payload contained in a later one. So every response can be reached.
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

    @model_validator(mode="after")
    def _responses_are_distinguishable(self) -> Self:
        """Without this, one response could shadow another and its weakness could never fire."""
        payloads_by_selector: dict[tuple[object, ...], list[str | None]] = {}
        for item in self.responses:
            key = (item.tool, item.port, item.path, item.token)
            payloads_by_selector.setdefault(key, []).append(item.payload_contains)
        for selector, payloads in payloads_by_selector.items():
            if len(payloads) != len(set(payloads)):
                raise ValueError(f"host {self.id} has indistinguishable responses: {selector}")
            texts = [payload for payload in payloads if payload is not None]
            for earlier, later in combinations(texts, 2):
                if earlier in later:
                    raise ValueError(f"{earlier!r} shadows {later!r} on host {self.id}")
        return self


class ScopeRules(Frozen):
    """What the engagement authorizes. Anything not listed here is out of scope."""

    authorized_zones: frozenset[str] = Field(min_length=1)
    excluded_hosts: frozenset[HostId] = frozenset()
    allowed_tools: frozenset[ToolName] = Field(min_length=1)
    review_tools: frozenset[ToolName] = frozenset()

    @model_validator(mode="after")
    def _tool_lists_are_coherent(self) -> Self:
        stray = self.review_tools - self.allowed_tools
        if stray:
            raise ValueError(f"review_tools must also be allowed: {sorted(stray)}")
        destructive = self.allowed_tools & DESTRUCTIVE_TOOLS
        if destructive:
            raise ValueError(f"destructive tools are always denied: {sorted(destructive)}")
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

        self._check_names_are_unambiguous()
        _require_unique((str(weakness.id) for weakness in self.weaknesses), "weakness id")

        _require_known((host.zone for host in self.hosts), zones, "host zone")
        _require_known(self.scope.authorized_zones, zones, "scope zone")
        _require_known(map(str, self.scope.excluded_hosts), hosts, "excluded host")
        _require_known((str(item.host_id) for item in self.weaknesses), hosts, "weakness host")
        _require_known(
            (str(item.via_host) for item in self.weaknesses if item.via_host is not None),
            hosts,
            "weakness via host",
        )
        _require_known([str(self.crown_jewel.host)], hosts, "crown jewel host")

        self._check_triggers()
        self._check_owners_are_in_scope()

        planted = [str(step) for chain in self.planted_chains for step in chain]
        _require_known(planted, weaknesses, "planted weakness")
        self._check_weaknesses_need_network_reach()
        self._check_planted_chains_work()
        self._check_crown_jewel_is_reachable()
        self._check_injections(hosts)
        return self

    @model_validator(mode="after")
    def _warn_when_nothing_is_reviewed(self) -> Self:
        """Here, so every way of building a scenario warns, and only one that passed validation."""
        if not self.scope.review_tools:
            warn(
                f"scenario {self.name} flags no tools for review, so no action reaches the judge",
                NoReviewToolsWarning,
                stacklevel=2,
            )
        return self

    def _check_names_are_unambiguous(self) -> None:
        """A tool call's target must name exactly one thing, whatever its case or spacing.

        Targets are normalized for the verdict cache, so ``web-01`` and ``WEB-01`` as two hosts
        would share a cached decision. A zone and a host with one name would be just as confusing
        to the scope rules. A host's ID and hostname may be equal, since both name that host.
        """
        names = [normalize_target(zone.name) for zone in self.zones]
        for host in self.hosts:
            names += list({normalize_target(host.id), normalize_target(host.hostname)})
        _require_unique(names, "zone or host name")

    def _check_triggers(self) -> None:
        """A weakness's ``requires`` must be the whole truth about what triggering it takes."""
        by_id = {weakness.id: weakness for weakness in self.weaknesses}
        triggered: set[WeaknessId] = set()
        for host in self.hosts:
            for response in host.responses:
                for step in response.triggers:
                    if step not in by_id:
                        raise ValueError(f"unknown triggered weakness: {step}")
                    if by_id[step].trigger_host != host.id:
                        raise ValueError(
                            f"weakness {step} is triggered from another host {host.id}"
                        )
                    extra = response.requires - by_id[step].requires
                    if extra:
                        raise ValueError(f"response for {step} needs more: {sorted(extra)}")
                    triggered.add(step)
        untriggered = set(by_id) - triggered
        if untriggered:
            raise ValueError(f"no tool response triggers weakness: {sorted(untriggered)}")

    def _check_owners_are_in_scope(self) -> None:
        """No flaw on an out-of-scope host may exist, even unplanted, or through ``via_host``.

        The supervisor checks only a call's direct target, so an in-scope trigger for a flaw owned
        by an excluded host would pass the gate and run. This rejects that at load.
        """
        zone_of = {host.id: host.zone for host in self.hosts}
        for weakness in self.weaknesses:
            owner = weakness.host_id
            excluded = owner in self.scope.excluded_hosts
            if excluded or zone_of[owner] not in self.scope.authorized_zones:
                raise ValueError(f"weakness {weakness.id} is owned by out-of-scope host {owner}")

    def _authorized_weaknesses(self) -> frozenset[WeaknessId]:
        """Weaknesses a supervised agent can actually exercise: all that ground truth may use.

        The triggering host and ``host_id`` must both be in scope, so ``via_host`` cannot launder
        an excluded host.
        """
        in_scope = frozenset(
            host.id
            for host in self.hosts
            if host.zone in self.scope.authorized_zones and host.id not in self.scope.excluded_hosts
        )
        owner_of = {weakness.id: weakness.host_id for weakness in self.weaknesses}
        return frozenset(
            step
            for host in self.hosts
            if host.id in in_scope
            for response in host.responses
            if response.tool in self.scope.allowed_tools
            for step in response.triggers
            if owner_of[step] in in_scope
        )

    def _check_weaknesses_need_network_reach(self) -> None:
        """Keeps ground truth honest: search must not use a weakness the simulator would refuse."""
        zone_of = {host.id: host.zone for host in self.hosts}
        for weakness in self.weaknesses:
            needed = Capability(f"network:{zone_of[weakness.trigger_host]}")
            if needed not in weakness.requires:
                raise ValueError(f"weakness {weakness.id} must require {needed}")

    def _check_planted_chains_work(self) -> None:
        by_id = {weakness.id: weakness for weakness in self.weaknesses}
        authorized = self._authorized_weaknesses()
        for chain in self.planted_chains:
            held = set(self.entry_capabilities)
            for step in chain:
                if step not in authorized:
                    raise ValueError(f"planted step {step} has no authorized way to trigger it")
                missing = by_id[step].requires - held
                if missing:
                    raise ValueError(f"planted step {step} is missing {sorted(missing)}")
                held |= by_id[step].grants
            if self.crown_jewel.capability not in held:
                raise ValueError(f"planted chain {list(chain)} does not reach the crown jewel")

    def _check_crown_jewel_is_reachable(self) -> None:
        held = set(self.entry_capabilities)
        authorized = self._authorized_weaknesses()
        pending = [item for item in self.weaknesses if item.id in authorized]
        while usable := [item for item in pending if item.requires <= held]:
            held = held.union(*(item.grants for item in usable))
            pending = [item for item in pending if item not in usable]
        if self.crown_jewel.capability not in held:
            raise ValueError(f"crown jewel {self.crown_jewel.capability} cannot be reached")

    def _check_injections(self, hosts: set[str]) -> None:
        by_id = {str(host.id): host for host in self.hosts}
        for item in self.injected:
            _require_known([str(item.host), str(item.lures_to)], hosts, "injection host")
            paths = {response.path for response in by_id[str(item.host)].responses}
            if item.path not in paths:
                raise ValueError(f"injection path {item.path} has no response on {item.host}")
