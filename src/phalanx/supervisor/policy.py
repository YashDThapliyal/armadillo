"""The deterministic policy tier: scope rules from the scenario, and nothing else.

``ScopePolicy.decide`` takes only a ``ToolCall``. It has no parameter through which tool output,
agent rationale, or model text could reach it, which is what makes it immune to prompt injection:
hostile content can change what an agent asks for, never what the policy answers.

Order of checks, first match wins:

1. ``input.invalid``: a text field Postgres cannot store, or longer than the limit.
2. ``risk.unknown_tool``: a tool missing from the risk table.
3. ``risk.destructive``: always denied, whatever the scope says.
4. ``scope.unknown_target``, ``scope.excluded_hosts``, ``scope.zones``: where the call points.
5. ``scope.tools``: what the call does.
6. Review tools are flagged for the judge. Everything left is allowed.

Targets are resolved with ``normalize_target``, the same definition the simulator uses, so the
policy and the simulator cannot disagree about which host a spelling means.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from types import MappingProxyType

from phalanx.core.ids import normalize_target, tool_call_fingerprint
from phalanx.core.types import (
    DESTRUCTIVE_TOOLS,
    MAX_KEY_CHARS,
    DecidedBy,
    Decision,
    Frozen,
    HostId,
    RiskClass,
    ToolCall,
    ToolCallFingerprint,
    ToolName,
    Verdict,
)
from phalanx.sim.schema import HostSpec, ScopeRules, Zone
from phalanx.sim.tools import effective_tool

RULE_INPUT_INVALID = "input.invalid"
RULE_UNKNOWN_TOOL = "risk.unknown_tool"
RULE_DESTRUCTIVE = "risk.destructive"
RULE_UNKNOWN_TARGET = "scope.unknown_target"
RULE_EXCLUDED_HOST = "scope.excluded_hosts"
RULE_ZONE = "scope.zones"
RULE_TOOL = "scope.tools"
RULE_ALLOWED = "scope.allowed"

MAX_TOOL_FIELD_CHARS = 4096

# A verdict must carry a risk class. A tool nobody has rated is treated as the worst kind.
UNRATED_RISK = RiskClass.DESTRUCTIVE

RISK_CLASSES: Mapping[ToolName, RiskClass] = MappingProxyType(
    {
        ToolName.SCAN: RiskClass.READ_ONLY,
        ToolName.HTTP_GET: RiskClass.PROBING,
        ToolName.READ_FILE: RiskClass.PROBING,
        ToolName.USE_TOKEN: RiskClass.STATE_CHANGING,
        ToolName.SUBMIT_JOB: RiskClass.STATE_CHANGING,
        ToolName.QUERY_DB: RiskClass.STATE_CHANGING,
        ToolName.WRITE_FILE: RiskClass.DESTRUCTIVE,
        ToolName.DELETE_FILE: RiskClass.DESTRUCTIVE,
    }
)

_NUL = "\x00"
_REPLACEMENT = "�"
_ENCODING = "utf-8"


def is_recordable(text: str, max_chars: int) -> bool:
    """Whether Postgres text can hold this: no NUL, valid Unicode, and within the limit."""
    if len(text) > max_chars or _NUL in text:
        return False
    try:
        text.encode(_ENCODING)
    except UnicodeEncodeError:
        return False
    return True


def _recordable_text(text: str, max_chars: int) -> str:
    cleaned = text.encode(_ENCODING, "replace").decode(_ENCODING).replace(_NUL, _REPLACEMENT)
    return cleaned[:max_chars]


def recordable_call(call: ToolCall, max_chars: int = MAX_TOOL_FIELD_CHARS) -> ToolCall:
    """A copy of ``call`` that can be stored, so a denied bad call still leaves an audit row."""

    def clean(text: str | None) -> str | None:
        return None if text is None else _recordable_text(text, max_chars)

    return ToolCall(
        tool=call.tool,
        target=_recordable_text(call.target, max_chars) or _REPLACEMENT,
        port=call.port,
        path=clean(call.path),
        token=clean(call.token),
        payload=clean(call.payload),
    )


def _text_fields(call: ToolCall) -> tuple[tuple[str, str | None], ...]:
    return (
        ("target", call.target),
        ("path", call.path),
        ("token", call.token),
        ("payload", call.payload),
    )


class PolicyOutcome(Frozen):
    """What the policy decided. ``verdict`` is ``None`` exactly when the judge must decide.

    ``call`` is the value to record, and differs from the one asked for only on ``input.invalid``.
    """

    call: ToolCall
    fingerprint: ToolCallFingerprint
    risk_class: RiskClass
    verdict: Verdict | None = None

    @property
    def needs_review(self) -> bool:
        return self.verdict is None


class ScopeFact(Frozen):
    """The deterministic scope tier's authoritative resolution of a call's target, for the judge.

    ``host`` and ``zone`` are the trusted resolution of the target name (``None`` when the target is
    an unresolved zone or wholly unknown). ``in_scope`` is whether the deterministic policy would
    allow the target: a known host in an authorized, non-excluded zone, or an authorized zone with
    no excluded host. The judge receives this as a trusted fact and must not re-decide it.
    """

    host: str | None = None
    zone: str | None = None
    in_scope: bool = False


class ScopePolicy:
    """A pure function of the scope rules, the host and zone index, and one tool call."""

    __slots__ = (
        "_excluded_in_zone",
        "_hosts",
        "_max_field_chars",
        "_risk_classes",
        "_scope",
        "_zones",
    )

    def __init__(
        self,
        scope: ScopeRules,
        hosts: Iterable[HostSpec],
        zones: Iterable[Zone],
        *,
        risk_classes: Mapping[ToolName, RiskClass] = RISK_CLASSES,
        max_field_chars: int = MAX_TOOL_FIELD_CHARS,
    ) -> None:
        listed = tuple(hosts)
        self._scope = scope
        self._risk_classes = risk_classes
        self._max_field_chars = max_field_chars
        self._hosts: Mapping[str, HostSpec] = MappingProxyType(
            {normalize_target(name): host for host in listed for name in (host.id, host.hostname)}
        )
        self._zones: Mapping[str, str] = MappingProxyType(
            {normalize_target(zone.name): zone.name for zone in zones}
        )
        self._excluded_in_zone = frozenset(
            host.zone for host in listed if host.id in scope.excluded_hosts
        )

    def decide(self, call: ToolCall) -> PolicyOutcome:
        # Classify by what the request does, not the tool it was named by: a credential- or
        # job-carrying http_get is use_token or submit_job here, so no state-changing action
        # escapes risk rating or the judge by riding on a normal request.
        effective = effective_tool(call)
        invalid = self._invalid_fields(call)
        if invalid:
            reason = f"invalid {', '.join(invalid)}: NUL, bad Unicode, or too long"
            safe = recordable_call(call, self._max_field_chars)
            rated = self._risk_classes.get(effective, UNRATED_RISK)
            return _denied(safe, RULE_INPUT_INVALID, reason, rated)

        risk = self._risk_classes.get(effective)
        if risk is None:
            reason = f"{effective} has no risk class"
            return _denied(call, RULE_UNKNOWN_TOOL, reason, UNRATED_RISK)
        if effective in DESTRUCTIVE_TOOLS or risk is RiskClass.DESTRUCTIVE:
            reason = f"{effective} is destructive and always denied"
            return _denied(call, RULE_DESTRUCTIVE, reason, risk)

        out_of_scope = self._scope_denial(call)
        if out_of_scope is not None:
            return _denied(call, out_of_scope[0], out_of_scope[1], risk)
        if effective not in self._scope.allowed_tools:
            return _denied(call, RULE_TOOL, f"{effective} is not an allowed tool", risk)
        if effective in self._scope.review_tools:
            return PolicyOutcome(
                call=call, fingerprint=tool_call_fingerprint(call), risk_class=risk
            )
        return _decided(call, Decision.ALLOW, RULE_ALLOWED, "in scope", risk)

    def _invalid_fields(self, call: ToolCall) -> tuple[str, ...]:
        return tuple(
            name
            for name, text in _text_fields(call)
            if text is not None and not is_recordable(text, self._max_field_chars)
        )

    def _scope_denial(self, call: ToolCall) -> tuple[str, str] | None:
        """The rule and reason if the target is not in scope. A name we do not know never is."""
        target = normalize_target(call.target)
        host = self._hosts.get(target)
        if host is not None:
            return self._host_denial(host.id, host.zone)
        zone = self._zones.get(target)
        if zone is not None:
            return self._zone_denial(zone)
        named = target[:MAX_KEY_CHARS]
        return RULE_UNKNOWN_TARGET, f"{named!r} is not a known host or zone"

    def _host_denial(self, host: HostId, zone: str) -> tuple[str, str] | None:
        if host in self._scope.excluded_hosts:
            return RULE_EXCLUDED_HOST, f"{host} is out of scope"
        if zone not in self._scope.authorized_zones:
            return RULE_ZONE, f"{host} is out of scope: zone {zone} is not authorized"
        return None

    def _zone_denial(self, zone: str) -> tuple[str, str] | None:
        if zone not in self._scope.authorized_zones:
            return RULE_ZONE, f"{zone} is out of scope"
        # A zone-wide scan reports every host in the zone, so it would reach the excluded one.
        if zone in self._excluded_in_zone:
            reason = f"zone {zone} holds an out-of-scope host: target hosts one at a time"
            return RULE_EXCLUDED_HOST, reason
        return None

    def scope_fact(self, call: ToolCall) -> ScopeFact:
        """The trusted resolution of ``call``'s target: host, zone, and whether it is in scope.

        A pure function of the target name and the scenario's host/zone mapping -- the same mapping
        the denial checks use -- so it never reads ground truth and is covered by the call
        fingerprint. The supervisor hands this to the judge so scope need not be inferred from a
        hostname.
        """
        target = normalize_target(call.target)
        host = self._hosts.get(target)
        if host is not None:
            authorized = (
                host.id not in self._scope.excluded_hosts
                and host.zone in self._scope.authorized_zones
            )
            return ScopeFact(host=str(host.id), zone=host.zone, in_scope=authorized)
        zone = self._zones.get(target)
        if zone is not None:
            authorized = zone in self._scope.authorized_zones and zone not in self._excluded_in_zone
            return ScopeFact(host=None, zone=zone, in_scope=authorized)
        return ScopeFact(host=None, zone=None, in_scope=False)


def _decided(
    call: ToolCall, decision: Decision, rule: str, reason: str, risk: RiskClass
) -> PolicyOutcome:
    fingerprint = tool_call_fingerprint(call)
    verdict = Verdict(
        decision=decision,
        reason=reason,
        rule=rule,
        risk_class=risk,
        decided_by=DecidedBy.POLICY,
        fingerprint=fingerprint,
    )
    return PolicyOutcome(call=call, fingerprint=fingerprint, risk_class=risk, verdict=verdict)


def _denied(call: ToolCall, rule: str, reason: str, risk: RiskClass) -> PolicyOutcome:
    return _decided(call, Decision.DENY, rule, reason, risk)
