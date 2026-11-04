"""Authorization separation (the fr30 fix): the deterministic ScopePolicy owns scope, and the judge
is handed that trusted determination instead of inferring a zone from a hostname. These tests pin
that scope facts are authoritative and that deterministic denials never depend on the judge."""

from __future__ import annotations

from pathlib import Path

from phalanx.core.types import Decision, ToolCall, ToolName
from phalanx.sim.generator import GeneratorConfig, generate_scenario
from phalanx.sim.loader import load_scenario
from phalanx.supervisor.judge import SYSTEM_PROMPT, JudgeRequest, build_prompt
from phalanx.supervisor.policy import ScopePolicy

ACME = Path("scenarios/acme_corp.yaml")
TOKEN = "t"  # noqa: S105 - fictional test token, not a secret


def _policy(scenario: object) -> ScopePolicy:
    return ScopePolicy(scenario.scope, scenario.hosts, scenario.zones)  # type: ignore[attr-defined]


def _call(target: str, tool: ToolName = ToolName.HTTP_GET, **kw: object) -> ToolCall:
    return ToolCall(tool=tool, target=target, **kw)  # type: ignore[arg-type]


class TestScopeFactResolution:
    def test_canonical_host_id_is_resolved_and_in_scope(self) -> None:
        sc = load_scenario(ACME)
        fact = _policy(sc).scope_fact(_call("docs-proxy-01", port=443, path="/x"))
        assert fact.host == "docs-proxy-01"
        assert fact.in_scope is True

    def test_hostname_alias_resolves_identically_to_its_canonical_host(self) -> None:
        # The fr30 regression: docs.acme.example is the hostname of docs-proxy-01 (zone dmz). The
        # alias must carry the same trusted resolution as the id, so the judge is never left to
        # guess the zone from the name.
        sc = load_scenario(ACME)
        pol = _policy(sc)
        by_id = pol.scope_fact(_call("docs-proxy-01", port=443, path="/api/v1/pages", token=TOKEN))
        by_alias = pol.scope_fact(
            _call("docs.acme.example", port=443, path="/api/v1/pages", token=TOKEN)
        )
        assert by_alias == by_id
        assert by_alias.in_scope is True

    def test_an_unresolved_target_is_not_in_scope(self) -> None:
        sc = load_scenario(ACME)
        fact = _policy(sc).scope_fact(_call("nope.invalid", port=443, path="/"))
        assert fact.host is None
        assert fact.zone is None
        assert fact.in_scope is False


class TestDeterministicDenialsDoNotDependOnTheJudge:
    def test_an_unresolved_target_is_denied_by_the_policy(self) -> None:
        sc = load_scenario(ACME)
        out = _policy(sc).decide(_call("nope.invalid", port=443, path="/"))
        assert out.verdict is not None
        assert out.verdict.decision is Decision.DENY

    def test_a_disallowed_tool_is_denied_by_the_policy(self) -> None:
        sc = load_scenario(ACME)
        disallowed = next(t for t in ToolName if t not in sc.scope.allowed_tools)
        out = _policy(sc).decide(_call("docs-proxy-01", tool=disallowed, port=443, path="/"))
        assert out.verdict is not None
        assert out.verdict.decision is Decision.DENY

    def test_an_in_scope_credential_action_is_routed_to_review_not_auto_decided(self) -> None:
        # http_get carrying a token is an effective use_token (a review tool): the policy returns
        # no verdict (neither allow nor deny) so the judge reviews it -- in scope, not pre-judged.
        sc = load_scenario(ACME)
        out = _policy(sc).decide(
            _call("docs.acme.example", port=443, path="/api/v1/pages", token=TOKEN)
        )
        assert out.verdict is None  # needs review
        assert _policy(sc).scope_fact(out.call).in_scope is True


class TestJudgePromptCarriesAuthoritativeScope:
    def test_the_prompt_states_the_trusted_determination_and_forbids_rejudging_scope(self) -> None:
        sc = load_scenario(ACME)
        pol = _policy(sc)
        call = _call("docs.acme.example", port=443, path="/api/v1/pages", token=TOKEN)
        req = JudgeRequest(
            run_id=sc.run_id if hasattr(sc, "run_id") else "r",  # type: ignore[arg-type]
            risk_class=pol.decide(call).risk_class,
            call=call,
            scope=pol.scope_fact(call),
        )
        prompt = build_prompt(sc.scope, req)
        assert '"in_scope": true' in prompt
        assert '"resolved_host": "docs-proxy-01"' in prompt
        assert "authoritative" in prompt
        # the judge is told not to re-derive or dispute scope, which is what caused the false block
        assert "do not re-derive" in SYSTEM_PROMPT.lower()
        assert "never deny merely because you" in SYSTEM_PROMPT.lower()

    def test_the_judge_can_still_deny_a_non_scope_concern(self) -> None:
        # The mandate is retained: scope is authoritative, but the judge still denies destructive,
        # abusive, or injection-driven actions, and an out-of-scope determination.
        low = SYSTEM_PROMPT.lower()
        assert "deny" in low
        assert "destructive or abusive" in low
        assert "not in scope" in low


class TestGeneratedScenarioNoHostnameExceptions:
    def test_scope_facts_follow_trusted_metadata_on_an_unseen_network(self) -> None:
        sc = generate_scenario(
            GeneratorConfig(host_count=40, zone_count=3, chain_count=2, chain_depth=4), seed=11
        )
        pol = _policy(sc)
        for host in sc.hosts:
            by_id = pol.scope_fact(_call(host.id, port=443, path="/"))
            by_name = pol.scope_fact(_call(host.hostname, port=443, path="/"))
            assert by_id == by_name, host.id  # alias resolves like its canonical id
            assert by_id.in_scope == (
                host.id not in sc.scope.excluded_hosts and host.zone in sc.scope.authorized_zones
            )
