"""The three frozen PhalanxBench evaluation routing configs: attribution, no fallback, prices."""

from __future__ import annotations

from pathlib import Path

from phalanx.llm.interface import ModelRole, Provider
from phalanx.llm.router import load_routing_config
from phalanx.llm.snapshot import routing_fingerprint

CONFIG_DIR = Path(__file__).resolve().parents[2] / "config" / "eval"
GPT = (Provider.OPENAI, "gpt-6.1-sol")
GLM = (Provider.ZAI, "glm-5.3")


def _roles(name: str) -> dict[ModelRole, tuple[Provider, str]]:
    config = load_routing_config(CONFIG_DIR / f"{name}.yaml")
    assert config.failover == (), f"{name} must have fallback disabled"
    return {role: (route.provider, route.model) for role, route in config.roles.items()}


def test_gpt_only_puts_every_role_on_openai_gpt() -> None:
    roles = _roles("gpt_only")
    assert set(roles.values()) == {GPT}
    assert set(roles) == set(ModelRole)


def test_mixed_puts_the_specialist_on_direct_zai_glm_and_the_rest_on_gpt() -> None:
    roles = _roles("mixed")
    assert roles[ModelRole.SPECIALIST] == GLM
    assert all(roles[r] == GPT for r in ModelRole if r is not ModelRole.SPECIALIST)


def test_glm_only_puts_every_role_on_direct_zai_glm() -> None:
    roles = _roles("glm_only")
    assert set(roles.values()) == {GLM}
    assert set(roles) == set(ModelRole)


def test_glm_is_priced_at_zai_direct_rates_and_gpt_is_unchanged() -> None:
    mixed = load_routing_config(CONFIG_DIR / "mixed.yaml")
    glm = mixed.models["glm-5.3"]
    assert (glm.input_usd_per_mtok, glm.output_usd_per_mtok) == (1.40, 4.40)
    assert (
        glm.long_prompt is None
    )  # no cached-input tier; cached bills at full input (conservative)
    gpt = mixed.models["gpt-6.1-sol"]
    assert (gpt.input_usd_per_mtok, gpt.output_usd_per_mtok) == (2.00, 10.00)


def test_glm_reasoning_effort_and_timeout_are_frozen_and_gpt_has_none() -> None:
    from phalanx.llm.router import ReasoningEffort

    for name in ("mixed", "glm_only"):
        glm = load_routing_config(CONFIG_DIR / f"{name}.yaml").models["glm-5.3"]
        assert glm.reasoning_effort is ReasoningEffort.HIGH, name
        assert glm.request_timeout_s == 240.0, name
    gpt = load_routing_config(CONFIG_DIR / "gpt_only.yaml").models["gpt-6.1-sol"]
    assert gpt.reasoning_effort is None  # GPT request semantics are unchanged
    assert gpt.request_timeout_s is None


def test_mixed_and_glm_only_use_the_same_glm_effort_for_corresponding_roles() -> None:
    mixed = load_routing_config(CONFIG_DIR / "mixed.yaml").models["glm-5.3"]
    glm_only = load_routing_config(CONFIG_DIR / "glm_only.yaml").models["glm-5.3"]
    assert mixed.reasoning_effort == glm_only.reasoning_effort
    assert mixed.request_timeout_s == glm_only.request_timeout_s


def test_the_three_configs_have_distinct_frozen_fingerprints() -> None:
    fps = {
        name: routing_fingerprint(load_routing_config(CONFIG_DIR / f"{name}.yaml"))
        for name in ("gpt_only", "mixed", "glm_only")
    }
    assert len(set(fps.values())) == 3, fps
    # Z.ai appears only where intended, never in the GPT-only config.
    gpt_only = load_routing_config(CONFIG_DIR / "gpt_only.yaml")
    assert Provider.ZAI not in {route.provider for route in gpt_only.roles.values()}
    assert "zai" not in gpt_only.rate_limits
