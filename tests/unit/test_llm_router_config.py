"""Router: configuration validation and the shipped routing file."""

import json
import random
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from test_llm_router_support import (
    BACKUP,
    CHEAP,
    ROUTING_YAML,
    FakeProvider,
    FakeTime,
    Host,
    request,
    routing_config,
)

from phalanx.config import Settings
from phalanx.core.errors import ModelRequestError
from phalanx.llm.anthropic import AnthropicToolChoice
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.interface import (
    ModelRole,
    Provider,
)
from phalanx.llm.router import (
    RetryPolicy,
    RoutedModelClient,
    RoutingConfigError,
    load_routing_config,
)


def raw_config() -> dict[str, Any]:
    return routing_config().model_dump(mode="json")


def test_shipped_routing_file_is_valid_and_covers_every_role() -> None:
    config = load_routing_config(ROUTING_YAML)

    assert set(config.roles) == set(ModelRole)


def test_shipped_accounting_reserves_an_upper_bound() -> None:
    accounting = load_routing_config(ROUTING_YAML).accounting

    assert accounting.input_bytes_per_token == 1
    assert accounting.framing_margin_tokens > 0


def test_shipped_routes_put_every_role_on_the_frontier_openai_model() -> None:
    config = load_routing_config(ROUTING_YAML)

    # Frontier config: every role's primary is the strong OpenAI model, the specialist included, so
    # no role is left on the cheap model. Anthropic is no longer any role's primary.
    for role in ModelRole:
        assert config.roles[role].model == "gpt-6.1-sol", role
        assert config.roles[role].provider is Provider.OPENAI, role
    # The active routes are OpenAI primaries plus their OpenRouter operational fallback (GLM-5.3).
    # Content flags and refusals are terminal and never take this path.
    used = {route.provider for role in ModelRole for route in config.routes_for(role)}
    assert used == {Provider.OPENAI, Provider.OPENROUTER}


def test_shipped_failover_always_crosses_providers_at_a_similar_tier() -> None:
    config = load_routing_config(ROUTING_YAML)

    for role in ModelRole:
        primary, fallback = config.routes_for(role)
        assert primary.provider is not fallback.provider
        primary_rate = config.models[primary.model].output_usd_per_mtok
        fallback_rate = config.models[fallback.model].output_usd_per_mtok
        assert (primary_rate < 1.0) == (fallback_rate < 1.0)


def test_shipped_prices_and_tool_choices_match_the_docs_they_came_from() -> None:
    models = load_routing_config(ROUTING_YAML).models

    haiku = models["claude-haiku-5-5"]
    opus = models["claude-opus-5-5"]
    assert (haiku.input_usd_per_mtok, haiku.output_usd_per_mtok) == (0.10, 0.50)
    assert haiku.long_prompt is not None
    assert haiku.long_prompt.above_input_tokens == 100_000
    assert (opus.input_usd_per_mtok, opus.output_usd_per_mtok) == (4.0, 20.0)
    assert opus.tool_choice is AnthropicToolChoice.AUTO  # a forced choice is a 400 on this model
    assert haiku.tool_choice is AnthropicToolChoice.FORCED


@pytest.mark.parametrize(
    ("change", "complaint"),
    [
        pytest.param(lambda c: c["roles"].pop("judge"), "without a model", id="role-missing"),
        pytest.param(lambda c: c["models"].pop("o-model"), "no price", id="unpriced"),
        pytest.param(lambda c: c["rate_limits"].pop("openai"), "no rate limit", id="no-limit"),
        pytest.param(
            lambda c: c["failover"].append(c["failover"][0]), "more than once", id="duplicate"
        ),
        pytest.param(
            lambda c: c["failover"][0].update(fallback=c["failover"][0]["primary"]),
            "same provider",
            id="same-provider",
        ),
        pytest.param(
            lambda c: c["models"]["a-model"].update(tool_choice=None),
            "no tool_choice",
            id="no-tool-choice",
        ),
        pytest.param(lambda c: c.update(unexpected=1), "Extra inputs", id="unknown-key"),
        pytest.param(
            lambda c: c["accounting"].update(input_bytes_per_token=2),
            "input_bytes_per_token",
            id="under-reserving-bytes-per-token",
        ),
        pytest.param(
            lambda c: c["accounting"].pop("framing_margin_tokens"),
            "framing_margin_tokens",
            id="no-framing-margin",
        ),
        pytest.param(
            lambda c: c["accounting"].update(framing_margin_tokens=0),
            "framing_margin_tokens",
            id="zero-framing-margin",
        ),
        pytest.param(
            lambda c: c["accounting"].update(framing_margin_tokens=-5),
            "framing_margin_tokens",
            id="negative-framing-margin",
        ),
    ],
)
def test_inconsistent_routing_is_refused(
    change: Callable[[dict[str, Any]], Any], complaint: str, tmp_path: Path
) -> None:
    raw = raw_config()
    change(raw)
    path = tmp_path / "routing.json"
    path.write_text(json.dumps(raw))  # JSON is YAML

    with pytest.raises(RoutingConfigError, match=complaint):
        load_routing_config(path)


def test_missing_routing_file_is_a_typed_error(tmp_path: Path) -> None:
    with pytest.raises(RoutingConfigError):
        load_routing_config(tmp_path / "nope.yaml")


def test_failover_is_optional_for_a_true_single_provider_run() -> None:
    config = routing_config().model_copy(update={"failover": ()})

    assert config.routes_for(ModelRole.RECON) == (config.roles[ModelRole.RECON],)


def test_explicit_task_type_override_wins_over_the_role_default() -> None:
    config = routing_config()
    fallback = config.failover[0].fallback
    overridden = config.model_copy(update={"task_types": {"probe": fallback}})

    assert overridden.routes_for(ModelRole.SPECIALIST, "probe")[0] == fallback
    assert (
        overridden.routes_for(ModelRole.SPECIALIST, "recon")[0]
        == config.roles[ModelRole.SPECIALIST]
    )


async def test_router_executes_the_explicit_task_type_override() -> None:
    time = FakeTime()
    config = routing_config().model_copy(update={"task_types": {"probe": BACKUP}})
    ledger = MemoryBudgetLedger(clock=time.clock)
    ledger.add_run(request().run_id, budget_usd=10.0)
    primary, override = FakeProvider(CHEAP), FakeProvider(BACKUP)
    client = RoutedModelClient(
        config=config,
        adapters={CHEAP: primary, BACKUP: override},
        ledger=ledger,
        retry=RetryPolicy(max_retries=0, backoff_base_s=1, backoff_max_s=1, max_reprompts=0),
        clock=time.clock,
        sleep=time.sleep,
        rng=random.Random(1),  # noqa: S311
        new_id=lambda: "route-override",
        process_share=1,
    )

    response = await client.complete(
        request().model_copy(update={"routing_key": "probe"}), Host
    )

    assert response.provider is Provider.OPENAI
    assert primary.calls == []
    assert len(override.calls) == 1


def test_router_without_any_adapter_for_a_role_is_refused() -> None:
    time = FakeTime()
    with pytest.raises(RoutingConfigError, match="no adapter"):
        RoutedModelClient(
            config=routing_config(),
            adapters={},
            ledger=MemoryBudgetLedger(clock=time.clock),
            retry=RetryPolicy(
                max_retries=0, backoff_base_s=1.0, backoff_max_s=1.0, max_reprompts=0
            ),
            clock=time.clock,
            sleep=time.sleep,
            rng=random.Random(1),  # noqa: S311
            new_id=lambda: "x",
            process_share=1,
        )


def test_retry_policy_comes_from_settings() -> None:
    settings = Settings(
        llm_max_retries=9,
        llm_backoff_base_s=0.25,
        llm_backoff_max_s=4.0,
        llm_malformed_output_retries=3,
    )

    assert RetryPolicy.from_settings(settings) == RetryPolicy(
        max_retries=9, backoff_base_s=0.25, backoff_max_s=4.0, max_reprompts=3
    )


@pytest.mark.parametrize(
    "spec_change",
    [
        pytest.param({"max_output_tokens": 10}, id="output-limit"),
        pytest.param({"context_window_tokens": 10}, id="context-limit"),
    ],
)
async def test_declared_model_bounds_fail_before_a_provider_call(
    spec_change: dict[str, int]
) -> None:
    time = FakeTime()
    base = routing_config().model_copy(update={"failover": ()})
    models = dict(base.models)
    models[CHEAP.model] = models[CHEAP.model].model_copy(update=spec_change)
    config = base.model_copy(update={"models": models})
    ledger = MemoryBudgetLedger(clock=time.clock)
    ledger.add_run(request().run_id, budget_usd=10.0)
    adapter = FakeProvider(CHEAP)
    client = RoutedModelClient(
        config=config,
        adapters={CHEAP: adapter},
        ledger=ledger,
        retry=RetryPolicy(max_retries=0, backoff_base_s=1, backoff_max_s=1, max_reprompts=0),
        clock=time.clock,
        sleep=time.sleep,
        rng=random.Random(1),  # noqa: S311
        new_id=lambda: "bounded",
        process_share=1,
    )

    with pytest.raises(ModelRequestError, match="limit"):
        await client.complete(request(max_output_tokens=100), Host)

    assert adapter.calls == []


# The whole stack with the shipped config, over mocked HTTP
