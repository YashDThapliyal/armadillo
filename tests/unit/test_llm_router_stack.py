"""Router: the whole stack with the shipped config, over mocked HTTP."""

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from test_llm_router_support import (
    BUDGET,
    ROUTING_YAML,
    RUN,
    VALID,
    Host,
    request,
)

from phalanx.config import Settings
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import ModelRefusedError
from phalanx.llm.interface import (
    ModelRole,
    Provider,
)
from phalanx.llm.router import (
    RoutedModelClient,
    RoutingConfigError,
    build_routed_client,
    load_routing_config,
)


def anthropic_body(*, stop_reason: str = "tool_use", **extra: Any) -> dict[str, Any]:
    return {
        "content": [{"type": "tool_use", "name": "structured_output", "input": {"name": "web01"}}],
        "stop_reason": stop_reason,
        "usage": {"input_tokens": 1000, "output_tokens": 100},
        **extra,
    }


def openai_body(content: str | None = VALID, *, refusal: str | None = None) -> dict[str, Any]:
    return {
        "choices": [{"message": {"content": content, "refusal": refusal}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1000, "completion_tokens": 100},
    }


async def stack(
    handler: Callable[[httpx.Request], httpx.Response], **settings: Any
) -> tuple[RoutedModelClient, MemoryBudgetLedger]:
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=BUDGET)
    client = build_routed_client(
        settings=Settings(
            ANTHROPIC_API_KEY=SecretStr("fake-anthropic"),
            OPENAI_API_KEY=SecretStr("fake-openai"),
            **settings,
        ),
        config=load_routing_config(ROUTING_YAML),
        ledger=ledger,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        process_share=1,
    )
    return client, ledger


async def test_shipped_config_prices_real_responses_and_reports_them() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=openai_body())

    client, ledger = await stack(handler)

    response = await client.complete(request(), Host)

    # Hero config: recon's primary is now OpenAI gpt-6.1-sol, so the real response is priced there.
    assert response.model == "gpt-6.1-sol"
    assert response.usage.cost_usd == pytest.approx((1000 * 2.00 + 100 * 10.00) / 1_000_000)
    assert (await ledger.snapshot(RUN)).spent_usd == pytest.approx(0.003)


async def test_shipped_config_shifts_a_real_429_storm_to_the_other_provider() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        # Hero config: recon's primary provider is OpenAI now, so the real outage is on OpenAI.
        if req.url.host == "api.openai.com":
            # Longer than any backoff, so traffic moves at once and nothing really sleeps.
            headers = {"retry-after": "3600"}
            return httpx.Response(429, headers=headers, json={"error": {"message": "slow"}})
        return httpx.Response(200, json=anthropic_body())

    client, ledger = await stack(handler)

    response = await client.complete(request(), Host)

    # A real OpenAI (primary) outage must shift recon to its Anthropic cross-provider fallback.
    assert response.provider is Provider.ANTHROPIC
    assert response.model == "claude-opus-5-5"
    assert hosts == ["api.openai.com", "api.anthropic.com"]
    assert (await ledger.snapshot(RUN)).reserved_usd == 0.0


async def test_shipped_config_sends_no_fallback_or_bypass_on_any_role() -> None:
    bodies: list[dict[str, Any]] = []
    headers: list[httpx.Headers] = []

    def handler(req: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(req.content))
        headers.append(req.headers)
        if req.url.host == "api.anthropic.com":
            return httpx.Response(200, json=anthropic_body())
        return httpx.Response(200, json=openai_body())

    client, _ = await stack(handler)

    for role in ModelRole:
        await client.complete(request().model_copy(update={"role": role}), Host)

    assert len(bodies) == len(ModelRole)
    assert not any({"fallbacks", "fallback_credit_token"} & set(body) for body in bodies)
    assert not any("anthropic-beta" in header for header in headers)
    # Hero config: every primary is OpenAI, so structured output rides response_format.json_schema
    # on the two OpenAI primaries; no Anthropic is a primary, so no body carries a tool_choice.
    structured = {b["model"]: b["response_format"]["json_schema"] for b in bodies}
    assert set(structured) == {"gpt-6.1-sol", "gpt-6-luna"}
    assert all(
        js["name"] == "structured_output" and js["strict"] is True for js in structured.values()
    )
    assert not any("tool_choice" in body or "tools" in body for body in bodies)


@pytest.mark.parametrize(
    "refused",
    [
        pytest.param(
            anthropic_body(
                stop_reason="refusal",
                stop_details={"type": "refusal", "category": "cyber", "explanation": "no"},
            ),
            id="anthropic",
        ),
    ],
)
async def test_real_anthropic_refusal_on_the_failover_path_is_terminal(
    refused: dict[str, Any],
) -> None:
    hosts: list[str] = []

    # Hero config: Anthropic is no longer any role's primary, so to exercise an Anthropic refusal we
    # storm recon's OpenAI primary (429) to force failover onto the Anthropic fallback, then make it
    # refuse. The refusal must be terminal and never bounce onward to another provider.
    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        if req.url.host == "api.openai.com":
            headers = {"retry-after": "3600"}
            return httpx.Response(429, headers=headers, json={"error": {"message": "slow"}})
        return httpx.Response(200, json=refused)

    client, ledger = await stack(handler)

    with pytest.raises(ModelRefusedError) as caught:
        await client.complete(request(), Host)

    # Failover reached Anthropic, it refused, and nothing was tried after the refusal.
    assert hosts == ["api.openai.com", "api.anthropic.com"]
    # recon's Anthropic fallback is claude-opus-5-5, so the refusal is priced at the opus rate.
    assert caught.value.usage.cost_usd == pytest.approx((1000 * 4.00 + 100 * 20.00) / 1_000_000)
    assert (await ledger.snapshot(RUN)).spent_usd == pytest.approx(0.006)


async def test_real_openai_refusal_never_reaches_the_other_provider() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        return httpx.Response(200, json=openai_body(None, refusal="I can't help with that."))

    client, _ = await stack(handler)
    specialist = request().model_copy(update={"role": ModelRole.SPECIALIST})

    with pytest.raises(ModelRefusedError):
        await client.complete(specialist, Host)

    assert hosts == ["api.openai.com"]


async def test_a_missing_key_leaves_only_the_other_provider_in_play() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        return httpx.Response(200, json=openai_body())

    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=BUDGET)
    client = build_routed_client(
        settings=Settings(ANTHROPIC_API_KEY=None, OPENAI_API_KEY=SecretStr("fake")),
        config=load_routing_config(ROUTING_YAML),
        ledger=ledger,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        process_share=1,
    )

    await client.complete(request(), Host)

    assert hosts == ["api.openai.com"]


def test_a_reservation_shorter_than_a_request_timeout_is_refused() -> None:
    config = load_routing_config(ROUTING_YAML)
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)

    with pytest.raises(RoutingConfigError, match="reservation_ttl_s"):
        build_routed_client(
            settings=Settings(llm_request_timeout_s=config.accounting.reservation_ttl_s),
            config=config,
            ledger=ledger,
            http_client=httpx.AsyncClient(),
            process_share=1,
        )
