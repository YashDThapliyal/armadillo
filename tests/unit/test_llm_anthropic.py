"""The Anthropic adapter over mocked HTTP. Response bodies follow the Messages API docs."""

import json
import traceback
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from pydantic import BaseModel, SecretStr

from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    PhalanxError,
)
from phalanx.core.types import RunId
from phalanx.llm.anthropic import (
    API_VERSION,
    OUTPUT_TOOL_NAME,
    AnthropicAdapter,
    AnthropicToolChoice,
)
from phalanx.llm.client import (
    MalformedOutputExhaustedError,
    ModelPrice,
    ModelRefusedError,
    StructuredClient,
)
from phalanx.llm.interface import Message, ModelRequest, ModelResponse, ModelRole, Provider

FAKE_KEY = "sk-ant-test-NOT-A-REAL-KEY-0123456789"
MODEL = "claude-test-model"
PRICES = {MODEL: ModelPrice(input_usd_per_mtok=4.0, output_usd_per_mtok=20.0)}
TIMEOUT = httpx.Timeout(7.0)
DEADLINE_S = 30.0

Handler = Callable[[httpx.Request], httpx.Response]


class Host(BaseModel):
    name: str
    port: int


GOOD_INPUT = {"name": "web01", "port": 443}


def message(
    content: list[dict[str, Any]],
    *,
    stop_reason: str = "tool_use",
    stop_details: dict[str, Any] | None = None,
    input_tokens: int = 1000,
    output_tokens: int = 200,
) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "msg_01",
            "type": "message",
            "role": "assistant",
            "model": MODEL,
            "content": content,
            "stop_reason": stop_reason,
            "stop_sequence": None,
            "stop_details": stop_details,
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "cache_creation_input_tokens": 0,
                "cache_read_input_tokens": 0,
            },
        },
    )


def tool_call(tool_input: dict[str, Any], **kwargs: Any) -> httpx.Response:
    thinking = {"type": "thinking", "thinking": "", "signature": "sig"}
    call = {"type": "tool_use", "id": "toolu_01", "name": OUTPUT_TOOL_NAME, "input": tool_input}
    return message([thinking, call], **kwargs)


def api_error(status: int, kind: str, text: str, **kwargs: Any) -> httpx.Response:
    body = {"type": "error", "error": {"type": kind, "message": text}, "request_id": "req_01"}
    return httpx.Response(status, json=body, **kwargs)


class Server:
    """Replays responses in order and records every request."""

    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self._responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        step = self._responses.pop(0)
        if isinstance(step, Exception):
            raise step
        return step

    def body(self, index: int = 0) -> dict[str, Any]:
        parsed: dict[str, Any] = json.loads(self.requests[index].content)
        return parsed


def request(system: str = "be brief") -> ModelRequest:
    return ModelRequest(
        run_id=RunId("run-1"),
        role=ModelRole.RECON,
        system=system,
        messages=(Message(role="user", content="scan"),),
        max_output_tokens=512,
    )


async def complete(
    server: Handler,
    *,
    choice: AnthropicToolChoice = AnthropicToolChoice.FORCED,
    max_reprompts: int = 2,
    system: str = "be brief",
) -> ModelResponse[Host]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = AnthropicAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            tool_choice=choice,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
        )
        structured = StructuredClient(adapter, prices=PRICES, max_reprompts=max_reprompts)
        return await structured.complete(request(system), Host)


async def test_request_shape_forces_the_tool_and_authenticates_with_the_key_header() -> None:
    server = Server(tool_call(GOOD_INPUT))

    await complete(server)

    sent = server.requests[0]
    assert sent.method == "POST"
    assert str(sent.url) == "https://api.anthropic.com/v1/messages"
    assert sent.headers["x-api-key"] == FAKE_KEY
    assert sent.headers["anthropic-version"] == API_VERSION
    assert "authorization" not in sent.headers
    assert sent.extensions["timeout"]["read"] == 7.0
    body = server.body()
    assert body["model"] == MODEL
    assert body["max_tokens"] == 512
    assert body["system"] == "be brief"
    assert body["messages"] == [{"role": "user", "content": "scan"}]
    assert body["tool_choice"] == {
        "type": "tool",
        "name": OUTPUT_TOOL_NAME,
        "disable_parallel_tool_use": True,
    }
    tool = body["tools"][0]
    assert tool["name"] == OUTPUT_TOOL_NAME
    assert tool["strict"] is True
    assert tool["input_schema"]["properties"].keys() == {"name", "port"}
    assert tool["input_schema"]["additionalProperties"] is False
    assert set(tool["input_schema"]["required"]) == {"name", "port"}


async def test_auto_mode_asks_for_the_tool_in_the_system_prompt_instead_of_forcing_it() -> None:
    server = Server(tool_call(GOOD_INPUT))

    await complete(server, choice=AnthropicToolChoice.AUTO)

    body = server.body()
    assert body["tool_choice"] == {"type": "auto", "disable_parallel_tool_use": True}
    assert body["system"].startswith("be brief")
    assert OUTPUT_TOOL_NAME in body["system"]
    assert body["tools"][0]["strict"] is True


async def test_empty_system_prompt_is_omitted() -> None:
    server = Server(tool_call(GOOD_INPUT))

    await complete(server, system="")

    assert "system" not in server.body()


async def test_successful_tool_call_parses_past_thinking_blocks() -> None:
    response = await complete(Server(tool_call(GOOD_INPUT)))

    assert response.output == Host(name="web01", port=443)
    assert response.provider is Provider.ANTHROPIC
    assert response.model == MODEL


async def test_schema_violation_recovers_and_the_reprompt_carries_the_error() -> None:
    server = Server(tool_call({"name": "web01"}), tool_call(GOOD_INPUT))

    response = await complete(server)

    assert response.output.port == 443
    turns = server.body(1)["messages"]
    assert [t["role"] for t in turns] == ["user", "assistant", "user"]
    assert json.loads(turns[1]["content"]) == {"name": "web01"}
    assert "port: Field required" in turns[2]["content"]


async def test_missing_tool_call_recovers_and_the_reprompt_says_so() -> None:
    server = Server(
        message([{"type": "text", "text": "Sure, here it is."}], stop_reason="end_turn"),
        tool_call(GOOD_INPUT),
    )

    response = await complete(server, choice=AnthropicToolChoice.AUTO)

    assert response.output.name == "web01"
    turns = server.body(1)["messages"]
    assert turns[1] == {"role": "assistant", "content": "Sure, here it is."}
    assert f"did not call the {OUTPUT_TOOL_NAME} tool" in turns[2]["content"]


async def test_refusal_raises_without_a_reprompt_and_reports_category_and_spend() -> None:
    server = Server(
        message(
            [],
            stop_reason="refusal",
            stop_details={"type": "refusal", "category": "cyber", "explanation": "out of scope"},
            input_tokens=1000,
            output_tokens=0,
        ),
        tool_call(GOOD_INPUT),
    )

    with pytest.raises(ModelRefusedError, match="out of scope") as caught:
        await complete(server)

    assert len(server.requests) == 1
    assert caught.value.category == "cyber"
    assert caught.value.provider is Provider.ANTHROPIC
    assert caught.value.usage.input_tokens == 1000
    assert caught.value.usage.cost_usd == pytest.approx(0.004)


async def test_refusal_wins_even_over_a_complete_tool_call() -> None:
    server = Server(tool_call(GOOD_INPUT, stop_reason="refusal"))

    with pytest.raises(ModelRefusedError, match="no explanation given") as caught:
        await complete(server)

    assert caught.value.category is None


async def test_no_refusal_fallback_or_bypass_is_ever_requested() -> None:
    server = Server(tool_call(GOOD_INPUT))

    await complete(server, choice=AnthropicToolChoice.AUTO)

    body = server.body(0)
    assert not {"fallbacks", "fallback_credit_token"} & set(body)
    assert "anthropic-beta" not in server.requests[0].headers


async def test_truncated_tool_call_is_not_accepted_even_if_it_validates() -> None:
    server = Server(tool_call(GOOD_INPUT, stop_reason="max_tokens"), tool_call(GOOD_INPUT))

    await complete(server)

    assert len(server.requests) == 2
    assert "cut off" in server.body(1)["messages"][-1]["content"]


async def test_exhaustion_raises_malformed_output_with_spending() -> None:
    server = Server(tool_call({"name": "a"}), tool_call({"name": "b"}))

    with pytest.raises(MalformedModelOutputError) as caught:
        await complete(server, max_reprompts=1)

    assert isinstance(caught.value, MalformedOutputExhaustedError)
    assert caught.value.usage.input_tokens == 2000
    assert len(server.requests) == 2


async def test_usage_and_cost_accumulate_across_reprompts() -> None:
    server = Server(
        tool_call({"name": "a"}, input_tokens=1000, output_tokens=100),
        tool_call(GOOD_INPUT, input_tokens=3000, output_tokens=300),
    )

    response = await complete(server)

    assert response.usage.input_tokens == 4000
    assert response.usage.output_tokens == 400
    assert response.usage.cost_usd == pytest.approx((4000 * 4.0 + 400 * 20.0) / 1_000_000)


async def test_cache_tokens_count_as_input_so_spend_is_never_understated() -> None:
    body = {
        "content": [
            {"type": "tool_use", "id": "t", "name": OUTPUT_TOOL_NAME, "input": GOOD_INPUT},
        ],
        "stop_reason": "tool_use",
        "usage": {
            "input_tokens": 10,
            "output_tokens": 1,
            "cache_creation_input_tokens": 20,
            "cache_read_input_tokens": 30,
        },
    }

    response = await complete(Server(httpx.Response(200, json=body)))

    assert response.usage.input_tokens == 60


async def test_429_raises_rate_limited_with_retry_after() -> None:
    server = Server(api_error(429, "rate_limit_error", "slow down", headers={"retry-after": "17"}))

    with pytest.raises(ModelRateLimitedError) as caught:
        await complete(server)

    assert caught.value.retry_after_s == 17.0
    assert len(server.requests) == 1


@pytest.mark.parametrize("header", ["soon", "-3", "inf", "nan"])
async def test_429_with_unusable_retry_after_gives_no_hint(header: str) -> None:
    server = Server(api_error(429, "rate_limit_error", "slow", headers={"retry-after": header}))

    with pytest.raises(ModelRateLimitedError) as caught:
        await complete(server)

    assert caught.value.retry_after_s is None


@pytest.mark.parametrize("status", [500, 503, 529])
async def test_5xx_raises_server_error_without_a_retry(status: int) -> None:
    server = Server(api_error(status, "overloaded_error", "busy"))

    with pytest.raises(ModelServerError):
        await complete(server)

    assert len(server.requests) == 1


async def test_connection_error_raises_server_error() -> None:
    with pytest.raises(ModelServerError, match="ConnectError"):
        await complete(Server(httpx.ConnectError("refused")))


async def test_timeout_raises_model_timeout() -> None:
    with pytest.raises(ModelTimeoutError):
        await complete(Server(httpx.ReadTimeout("slow")))


async def test_400_raises_request_error_with_the_providers_reason() -> None:
    server = Server(api_error(400, "invalid_request_error", "tool_choice: not supported"))

    with pytest.raises(ModelRequestError, match="tool_choice: not supported"):
        await complete(server)

    assert len(server.requests) == 1


async def test_401_raises_request_error() -> None:
    with pytest.raises(ModelRequestError, match="401"):
        await complete(Server(api_error(401, "authentication_error", "invalid x-api-key")))


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("not json", id="not-json"),
        pytest.param('{"content": []}', id="no-usage"),
    ],
)
async def test_unreadable_200_raises_server_error(body: str) -> None:
    with pytest.raises(ModelServerError):
        await complete(Server(httpx.Response(200, content=body)))


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(api_error(400, "invalid_request_error", f"bad {FAKE_KEY}"), id="400"),
        pytest.param(api_error(401, "authentication_error", f"bad {FAKE_KEY}"), id="401"),
        pytest.param(api_error(403, "permission_error", f"bad {FAKE_KEY}"), id="403"),
        pytest.param(api_error(429, "rate_limit_error", f"bad {FAKE_KEY}"), id="429"),
        pytest.param(api_error(500, "api_error", f"bad {FAKE_KEY}"), id="500"),
        pytest.param(httpx.ReadTimeout(f"slow {FAKE_KEY}"), id="timeout"),
        pytest.param(httpx.ConnectError(f"refused {FAKE_KEY}"), id="connect"),
        pytest.param(httpx.Response(200, content=f"junk {FAKE_KEY}"), id="unreadable"),
    ],
)
async def test_key_never_appears_in_any_raised_error(
    response: httpx.Response | Exception,
) -> None:
    with pytest.raises(PhalanxError) as caught:
        await complete(Server(response))

    rendered = "".join(traceback.format_exception(caught.value))
    assert FAKE_KEY not in rendered
    assert FAKE_KEY not in repr(caught.value)
