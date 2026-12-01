"""The OpenAI adapter over mocked HTTP. Response bodies follow the Chat Completions docs."""

import json
import traceback
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from pydantic import BaseModel, SecretStr

from phalanx.agents.types import AgentStep
from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    PhalanxError,
)
from phalanx.core.types import RunId
from phalanx.llm.client import (
    MalformedOutputExhaustedError,
    ModelPrice,
    ModelRefusedError,
    StructuredClient,
)
from phalanx.llm.interface import Message, ModelRequest, ModelResponse, ModelRole, Provider
from phalanx.llm.openai import OUTPUT_SCHEMA_NAME, OpenAIAdapter

FAKE_KEY = "sk-test-NOT-A-REAL-KEY-0123456789"
MODEL = "gpt-test-model"
PRICES = {MODEL: ModelPrice(input_usd_per_mtok=1.0, output_usd_per_mtok=8.0)}
TIMEOUT = httpx.Timeout(7.0)
DEADLINE_S = 30.0
GOOD = '{"name": "web01", "port": 443}'

Handler = Callable[[httpx.Request], httpx.Response]


class Host(BaseModel):
    name: str
    port: int


def completion(
    content: str | None,
    *,
    refusal: str | None = None,
    finish_reason: str = "stop",
    prompt_tokens: int = 1000,
    completion_tokens: int = 200,
) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 1_800_000_000,
            "model": MODEL,
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": content,
                        "refusal": refusal,
                        "annotations": [],
                    },
                    "logprobs": None,
                    "finish_reason": finish_reason,
                }
            ],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
                "prompt_tokens_details": {"cached_tokens": 0},
                "completion_tokens_details": {"reasoning_tokens": 0},
            },
        },
    )


def api_error(status: int, kind: str, text: str, **kwargs: Any) -> httpx.Response:
    body = {"error": {"message": text, "type": kind, "param": None, "code": None}}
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
    server: Handler, *, max_reprompts: int = 2, system: str = "be brief"
) -> ModelResponse[Host]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = OpenAIAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
        )
        structured = StructuredClient(adapter, prices=PRICES, max_reprompts=max_reprompts)
        return await structured.complete(request(system), Host)


async def test_request_shape_carries_the_strict_schema_and_a_bearer_key() -> None:
    server = Server(completion(GOOD))

    await complete(server)

    sent = server.requests[0]
    assert sent.method == "POST"
    assert str(sent.url) == "https://api.openai.com/v1/chat/completions"
    assert sent.headers["authorization"] == f"Bearer {FAKE_KEY}"
    assert sent.extensions["timeout"]["read"] == 7.0
    body = server.body()
    assert body["model"] == MODEL
    assert body["max_completion_tokens"] == 512
    assert body["messages"] == [
        {"role": "developer", "content": "be brief"},
        {"role": "user", "content": "scan"},
    ]
    response_format = body["response_format"]
    assert response_format["type"] == "json_schema"
    assert response_format["json_schema"]["name"] == OUTPUT_SCHEMA_NAME
    assert response_format["json_schema"]["strict"] is True
    schema = response_format["json_schema"]["schema"]
    assert schema["properties"].keys() == {"name", "port"}
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == {"name", "port"}


async def test_empty_system_prompt_sends_no_developer_message() -> None:
    server = Server(completion(GOOD))

    await complete(server, system="")

    assert [m["role"] for m in server.body()["messages"]] == ["user"]


async def test_successful_completion_parses() -> None:
    response = await complete(Server(completion(GOOD)))

    assert response.output == Host(name="web01", port=443)
    assert response.provider is Provider.OPENAI
    assert response.model == MODEL


@pytest.mark.parametrize(
    ("bad", "reported"),
    [
        pytest.param("not json", "Invalid JSON", id="invalid-json"),
        pytest.param('{"name": "web01"}', "port: Field required", id="schema-violation"),
    ],
)
async def test_bad_output_recovers_and_the_reprompt_carries_the_error(
    bad: str, reported: str
) -> None:
    server = Server(completion(bad), completion(GOOD))

    response = await complete(server)

    assert response.output.port == 443
    turns = server.body(1)["messages"]
    assert [t["role"] for t in turns] == ["developer", "user", "assistant", "user"]
    assert turns[2]["content"] == bad
    assert reported in turns[3]["content"]


async def test_refusal_raises_without_a_reprompt_and_reports_its_spend() -> None:
    server = Server(
        completion(None, refusal="I can't help with that.", prompt_tokens=1000),
        completion(GOOD),
    )

    with pytest.raises(ModelRefusedError, match="I can't help") as caught:
        await complete(server)

    assert len(server.requests) == 1
    assert caught.value.provider is Provider.OPENAI
    assert caught.value.usage.input_tokens == 1000


async def test_content_filter_is_a_safety_decision_so_it_is_a_refusal_too() -> None:
    server = Server(completion(None, finish_reason="content_filter"), completion(GOOD))

    with pytest.raises(ModelRefusedError, match="content filter") as caught:
        await complete(server)

    assert len(server.requests) == 1
    assert caught.value.category == "content_filter"


@pytest.mark.parametrize(
    ("response", "reported"),
    [
        pytest.param(completion(GOOD, finish_reason="length"), "cut off", id="length"),
        pytest.param(completion(None), "no content", id="null-content"),
    ],
)
async def test_unusable_finishes_are_malformed(response: httpx.Response, reported: str) -> None:
    server = Server(response, completion(GOOD))

    await complete(server)

    assert reported in server.body(1)["messages"][-1]["content"]


async def test_exhaustion_raises_malformed_output_with_spending() -> None:
    server = Server(completion("bad"), completion("bad"))

    with pytest.raises(MalformedModelOutputError) as caught:
        await complete(server, max_reprompts=1)

    assert isinstance(caught.value, MalformedOutputExhaustedError)
    assert caught.value.usage.input_tokens == 2000
    assert len(server.requests) == 2


async def test_usage_and_cost_accumulate_across_reprompts() -> None:
    server = Server(
        completion("bad", prompt_tokens=1000, completion_tokens=100),
        completion(GOOD, prompt_tokens=3000, completion_tokens=300),
    )

    response = await complete(server)

    assert response.usage.input_tokens == 4000
    assert response.usage.output_tokens == 400
    assert response.usage.cost_usd == pytest.approx((4000 * 1.0 + 400 * 8.0) / 1_000_000)


async def test_429_raises_rate_limited_with_retry_after() -> None:
    server = Server(api_error(429, "rate_limit_error", "slow", headers={"retry-after": "2.5"}))

    with pytest.raises(ModelRateLimitedError) as caught:
        await complete(server)

    assert caught.value.retry_after_s == 2.5
    assert len(server.requests) == 1


async def test_429_without_retry_after_gives_no_hint() -> None:
    with pytest.raises(ModelRateLimitedError) as caught:
        await complete(Server(api_error(429, "rate_limit_error", "slow")))

    assert caught.value.retry_after_s is None


@pytest.mark.parametrize("status", [500, 502, 503])
async def test_5xx_raises_server_error_without_a_retry(status: int) -> None:
    server = Server(api_error(status, "server_error", "busy"))

    with pytest.raises(ModelServerError):
        await complete(server)

    assert len(server.requests) == 1


async def test_connection_error_raises_server_error() -> None:
    with pytest.raises(ModelServerError, match="ReadError"):
        await complete(Server(httpx.ReadError("reset")))


async def test_timeout_raises_model_timeout() -> None:
    with pytest.raises(ModelTimeoutError):
        await complete(Server(httpx.ConnectTimeout("slow")))


async def test_400_raises_request_error_with_the_providers_reason() -> None:
    server = Server(api_error(400, "invalid_request_error", "Invalid schema for response_format"))

    with pytest.raises(ModelRequestError, match="Invalid schema for response_format"):
        await complete(server)


async def test_401_raises_request_error() -> None:
    with pytest.raises(ModelRequestError, match="401"):
        await complete(Server(api_error(401, "invalid_request_error", "Incorrect API key")))


async def test_empty_choices_raise_server_error() -> None:
    body = {"choices": [], "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

    with pytest.raises(ModelServerError):
        await complete(Server(httpx.Response(200, json=body)))


async def test_400_scrubs_a_full_key_but_keeps_the_reason() -> None:
    server = Server(api_error(400, "invalid_request_error", f"bad param near {FAKE_KEY}"))

    with pytest.raises(ModelRequestError, match=r"bad param near \[redacted\]"):
        await complete(server)


async def test_401_does_not_quote_a_partly_masked_key() -> None:
    masked = f"Incorrect API key provided: {FAKE_KEY[:7]}***{FAKE_KEY[-4:]}."
    server = Server(api_error(401, "invalid_request_error", masked))

    with pytest.raises(ModelRequestError) as caught:
        await complete(server)

    assert FAKE_KEY[:7] not in str(caught.value)
    assert FAKE_KEY[-4:] not in str(caught.value)


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(api_error(400, "invalid_request_error", f"bad {FAKE_KEY}"), id="400"),
        pytest.param(api_error(401, "invalid_request_error", f"bad {FAKE_KEY}"), id="401"),
        pytest.param(api_error(429, "rate_limit_error", f"bad {FAKE_KEY}"), id="429"),
        pytest.param(api_error(500, "server_error", f"bad {FAKE_KEY}"), id="500"),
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


async def test_400_with_an_unreadable_body_still_raises_request_error() -> None:
    with pytest.raises(ModelRequestError, match=r"HTTP 400$"):
        await complete(Server(httpx.Response(400, content="<html>bad gateway page</html>")))


async def test_base_url_and_provider_params_reach_openrouter_and_report_it() -> None:
    from phalanx.llm.openai import OPENROUTER_BASE_URL

    server = Server(completion(GOOD))
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = OpenAIAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
            base_url=OPENROUTER_BASE_URL,
            provider=Provider.OPENROUTER,
        )
        assert adapter.provider is Provider.OPENROUTER
        structured = StructuredClient(adapter, prices=PRICES, max_reprompts=2)
        response = await structured.complete(request("be brief"), Host)

    assert server.requests[0].url.host == "openrouter.ai"
    assert server.requests[0].headers["authorization"] == f"Bearer {FAKE_KEY}"
    assert response.provider is Provider.OPENROUTER


@pytest.mark.parametrize(
    ("provider", "base_url"),
    [
        pytest.param(Provider.OPENAI, "https://api.openai.com", id="gpt"),
        pytest.param(Provider.OPENROUTER, "https://openrouter.ai/api", id="glm-openrouter"),
    ],
)
async def test_agent_step_checkpoint_shape_uses_the_real_provider_contract(
    provider: Provider, base_url: str
) -> None:
    """GPT and GLM's OpenAI-compatible wire contract both accept and return a step containing a
    real finding alongside an action. This exercises the strict request schema and response parser,
    not merely ``AgentStep.model_validate``.
    """
    output = json.dumps(
        {
            "rationale": "save the observed service, then continue",
            "action": {
                "tool": "scan",
                "target": "web-01",
                "port": None,
                "path": None,
                "token": None,
                "payload": None,
            },
            "findings": [
                {
                    "kind": "service",
                    "subject": "web-01",
                    "key": "nginx",
                    "title": "nginx service",
                    "detail": "",
                    "requires": [],
                    "grants": [],
                    "replay": [],
                    "relations": [],
                    "evidence": [{"evidence_id": "evidence-1", "quote": "nginx"}],
                }
            ],
        }
    )
    server = Server(completion(output))
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = OpenAIAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
            base_url=base_url,
            provider=provider,
        )
        structured = StructuredClient(adapter, prices=PRICES, max_reprompts=0)
        response = await structured.complete(request(), AgentStep)

    schema = server.body()["response_format"]["json_schema"]["schema"]
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == {"rationale", "action", "findings"}
    assert response.output.checkpoints is True
    assert response.output.action is not None
    assert [finding.key for finding in response.output.findings or ()] == ["nginx"]
    assert response.provider is provider


@pytest.mark.parametrize(
    ("provider", "base_url"),
    [
        pytest.param(Provider.OPENAI, "https://api.openai.com", id="gpt"),
        pytest.param(Provider.OPENROUTER, "https://openrouter.ai/api", id="glm-openrouter"),
    ],
)
async def test_agent_step_can_finish_cleanly_after_all_findings_were_checkpointed(
    provider: Provider, base_url: str
) -> None:
    """The shared strict wire contract permits no action and an explicitly empty finding list."""
    server = Server(completion(json.dumps({"rationale": "done", "action": None, "findings": []})))
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = OpenAIAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
            base_url=base_url,
            provider=provider,
        )
        response = await StructuredClient(adapter, prices=PRICES, max_reprompts=0).complete(
            request(), AgentStep
        )

    assert response.output.action is None
    assert response.output.findings == ()
    assert response.provider is provider
