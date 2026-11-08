"""The direct Z.ai (GLM) integration over mocked HTTP: it reuses the OpenAI adapter in JSON-object
mode against Z.ai's own endpoint, attributes the Z.ai provider, bills at GLM rates, and treats a
content-safety refusal as terminal."""

import json
from collections.abc import Callable

import httpx
import pytest
from pydantic import BaseModel, SecretStr

from phalanx.core.types import RunId
from phalanx.llm.client import ModelPrice, ModelRefusedError, StructuredClient
from phalanx.llm.interface import Message, ModelRequest, ModelResponse, ModelRole, Provider
from phalanx.llm.openai import (
    JSON_OBJECT,
    ZAI_BASE_URL,
    ZAI_COMPLETIONS_PATH,
    OpenAIAdapter,
)

FAKE_KEY = "zai-test-NOT-A-REAL-KEY-0123456789"
MODEL = "glm-5.3"
PRICES = {MODEL: ModelPrice(input_usd_per_mtok=1.40, output_usd_per_mtok=4.40)}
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
    finish_reason: str = "stop",
    prompt_tokens: int = 1000,
    completion_tokens: int = 200,
) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-z",
            "object": "chat.completion",
            "model": MODEL,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content, "refusal": None},
                    "finish_reason": finish_reason,
                }
            ],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
                "prompt_tokens_details": {"cached_tokens": 800},
            },
        },
    )


class Server:
    def __init__(self, *responses: httpx.Response) -> None:
        self._responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._responses.pop(0)

    def body(self, index: int = 0) -> dict:
        return json.loads(self.requests[index].content)


def _request(system: str = "be brief") -> ModelRequest:
    return ModelRequest(
        run_id=RunId("run-1"),
        role=ModelRole.SPECIALIST,
        system=system,
        messages=(Message(role="user", content="scan"),),
        max_output_tokens=512,
    )


async def _complete(server: Handler, *, reasoning_effort: str | None = None) -> ModelResponse[Host]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        adapter = OpenAIAdapter(
            client=http,
            api_key=SecretStr(FAKE_KEY),
            model=MODEL,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
            base_url=ZAI_BASE_URL,
            provider=Provider.ZAI,
            completions_path=ZAI_COMPLETIONS_PATH,
            structured_output=JSON_OBJECT,
            reasoning_effort=reasoning_effort,
        )
        return await StructuredClient(adapter, prices=PRICES, max_reprompts=0).complete(
            _request(), Host
        )


async def test_request_hits_the_zai_endpoint_in_json_object_mode_with_the_schema_stated() -> None:
    server = Server(completion(GOOD))

    response = await _complete(server)

    sent = server.requests[0]
    assert str(sent.url) == "https://api.z.ai/api/paas/v4/chat/completions"
    assert sent.headers["authorization"] == f"Bearer {FAKE_KEY}"
    body = server.body()
    assert body["model"] == MODEL
    # JSON mode (not server-side json_schema, which GLM does not enforce), schema stated to model.
    assert body["response_format"] == {"type": "json_object"}
    developer = [m["content"] for m in body["messages"] if m["role"] == "developer"]
    assert any("JSON schema" in text for text in developer)
    assert any('"port"' in text for text in developer), "the exact schema is stated to the model"
    assert response.provider is Provider.ZAI
    assert response.output == Host(name="web01", port=443)


async def test_usage_is_billed_at_glm_rates_with_cached_counted_as_full_input() -> None:
    server = Server(completion(GOOD, prompt_tokens=1_000_000, completion_tokens=0))

    response = await _complete(server)

    # 1M input tokens at $1.40/M; the 800 cached tokens reported are still billed as full input.
    assert float(response.usage.cost_usd) == pytest.approx(1.40)
    assert response.provider is Provider.ZAI


async def test_reasoning_effort_is_sent_only_when_configured() -> None:
    off = Server(completion(GOOD))
    await _complete(off)
    assert "reasoning_effort" not in off.body()

    on = Server(completion(GOOD))
    await _complete(on, reasoning_effort="high")
    assert on.body()["reasoning_effort"] == "high"


async def test_a_content_safety_refusal_is_terminal() -> None:
    server = Server(completion(None, finish_reason="content_filter"))

    with pytest.raises(ModelRefusedError) as caught:
        await _complete(server)
    assert caught.value.category == "content_filter"
    # No second request: a refusal is never re-prompted or re-routed.
    assert len(server.requests) == 1
