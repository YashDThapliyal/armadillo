"""StructuredClient behavior against a fake adapter, plus the helpers both adapters share."""

import asyncio
import json
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import BaseModel, Field, SecretStr

from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    PermanentError,
)
from phalanx.core.types import RunId
from phalanx.llm.client import (
    AdapterReply,
    LongPromptPrice,
    MalformedOutputExhaustedError,
    ModelPrice,
    ModelRefusedError,
    StructuredClient,
    UnpricedModelError,
    checked_api_key,
    post_json,
    strict_schema,
)
from phalanx.llm.interface import Message, ModelClient, ModelRequest, ModelRole, Provider, Usage

MODEL = "fake-model"
PRICES = {MODEL: ModelPrice(input_usd_per_mtok=2.0, output_usd_per_mtok=10.0)}
VALID = '{"name": "web01", "port": 443}'
TIMEOUT = httpx.Timeout(5.0)
DEADLINE_S = 30.0


class Host(BaseModel):
    name: str
    port: int = Field(ge=1)


class FakeAdapter:
    """Replays replies or raises errors in order, and records what it was sent."""

    def __init__(self, *script: AdapterReply | Exception) -> None:
        self._script = list(script)
        self.calls: list[dict[str, Any]] = []

    @property
    def provider(self) -> Provider:
        return Provider.SCRIPTED

    @property
    def model(self) -> str:
        return MODEL

    def build_body(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> bytes:
        return b"{}"

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        self.calls.append(
            {
                "system": system,
                "messages": messages,
                "schema": schema,
                "max_output_tokens": max_output_tokens,
            }
        )
        step = self._script.pop(0)
        if isinstance(step, Exception):
            raise step
        return step


def reply(text: str, *, reason: str | None = None, tokens: int = 100) -> AdapterReply:
    usage = Usage(input_tokens=tokens, output_tokens=tokens // 2)
    return AdapterReply(text=text, usage=usage, malformed_reason=reason)


def request() -> ModelRequest:
    return ModelRequest(
        run_id=RunId("run-1"),
        role=ModelRole.RECON,
        system="be brief",
        messages=(Message(role="user", content="scan"),),
        max_output_tokens=256,
    )


def client(adapter: FakeAdapter, max_reprompts: int = 2) -> StructuredClient:
    return StructuredClient(adapter, prices=PRICES, max_reprompts=max_reprompts)


async def test_satisfies_the_model_client_contract_and_parses_output() -> None:
    adapter = FakeAdapter(reply(VALID))
    model_client: ModelClient = client(adapter)

    response = await model_client.complete(request(), Host)

    assert response.output == Host(name="web01", port=443)
    assert response.provider is Provider.SCRIPTED
    assert response.model == MODEL
    assert adapter.calls[0]["schema"] == Host.model_json_schema()
    assert adapter.calls[0]["max_output_tokens"] == 256
    assert adapter.calls[0]["system"] == "be brief"


async def test_cost_comes_from_the_supplied_price_table() -> None:
    response = await client(FakeAdapter(reply(VALID, tokens=1_000_000))).complete(request(), Host)

    assert response.usage == Usage(input_tokens=1_000_000, output_tokens=500_000, cost_usd=7.0)


@pytest.mark.parametrize(
    ("bad_output", "reported"),
    [
        pytest.param("not json", "Invalid JSON", id="invalid-json"),
        pytest.param('{"name": "web01"}', "port: Field required", id="missing-field"),
        pytest.param(
            '{"name": "web01", "port": 0}', "port: Input should be greater", id="constraint"
        ),
    ],
)
async def test_bad_output_is_reprompted_with_the_validation_error(
    bad_output: str, reported: str
) -> None:
    adapter = FakeAdapter(reply(bad_output), reply(VALID))

    response = await client(adapter).complete(request(), Host)

    assert response.output.name == "web01"
    original, assistant, correction = adapter.calls[1]["messages"]
    assert original.content == "scan"
    assert (assistant.role, assistant.content) == ("assistant", bad_output)
    assert correction.role == "user"
    assert reported in correction.content


async def test_adapter_reported_problem_is_reprompted_even_if_the_text_is_valid() -> None:
    adapter = FakeAdapter(reply(VALID, reason="the output was cut off"), reply(VALID))

    await client(adapter).complete(request(), Host)

    assert "the output was cut off" in adapter.calls[1]["messages"][-1].content


async def test_refusal_raises_at_once_without_a_reprompt_and_reports_its_spend() -> None:
    refused = AdapterReply(
        text="",
        usage=Usage(input_tokens=1000, output_tokens=10),
        refusal_reason="out of scope",
        refusal_category="cyber",
    )
    adapter = FakeAdapter(refused, reply(VALID))

    with pytest.raises(ModelRefusedError, match="out of scope") as caught:
        await client(adapter).complete(request(), Host)

    assert len(adapter.calls) == 1
    assert isinstance(caught.value, PermanentError)
    assert not isinstance(caught.value, MalformedModelOutputError)
    assert caught.value.usage == Usage(
        input_tokens=1000, output_tokens=10, cost_usd=(1000 * 2.0 + 10 * 10.0) / 1_000_000
    )
    assert caught.value.category == "cyber"
    assert caught.value.provider is Provider.SCRIPTED
    assert caught.value.model == MODEL


async def test_refusal_during_a_reprompt_reports_the_earlier_attempts_too() -> None:
    refused = AdapterReply(
        text="", usage=Usage(input_tokens=500, output_tokens=0), refusal_reason="no"
    )
    adapter = FakeAdapter(reply("bad", tokens=100), refused)

    with pytest.raises(ModelRefusedError) as caught:
        await client(adapter).complete(request(), Host)

    assert caught.value.usage.input_tokens == 600
    assert caught.value.usage.output_tokens == 50


def test_long_prompt_rates_apply_to_input_and_output_only_past_the_threshold() -> None:
    price = ModelPrice(
        input_usd_per_mtok=0.10,
        output_usd_per_mtok=0.50,
        long_prompt=LongPromptPrice(
            above_input_tokens=100_000, input_usd_per_mtok=0.50, output_usd_per_mtok=2.50
        ),
    )

    assert price.cost_usd(input_tokens=100_000, output_tokens=1000) == Decimal("0.0105")
    assert price.cost_usd(input_tokens=100_001, output_tokens=1000) == Decimal("0.0525005")


async def test_each_attempt_is_priced_on_its_own_prompt_length() -> None:
    prices = {
        MODEL: ModelPrice(
            input_usd_per_mtok=1.0,
            output_usd_per_mtok=1.0,
            long_prompt=LongPromptPrice(
                above_input_tokens=1000, input_usd_per_mtok=10.0, output_usd_per_mtok=10.0
            ),
        )
    }
    adapter = FakeAdapter(reply("bad", tokens=800), reply(VALID, tokens=800))

    response = await StructuredClient(adapter, prices=prices, max_reprompts=1).complete(
        request(), Host
    )

    assert response.usage.cost_usd == pytest.approx(2 * (800 + 400) / 1_000_000)


async def test_empty_output_adds_no_empty_assistant_turn() -> None:
    adapter = FakeAdapter(reply(" \n", reason="no tool call"), reply(VALID))

    await client(adapter).complete(request(), Host)

    assert [m.role for m in adapter.calls[1]["messages"]] == ["user", "user"]


async def test_reprompts_keep_every_earlier_turn() -> None:
    adapter = FakeAdapter(reply("bad one"), reply("bad two"), reply(VALID))

    await client(adapter).complete(request(), Host)

    contents = [m.content for m in adapter.calls[2]["messages"]]
    assert contents[1] == "bad one"
    assert contents[3] == "bad two"
    assert len(contents) == 5


async def test_usage_and_cost_accumulate_across_reprompts() -> None:
    adapter = FakeAdapter(reply("bad", tokens=1000), reply(VALID, tokens=3000))

    response = await client(adapter).complete(request(), Host)

    assert response.usage.input_tokens == 4000
    assert response.usage.output_tokens == 2000
    assert response.usage.cost_usd == pytest.approx((4000 * 2.0 + 2000 * 10.0) / 1_000_000)


async def test_exhaustion_raises_after_the_limit_and_reports_what_was_spent() -> None:
    adapter = FakeAdapter(reply("bad"), reply("bad"), reply("bad"))

    with pytest.raises(MalformedModelOutputError, match="Invalid JSON") as caught:
        await client(adapter, max_reprompts=2).complete(request(), Host)

    assert len(adapter.calls) == 3
    assert isinstance(caught.value, MalformedOutputExhaustedError)
    assert caught.value.usage.input_tokens == 300
    assert caught.value.usage.cost_usd > 0


async def test_zero_reprompts_means_one_attempt() -> None:
    adapter = FakeAdapter(reply("bad"))

    with pytest.raises(MalformedModelOutputError):
        await client(adapter, max_reprompts=0).complete(request(), Host)

    assert len(adapter.calls) == 1


def test_negative_reprompts_are_refused() -> None:
    with pytest.raises(ValueError, match="max_reprompts"):
        client(FakeAdapter(), max_reprompts=-1)


def test_unpriced_model_is_a_permanent_error_at_construction() -> None:
    with pytest.raises(UnpricedModelError, match=MODEL) as caught:
        StructuredClient(FakeAdapter(), prices={}, max_reprompts=1)

    assert isinstance(caught.value, PermanentError)


@pytest.mark.parametrize(
    "error",
    [
        ModelTimeoutError("slow"),
        ModelRateLimitedError("busy", retry_after_s=3.0),
        ModelServerError("down"),
        ModelRequestError("bad"),
    ],
)
async def test_provider_errors_propagate_unchanged_without_a_retry(error: Exception) -> None:
    adapter = FakeAdapter(error)

    with pytest.raises(type(error)) as caught:
        await client(adapter).complete(request(), Host)

    assert caught.value is error
    assert len(adapter.calls) == 1


async def test_transient_error_during_a_reprompt_propagates_unchanged() -> None:
    error = ModelServerError("down")
    adapter = FakeAdapter(reply("bad"), error)

    with pytest.raises(ModelServerError) as caught:
        await client(adapter).complete(request(), Host)

    assert caught.value is error


class Inner(BaseModel):
    default: str = "property named like a keyword"


class Outer(BaseModel):
    label: str = Field(default="x", min_length=1, max_length=9, pattern="^x")
    count: int = Field(default=1, ge=0, le=5)
    tags: frozenset[str] = Field(default=frozenset(), max_length=3)
    note: str | None = None
    inner: Inner = Field(default_factory=Inner, description="a nested model")
    inners: list[Inner] = Field(default_factory=list)


def _objects(schema: Any) -> list[dict[str, Any]]:
    if isinstance(schema, list):
        return [found for item in schema for found in _objects(item)]
    if not isinstance(schema, dict):
        return []
    own = [schema] if schema.get("type") == "object" else []
    return own + [found for value in schema.values() for found in _objects(value)]


def test_strict_schema_closes_and_requires_every_object_including_nested_ones() -> None:
    result = strict_schema(Outer.model_json_schema())

    objects = _objects(result)
    assert len(objects) >= 2
    for found in objects:
        assert found["additionalProperties"] is False
        assert set(found["required"]) == set(found["properties"])


def test_strict_schema_removes_unsupported_keywords_but_not_properties_named_like_them() -> None:
    result = strict_schema(Outer.model_json_schema())

    wire = json.dumps(result)
    for keyword in ("minLength", "maxLength", "pattern", "minimum", "maximum", "uniqueItems"):
        assert f'"{keyword}"' not in wire
    assert "default" in result["$defs"]["Inner"]["properties"]
    assert "default" not in result["$defs"]["Inner"]["properties"]["default"]


def test_strict_schema_leaves_only_the_reference_beside_a_ref() -> None:
    result = strict_schema(Outer.model_json_schema())

    assert result["properties"]["inner"] == {"$ref": "#/$defs/Inner"}


def test_strict_schema_turns_one_of_into_any_of() -> None:
    result = strict_schema({"oneOf": [{"type": "string"}, {"type": "integer"}]})

    assert result == {"anyOf": [{"type": "string"}, {"type": "integer"}]}


def test_strict_schema_does_not_close_open_maps() -> None:
    open_map = {"type": "object", "additionalProperties": {"type": "integer"}}

    assert strict_schema(open_map) == open_map


def test_strict_schema_does_not_mutate_its_input() -> None:
    schema = Outer.model_json_schema()
    before = json.dumps(schema, sort_keys=True)

    strict_schema(schema)

    assert json.dumps(schema, sort_keys=True) == before


@pytest.mark.parametrize("bad_key", ["", "with space", "new\nline", "naïve"])
def test_key_that_cannot_be_a_header_is_refused_without_quoting_it(bad_key: str) -> None:
    with pytest.raises(ModelRequestError) as caught:
        checked_api_key(SecretStr(bad_key))

    if bad_key:
        assert bad_key not in str(caught.value)


async def test_every_request_carries_the_supplied_timeout() -> None:
    seen: list[dict[str, float | None]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req.extensions["timeout"])
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        await post_json(
            http,
            provider=Provider.OPENAI,
            url="https://example.test/x",
            headers={},
            body=b"{}",
            http_timeout=httpx.Timeout(3.0, connect=1.5),
            deadline_s=DEADLINE_S,
            api_key=SecretStr("k"),
        )

    assert seen == [{"connect": 1.5, "read": 3.0, "write": 3.0, "pool": 3.0}]


async def test_cancellation_propagates_out_of_a_call_in_flight() -> None:
    started = asyncio.Event()

    async def handler(_: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        task = asyncio.create_task(
            post_json(
                http,
                provider=Provider.OPENAI,
                url="https://example.test/x",
                headers={},
                body=b"{}",
                http_timeout=TIMEOUT,
                deadline_s=DEADLINE_S,
                api_key=SecretStr("k"),
            )
        )
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert task.cancelled()
