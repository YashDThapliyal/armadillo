"""WP-D.3: the scripted client is deterministic under concurrency and retries."""

import asyncio
import random
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
)
from phalanx.core.types import RunId
from phalanx.llm.interface import Message, ModelClient, ModelRequest, ModelRole, Provider
from phalanx.llm.scripted import ScriptedModelClient

FIXTURE = Path(__file__).parent.parent / "fixtures" / "scripts" / "example.yaml"


class Finding(BaseModel):
    summary: str
    confidence: float


def _request(
    key: str = "k", role: ModelRole = ModelRole.SPECIALIST, assistant_turns: int = 0
) -> ModelRequest:
    messages: list[Message] = [Message(role="user", content="go")]
    for i in range(assistant_turns):
        messages += [
            Message(role="assistant", content=f"a{i}"),
            Message(role="user", content=f"u{i}"),
        ]
    return ModelRequest(
        run_id=RunId("r"),
        role=role,
        system="s",
        messages=tuple(messages),
        max_output_tokens=10,
        script_key=key,
    )


def _script(replies: list[dict[str, Any]], key: str = "k") -> dict[str, Any]:
    return {"specialist": {key: replies}}


def _ok(n: int) -> dict[str, Any]:
    return {"output": {"summary": f"s{n}", "confidence": 0.5}}


def test_satisfies_model_client_protocol() -> None:
    client: ModelClient = ScriptedModelClient(_script([_ok(0)]))
    assert hasattr(client, "complete")


async def test_reply_selected_by_assistant_message_count() -> None:
    client = ScriptedModelClient(_script([_ok(0), _ok(1), _ok(2)]))
    got = [
        (await client.complete(_request(assistant_turns=n), Finding)).output.summary
        for n in range(3)
    ]
    assert got == ["s0", "s1", "s2"]


async def test_response_metadata_and_usage_from_fixture_file() -> None:
    client = ScriptedModelClient.from_file(FIXTURE)
    first = await client.complete(_request("probe-web"), Finding)
    assert first.provider is Provider.SCRIPTED
    assert first.model == "scripted"
    assert first.output.summary == "found login page"
    assert (first.usage.input_tokens, first.usage.output_tokens) == (120, 40)
    assert first.usage.cost_usd == 0.002
    other = await client.complete(_request("sweep-dmz", ModelRole.RECON), Finding)
    assert other.usage.input_tokens == 0
    assert other.usage.cost_usd == 0.0


async def test_same_request_same_reply_every_time() -> None:
    client = ScriptedModelClient(_script([_ok(0), _ok(1)]))
    first = await client.complete(_request(assistant_turns=1), Finding)
    again = await client.complete(_request(assistant_turns=1), Finding)
    assert first == again
    assert first.output.summary == "s1"


async def test_retried_conversation_replays_same_replies() -> None:
    client = ScriptedModelClient(_script([_ok(0), _ok(1)]))
    attempt_one = [await client.complete(_request(assistant_turns=n), Finding) for n in (0, 1)]
    attempt_two = [await client.complete(_request(assistant_turns=n), Finding) for n in (0, 1)]
    assert attempt_one == attempt_two


async def test_many_concurrent_shuffled_callers_get_position_correct_replies() -> None:
    depth = 5
    client = ScriptedModelClient(_script([_ok(i) for i in range(depth)]))
    positions = [n for _ in range(40) for n in range(depth)]
    random.Random(7).shuffle(positions)  # noqa: S311

    async def call(n: int) -> str:
        await asyncio.sleep(random.Random(n).random() * 0.001)  # noqa: S311
        return (await client.complete(_request(assistant_turns=n), Finding)).output.summary

    results = await asyncio.gather(*(call(n) for n in positions))
    assert results == [f"s{n}" for n in positions]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("timeout", ModelTimeoutError),
        ("rate_limited", ModelRateLimitedError),
        ("server_error", ModelServerError),
        ("malformed", MalformedModelOutputError),
    ],
)
async def test_injected_errors_map_to_typed_errors(name: str, expected: type[Exception]) -> None:
    client = ScriptedModelClient(_script([{"error": name}]))
    with pytest.raises(expected):
        await client.complete(_request(), Finding)


async def test_error_then_success_sequence() -> None:
    client = ScriptedModelClient(_script([{"error": "timeout"}, _ok(1)]))
    with pytest.raises(ModelTimeoutError):
        await client.complete(_request(), Finding)
    ok = await client.complete(_request(assistant_turns=1), Finding)
    assert ok.output.summary == "s1"


async def test_missing_key_names_role_and_key() -> None:
    client = ScriptedModelClient(_script([_ok(0)]))
    with pytest.raises(ModelRequestError, match=r"specialist.*nope"):
        await client.complete(_request("nope"), Finding)


async def test_missing_role_fails_loudly() -> None:
    client = ScriptedModelClient(_script([_ok(0)]))
    with pytest.raises(ModelRequestError, match=r"judge.*'k'"):
        await client.complete(_request("k", ModelRole.JUDGE), Finding)


async def test_overrun_raises_request_error() -> None:
    client = ScriptedModelClient(_script([_ok(0)]))
    with pytest.raises(ModelRequestError, match=r"overrun.*specialist.*'k'"):
        await client.complete(_request(assistant_turns=1), Finding)


async def test_schema_mismatch_raises_malformed() -> None:
    client = ScriptedModelClient(_script([{"output": {"summary": "x"}}]))
    with pytest.raises(MalformedModelOutputError, match="Finding"):
        await client.complete(_request(), Finding)


@pytest.mark.parametrize(
    "bad",
    [
        {"specialist": {"k": [{"output": {}, "error": "timeout"}]}},
        {"specialist": {"k": [{}]}},
        {"specialist": {"k": [{"error": "explode"}]}},
        {"specialist": {"k": []}},
        {"wizard": {"k": [{"error": "timeout"}]}},
        {"specialist": {"k": [{"output": {}, "bogus": 1}]}},
        ["not", "a", "mapping"],
    ],
)
def test_invalid_scripts_rejected_at_load(bad: object) -> None:
    with pytest.raises(ModelRequestError, match="invalid script"):
        ScriptedModelClient(bad)


def test_json_script_and_bad_files(tmp_path: Path) -> None:
    good = tmp_path / "s.json"
    good.write_text('{"specialist": {"k": [{"error": "timeout"}]}}')
    ScriptedModelClient.from_file(good)
    for name, text in (("s.txt", "{}"), ("bad.json", "{oops"), ("list.yaml", "- 1")):
        path = tmp_path / name
        path.write_text(text)
        with pytest.raises(ModelRequestError):
            ScriptedModelClient.from_file(path)
    with pytest.raises(ModelRequestError):
        ScriptedModelClient.from_file(tmp_path / "missing.yaml")
