"""Recording a run's model replies and merging them into a replay script."""

from __future__ import annotations

import json
from pathlib import Path

from pydantic import BaseModel

from phalanx.core.types import RunId
from phalanx.llm.interface import (
    Message,
    ModelRequest,
    ModelResponse,
    ModelRole,
    Provider,
    Usage,
)
from phalanx.llm.recording import RecordingModelClient
from phalanx.orchestrator.replay_capture import (
    REPLAY_SCRIPT_NAME,
    merge_captures,
    write_replay_script,
)


class _Out(BaseModel):
    rationale: str


class _FakeInner:
    """Returns a fixed reply whose output echoes the request's script_key, and counts calls."""

    def __init__(self) -> None:
        self.calls = 0

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        self.calls += 1
        output = schema.model_validate({"rationale": f"said for {request.script_key}"})
        return ModelResponse(
            output=output,
            usage=Usage(input_tokens=1, output_tokens=2),
            provider=Provider.OPENAI,
            model="m",
        )


def _request(role: ModelRole, key: str) -> ModelRequest:
    return ModelRequest(
        run_id=RunId("r"),
        role=role,
        system="s",
        messages=(Message(role="user", content="hi"),),
        max_output_tokens=16,
        script_key=key,
    )


class TestRecordingModelClient:
    async def test_it_delegates_and_appends_one_json_line_per_reply(self, tmp_path: Path) -> None:
        inner = _FakeInner()
        path = tmp_path / "replies-123.jsonl"
        client = RecordingModelClient(inner, path)
        r1 = await client.complete(_request(ModelRole.RECON, "k1"), _Out)
        await client.complete(_request(ModelRole.RECON, "k1"), _Out)
        assert inner.calls == 2
        assert r1.output.rationale == "said for k1"
        lines = path.read_text(encoding="utf-8").splitlines()
        assert len(lines) == 2
        first = json.loads(lines[0])
        assert first["role"] == "recon"
        assert first["script_key"] == "k1"
        assert first["output"] == {"rationale": "said for k1"}
        assert first["usage"]["output_tokens"] == 2


class TestMerge:
    def test_it_folds_capture_files_into_the_script_shape_in_order(self, tmp_path: Path) -> None:
        (tmp_path / "replies-1.jsonl").write_text(
            json.dumps({"role": "recon", "script_key": "k", "output": {"rationale": "a"}})
            + "\n"
            + json.dumps({"role": "recon", "script_key": "k", "output": {"rationale": "b"}})
            + "\n",
            encoding="utf-8",
        )
        (tmp_path / "replies-2.jsonl").write_text(
            json.dumps({"role": "chainer", "script_key": "", "output": {"rationale": "c"}}) + "\n",
            encoding="utf-8",
        )
        script = merge_captures(tmp_path)
        assert [r["output"]["rationale"] for r in script["recon"]["k"]] == ["a", "b"]
        assert script["chainer"][""][0]["output"] == {"rationale": "c"}

    def test_write_replay_script_round_trips_through_the_scripted_client(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / "replies-1.jsonl").write_text(
            json.dumps(
                {
                    "role": "recon",
                    "script_key": "k",
                    "output": {"rationale": "a"},
                    "usage": {"input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        written = write_replay_script(tmp_path)
        assert written is not None
        assert written.name == REPLAY_SCRIPT_NAME
        from phalanx.llm.scripted import ScriptedModelClient

        # The written file loads as a valid script for the replay engine.
        ScriptedModelClient.from_file(written)

    def test_no_captures_writes_nothing(self, tmp_path: Path) -> None:
        assert write_replay_script(tmp_path) is None
        assert not (tmp_path / REPLAY_SCRIPT_NAME).exists()
