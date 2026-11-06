"""Record each model reply so a real run can be replayed later with no model calls.

A real run's whole point for a demo is to show what the real models said and did. The event log
keeps only a short summary of each step, so it cannot drive a faithful replay. This wrapper sits
in front of any :class:`ModelClient` and appends every completed reply, verbatim, to a per-process
JSONL file. A later step merges those files into a :class:`ScriptedModelClient` script, so
re-running the saved run in scripted mode reproduces it exactly, deterministically and for free.

Only successful replies are recorded. The router handles retries and failover beneath this wrapper,
so the loop makes exactly one ``complete`` call per step and we record exactly one reply per step,
which is what the scripted client replays in order. A step that ends in a terminal error records
nothing and fails the task, so a captured script is of a run whose recorded steps all succeeded.
"""

from __future__ import annotations

import json
from pathlib import Path

from pydantic import BaseModel

from phalanx.llm.interface import ModelRequest, ModelResponse


class RecordingModelClient:
    """Delegates to ``inner`` and appends each reply to ``path`` as one JSON line.

    Each line includes the role, routing key, script key, actual provider/model, output, and usage.
    The replay builder ignores the attribution fields, while the capture remains sufficient to
    explain a heterogeneous run. The file is opened, appended, and closed per call and the write
    happens only after the inner call returns, so a killed worker keeps every reply it had already
    captured and never records a reply it did not receive.
    """

    def __init__(self, inner: object, path: Path) -> None:
        self._inner = inner
        self._path = path

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        response: ModelResponse[T] = await self._inner.complete(request, schema)  # type: ignore[attr-defined]
        line = json.dumps(
            {
                "role": request.role.value,
                "routing_key": request.routing_key,
                "script_key": request.script_key,
                "provider": response.provider.value,
                "model": response.model,
                "output": response.output.model_dump(mode="json"),
                "usage": response.usage.model_dump(mode="json"),
            },
            sort_keys=True,
        )
        with self._path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        return response
