"""Merge a real run's per-process reply captures into one ScriptedModelClient script.

Each worker writes a ``replies-<pid>.jsonl`` capture file (see ``llm.recording``). This reads them
all and folds them into the script shape the scripted client loads: ``role -> script_key ->
ordered replies``. Each ``(role, script_key)`` names one task, handled by one worker, so all of its
lines come from a single file in call order; files are read in sorted order so the merge is
deterministic. The result, written as ``replay_script.json`` beside ``trace.json``, replays the run
exactly with ``scripts/run.py --mode scripted --script <that file>``. Pure, standard library only.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

CAPTURE_GLOB = "replies-*.jsonl"
REPLAY_SCRIPT_NAME = "replay_script.json"


def _reply_of(record: dict[str, Any]) -> dict[str, Any]:
    reply: dict[str, Any] = {"output": record["output"]}
    if record.get("usage") is not None:
        reply["usage"] = record["usage"]
    return reply


def merge_captures(log_dir: Path) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """The scripted-script mapping built from every capture file in ``log_dir``, in call order."""
    script: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for path in sorted(log_dir.glob(CAPTURE_GLOB)):
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line:
                continue
            record = json.loads(line)
            script[record["role"]][record["script_key"]].append(_reply_of(record))
    return {role: dict(by_key) for role, by_key in script.items()}


def write_replay_script(log_dir: Path) -> Path | None:
    """Write ``replay_script.json`` from the captures, or return None when there are none."""
    script = merge_captures(log_dir)
    if not script:
        return None
    destination = log_dir / REPLAY_SCRIPT_NAME
    destination.write_text(json.dumps(script, indent=1, sort_keys=True), encoding="utf-8")
    return destination


def load_replay_script(directory: Path) -> dict[str, Any] | None:
    """The replay script in ``directory`` parsed back to a mapping, or None if there is none."""
    path = directory / REPLAY_SCRIPT_NAME
    if not path.is_file():
        return None
    parsed: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return parsed


def reasoning_entries(script: dict[str, Any]) -> list[dict[str, Any]]:
    """One plain-text entry per recorded reply, for a transcript panel: role, key, step, text.

    ``text`` is the model's own ``rationale`` string when it has one, else the whole reply output
    rendered as sorted JSON. It is always a plain string with no markup; a viewer must show it as
    text, never as HTML, because it is verbatim model output. Ordered by role, then key, then step,
    so the same script always yields the same transcript.
    """
    entries: list[dict[str, Any]] = []
    for role in sorted(script):
        by_key = script[role]
        for key in sorted(by_key):
            for step, reply in enumerate(by_key[key]):
                output = reply.get("output") or {}
                rationale = output.get("rationale")
                text = (
                    rationale
                    if isinstance(rationale, str) and rationale.strip()
                    else json.dumps(output, indent=1, sort_keys=True)
                )
                entries.append({"role": role, "script_key": key, "step": step, "text": text})
    return entries
