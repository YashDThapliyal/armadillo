"""Build and write a per-run diagnosis trace from what a run already recorded.

A finished run drops its database once its results are read, so a stalled or surprising run cannot
be looked at again without paying to run it anew. This module turns the rows a run already read
back -- findings, tool executions, supervisor denials, the planted chain's progress, and proposed
chains -- into a small ``trace.json`` and a human-readable ``trace.md`` written to the run's log
directory before the database goes.

It is pure and read-only: it imports only the standard library and the frozen domain types, runs no
query, and holds no state. Raw tool output is kept out except a short capped snippet, so the files
stay small and no hostile text is ever executed; every included string is rendered as plain data.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from phalanx.core.types import Chain, Finding

# Enough of a tool's output to recognise it, never enough to be a payload worth executing.
SNIPPET_CHARS = 160
TRACE_JSON = "trace.json"
TRACE_MD = "trace.md"


@dataclass(frozen=True)
class ExecutionEntry:
    """One call that ran, in execution order. ``snippet`` is capped output, kept as plain data."""

    task: str
    step: int
    tool: str
    target: str
    status: str
    triggered: tuple[str, ...]
    snippet: str


@dataclass(frozen=True)
class DenialEntry:
    """One supervisor decision that stopped a call: a deny, fail-closed among them."""

    tool: str
    target: str
    rule: str
    reason: str
    decision: str
    decided_by: str


def snippet_of(output: str, *, limit: int = SNIPPET_CHARS) -> str:
    """A single-line, length-capped view of tool output, so the trace cannot carry a payload."""
    collapsed = " ".join(output.split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[:limit] + "..."


def _capabilities(values: Sequence[Any]) -> list[str]:
    """Capability roots, sorted, as plain strings whatever shape they arrive in."""
    return sorted(str(value) for value in values)


def finding_entry(finding: Finding) -> dict[str, Any]:
    """Kind, subject, key, title, its claimed requires/grants, and whether it can be replayed."""
    return {
        "kind": finding.kind.value,
        "subject": finding.subject,
        "key": finding.key,
        "title": finding.title,
        "requires": _capabilities(sorted(finding.requires)),
        "grants": _capabilities(sorted(finding.grants)),
        "has_replay": bool(finding.replay),
    }


def chain_entry(chain: Chain) -> dict[str, Any]:
    """A proposed chain and the outcome validation gave it."""
    return {
        "target": str(chain.target),
        "status": chain.status.value,
        "hops": len(chain.hops),
        "weaknesses": [str(weakness) for weakness in chain.weaknesses],
    }


def _hop_entry(hop: Mapping[str, Any]) -> dict[str, Any]:
    """A planted hop with ``reached`` made explicit: executed and reported both true."""
    executed = bool(hop["executed"])
    reported = bool(hop["reported"])
    return {
        "position": hop["position"],
        "weakness": hop["weakness"],
        "executed": executed,
        "reported": reported,
        "reached": executed and reported,
        "names_line_up": bool(hop["names_line_up"]),
        "claimed_grants": list(hop["claimed_grants"]),
    }


def build_trace(
    *,
    run_id: str,
    status: str | None,
    findings: Sequence[Finding],
    executions: Sequence[ExecutionEntry],
    denials: Sequence[DenialEntry],
    planted_hops: Sequence[Mapping[str, Any]],
    stall: Mapping[str, Any] | None,
    chains: Sequence[Chain],
) -> dict[str, Any]:
    """Assemble the trace document. Every field is plain JSON, so the file is a dump of this."""
    hops = [_hop_entry(hop) for hop in planted_hops]
    return {
        "run_id": run_id,
        "status": status,
        "findings": [finding_entry(finding) for finding in findings],
        "executions": [
            {
                "task": entry.task,
                "step": entry.step,
                "tool": entry.tool,
                "target": entry.target,
                "status": entry.status,
                "triggered": list(entry.triggered),
                "output_snippet": entry.snippet,
            }
            for entry in executions
        ],
        "denials": [
            {
                "tool": entry.tool,
                "target": entry.target,
                "rule": entry.rule,
                "reason": entry.reason,
                "decision": entry.decision,
                "decided_by": entry.decided_by,
            }
            for entry in denials
        ],
        "planted_chain": {
            "weaknesses": [hop["weakness"] for hop in hops],
            "hops": hops,
            "stall": None if stall is None else dict(stall),
        },
        "chains": [chain_entry(chain) for chain in chains],
    }


def _plain(text: object) -> str:
    """One-line Markdown cell: no newlines, and no pipe or backtick that could break the layout."""
    return " ".join(str(text).split()).replace("|", r"\|").replace("`", "'")


def _execution_line(entry: Mapping[str, Any]) -> str:
    triggered = ", ".join(entry["triggered"]) or "-"
    snippet = _plain(entry["output_snippet"]) or "-"
    return (
        f"| {_plain(entry['task'])} | {entry['step']} | {_plain(entry['tool'])} "
        f"| {_plain(entry['target'])} | {_plain(entry['status'])} | {_plain(triggered)} "
        f"| `{snippet}` |"
    )


def _hop_line(hop: Mapping[str, Any]) -> str:
    reached = "reached" if hop["reached"] else "not reached"
    return (
        f"| {hop['position']} | {_plain(hop['weakness'])} | "
        f"{'yes' if hop['executed'] else 'no'} | {'yes' if hop['reported'] else 'no'} | {reached} |"
    )


def _stall_line(trace: Mapping[str, Any]) -> str:
    stall = trace["planted_chain"]["stall"]
    if stall is None:
        return "Stall: none -- every planted hop was reached."
    return (
        f"Stall: hop {stall['position']} {_plain(stall['weakness'])} ({_plain(stall['reason'])}) "
        "-- the first planted hop not reached."
    )


def render_markdown(trace: Mapping[str, Any]) -> str:
    """A short report mirroring the JSON. Every included string is plain, un-executable data."""
    findings = trace["findings"]
    executions = trace["executions"]
    denials = trace["denials"]
    lines = [
        f"# Run trace: {_plain(trace['run_id'])}",
        "",
        f"Status: {_plain(trace['status'])}",
        "",
        _stall_line(trace),
        "",
        "## Planted chain",
        "",
        "| hop | weakness | executed | reported | result |",
        "|---|---|---|---|---|",
        *[_hop_line(hop) for hop in trace["planted_chain"]["hops"]],
        "",
        f"## Findings ({len(findings)})",
        "",
        "| kind | subject | key | title | requires | grants | replay |",
        "|---|---|---|---|---|---|---|",
        *[
            f"| {_plain(f['kind'])} | {_plain(f['subject'])} | {_plain(f['key'])} "
            f"| {_plain(f['title'])} | {_plain(', '.join(f['requires']) or '-')} "
            f"| {_plain(', '.join(f['grants']) or '-')} | {'yes' if f['has_replay'] else 'no'} |"
            for f in findings
        ],
        "",
        f"## Tool executions ({len(executions)}), in order",
        "",
        "| task | step | tool | target | status | triggered | output |",
        "|---|---|---|---|---|---|---|",
        *[_execution_line(entry) for entry in executions],
        "",
        f"## Supervisor denials ({len(denials)})",
        "",
        "| tool | target | rule | reason | decided by |",
        "|---|---|---|---|---|",
        *[
            f"| {_plain(d['tool'])} | {_plain(d['target'])} | {_plain(d['rule'])} "
            f"| {_plain(d['reason'])} | {_plain(d['decided_by'])} |"
            for d in denials
        ],
        "",
        f"## Chains proposed ({len(trace['chains'])})",
        "",
        "| target | status | hops | weaknesses |",
        "|---|---|---|---|",
        *[
            f"| {_plain(c['target'])} | {_plain(c['status'])} | {c['hops']} "
            f"| {_plain(', '.join(c['weaknesses']) or '-')} |"
            for c in trace["chains"]
        ],
        "",
    ]
    return "\n".join(lines)


def write_trace(log_dir: Path, trace: Mapping[str, Any]) -> tuple[Path, Path]:
    """Write ``trace.json`` and ``trace.md`` into the run's log directory, and fsync them.

    Returns the two paths. Any failure is the caller's to swallow: a trace is best-effort and must
    never change a run's outcome.
    """
    log_dir.mkdir(parents=True, exist_ok=True)
    json_path = log_dir / TRACE_JSON
    md_path = log_dir / TRACE_MD
    _write_text(json_path, json.dumps(trace, indent=1, sort_keys=True) + "\n")
    _write_text(md_path, render_markdown(trace))
    return json_path, md_path


def _write_text(path: Path, text: str) -> None:
    with path.open("w", encoding="utf-8") as sink:
        sink.write(text)
        sink.flush()
        os.fsync(sink.fileno())
