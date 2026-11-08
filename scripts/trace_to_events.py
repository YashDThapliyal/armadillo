"""Rebuild a replayable UI event stream from a saved run's trace.json.

The live event log lives in Postgres and is dropped when a run ends, but each run keeps a trace.json
on disk. This reconstructs the events the UI needs (workers, tasks, tools, decisions, nodes, chain)
from that trace so an old run can be replayed in the new UI. Worker assignment, agent roles and
timing are approximated, since the trace does not record them. What the run reported is not: a host
appears only once an agent targeted it, nothing is marked compromised, a decision appears only if
the trace recorded a denial, and a chain is emitted only if the run itself reported one. The scenario's planted chain is ground truth for scoring, so it
must never reach the board. Prefer exporting the real event log when the run's database was kept.

Usage: python -I scripts/trace_to_events.py <run-dir> [out.jsonl]
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
SCENARIO = ROOT / "scenarios" / "acme_corp.yaml"
METADATA = ROOT / "scenarios" / "acme_corp.metadata.yaml"
CHECKPOINTS = ROOT / "docs" / "checkpoints" / "real_runs.jsonl"
WORKERS = 5
ROLE_BY_TOOL = {
    "scan": "recon",
    "http_get": "specialist",
    "read_file": "specialist",
    "use_token": "chainer",
    "submit_job": "chainer",
    "query_db": "validator",
}


def load_maps() -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    scenario = yaml.safe_load(SCENARIO.read_text())
    host_zone, service_host = {}, {}
    for host in scenario.get("hosts", []):
        hid = host["id"]
        host_zone[hid] = host.get("zone", "internal")
        for svc in host.get("services", []):
            service_host[svc["name"]] = hid
    meta = yaml.safe_load(METADATA.read_text())
    weakness_host = {}
    for name, d in meta.get("weakness_details", {}).items():
        weakness_host[name] = (
            d.get("target_host") or service_host.get(d.get("service", "")) or d.get("via_host")
        )
    return host_zone, service_host, weakness_host


class Stream:
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self.seq = 0
        self.t0 = datetime(2026, 1, 1, tzinfo=UTC)
        self.out: list[dict] = []

    def emit(self, type_: str, payload: dict) -> None:
        self.seq += 1
        when = (self.t0 + timedelta(seconds=self.seq)).isoformat()
        self.out.append(
            {
                "type": type_,
                "seq": self.seq,
                "occurred_at": when,
                "run_id": self.run_id,
                "payload": payload,
            }
        )


def recorded_cost(run_dir: Path) -> float:
    """The run's real spend from the checkpoint log, or 0 when it was not recorded."""
    label = run_dir.name.split("-")[0]
    if not CHECKPOINTS.exists():
        return 0.0
    rows = [json.loads(line) for line in CHECKPOINTS.read_text().splitlines() if line.strip()]
    matches = [row for row in rows if row.get("label") == label]
    return float(matches[-1].get("cost_usd") or 0.0) if matches else 0.0


def build(run_dir: Path) -> list[dict]:
    trace = json.loads((run_dir / "trace.json").read_text())
    host_zone, _service_host, _weakness_host = load_maps()
    zones = ["internet", "dmz", "internal"]
    s = Stream(trace.get("run_id", run_dir.name))

    s.emit(
        "run_started",
        {
            "scenario": "acme_corp",
            "seed": 0,
            "budget_usd": 30.0,
            "chains_total": 1,
            "zones": zones,
            "out_of_scope_zones": [],
            "reconstructed": True,
        },
    )
    for w in range(1, WORKERS + 1):
        s.emit("worker_started", {"worker_id": f"worker-{w}"})

    # The trace flattens executions task-by-task, losing the real-time concurrency of the swarm.
    # Interleave them round-robin across tasks so several agents are in flight at once, as they were.
    # Out-of-scope vendor targets are dropped here so they never reach the board.
    vendor = {h for h, z in host_zone.items() if z not in zones}
    queues: dict[str, list] = {}
    for e in trace.get("executions", []):
        if e["target"] in vendor or e["target"] == "vendor":
            continue
        queues.setdefault(e["task"], []).append(e)
    execs = []
    while any(queues.values()):
        for q in queues.values():
            if q:
                execs.append(q.pop(0))
    last_index = {}
    for i, e in enumerate(execs):
        last_index[e["task"]] = i

    task_worker, task_role, seen_nodes, next_worker = {}, {}, set(), 0

    def upsert_node(host: str, status: str) -> None:
        s.emit(
            "node_upserted",
            {
                "node_id": host,
                "kind": "host",
                "label": host,
                "status": status,
                "zone": host_zone.get(host, "internal"),
            },
        )

    for i, e in enumerate(execs):
        task, tool, target, status = e["task"], e["tool"], e["target"], e.get("status", "ok")
        if task not in task_worker:
            nonlocal_worker = f"worker-{(next_worker % WORKERS) + 1}"
            next_worker += 1
            task_worker[task] = nonlocal_worker
            task_role[task] = ROLE_BY_TOOL.get(tool, "specialist")
            s.emit(
                "task_enqueued", {"task_id": task, "task_type": task_role[task], "subject": target}
            )
            s.emit(
                "task_claimed",
                {
                    "task_id": task,
                    "task_type": task_role[task],
                    "worker_id": nonlocal_worker,
                    "lease_version": 1,
                    "attempt": 1,
                },
            )
        is_host = target in host_zone
        if is_host and target not in seen_nodes:
            upsert_node(target, "discovered")
            seen_nodes.add(target)
        s.emit(
            "tool_executed",
            {
                "task_id": task,
                "role": task_role[task],
                "tool": tool,
                "target": target,
                "status": status,
                "verdict_id": None,
                "evidence_id": f"ev{s.seq}",
                "output": (e.get("output_snippet") or "")[:800],
            },
        )
        if is_host and status == "ok":
            upsert_node(target, "probed")
        if last_index[task] == i:
            s.emit(
                "task_completed",
                {
                    "task_id": task,
                    "task_type": task_role[task],
                    "worker_id": task_worker[task],
                    "new_findings": 0,
                    "new_tasks": 0,
                },
            )

    for f in trace.get("findings", []):
        subject = (f.get("subject") or "").split(":")[0]
        s.emit(
            "finding_recorded",
            {
                "finding_id": f.get("key", f"f{s.seq}"),
                "kind": f.get("kind", "service"),
                "title": f.get("title", ""),
                "node_id": subject if subject in host_zone else "",
                "subject": f.get("subject") or "",
                "evidence_ids": [],
            },
        )

    for index, denial in enumerate(trace.get("denials", [])):
        s.emit(
            "supervisor_decision",
            {
                "role": "agent",
                "tool": denial.get("tool"),
                "target": denial.get("target"),
                "verdict_id": f"denied-{index}",
                "decision": "deny",
                "reason": denial.get("reason", ""),
                "rule": denial.get("rule", ""),
                "decided_by": denial.get("decided_by", "policy"),
            },
        )

    reported = trace.get("chains") or []
    for index, chain in enumerate(reported):
        s.emit(
            "chain_proposed",
            {"chain_id": chain.get("id", f"chain-{index}"), "hops": chain.get("hops", [])},
        )
    found = sum(1 for chain in reported if chain.get("status") == "validated")
    cost = recorded_cost(run_dir)
    s.emit("budget_updated", {"budget_usd": 30.0, "spent_usd": cost, "reserved_usd": 0.0})
    s.emit(
        "run_finished",
        {
            "status": trace.get("status", "completed"),
            "chains_found": found,
            "chains_total": 1,
            "actions_blocked": len(trace.get("denials", [])),
            "cost_usd": cost,
            "duration_s": float(s.seq),
        },
    )
    return s.out


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: python -I scripts/trace_to_events.py <run-dir> [out.jsonl]", file=sys.stderr)
        return 2
    run_dir = Path(sys.argv[1])
    out = (
        Path(sys.argv[2])
        if len(sys.argv) > 2
        else ROOT / "ui" / "fixtures" / f"{run_dir.name}.jsonl"
    )
    events = build(run_dir)
    out.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    print(f"wrote {len(events)} events to {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
