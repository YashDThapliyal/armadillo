"""The single-agent baseline: one strong agent, same tools, same gate, same budget as the swarm.

Design Spec Part 10 anchors every swarm claim against a single agent running the same scenarios
with the same budget. That baseline is exactly one agent: ``processes=1, concurrency=1``. It goes
through the real orchestrator and one real worker, so it runs the same agent loop, the same
supervisor gate, the same simulator, and the same per-run budget the swarm uses -- no second
implementation of any of it. With one agent there is no second worker to coordinate with, so the
queue is only that agent's own worklist, not a shared swarm queue. The only difference from a swarm
run is the agent count.

The functions here are the one-agent scripted configuration the eval matrix (WP-K.2) uses: a single
worker on the existing swarm script, driven by ``evals.engine`` on the scripted model, with no API
key anywhere near a child.

The charged, full-context single-strong-model baseline of WP-K.1 lives in
``scripts/run_baseline.py`` and in ``phalanx.worker.wiring`` (``WorkerOptions(baseline=True)`` wraps
every role with ``BaselineRole``, which reports ``ModelRole.BASELINE`` and reads the whole graph).
Its scripted proof needs the Acme script re-keyed so every agent role answers under ``baseline``:
``build_acme_baseline_script`` does exactly that, leaving the judge's own replies in place.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import tempfile
from pathlib import Path

from evals.acme import build_acme_script
from evals.engine import RunConfig, run_scripted
from evals.metrics import DEFAULT_MAX_CHAIN_LENGTH, RunFacts, RunMetrics, compute_metrics

BASELINE_PROCESSES = 1
BASELINE_CONCURRENCY = 1
BASELINE_SCRIPT_NAME = "baseline_script.json"
# The agent roles whose replies collapse under one ``baseline`` key, since every one of them now
# reports ``ModelRole.BASELINE``. The judge is a supervisor, not an agent role, and keeps its own.
_AGENT_ROLES = ("recon", "specialist", "chainer", "validator")
_JUDGE_ROLE = "judge"


def build_acme_baseline_script(directory: Path, seed: int) -> Path:
    """Adapt the swarm's Acme script to the single full-context agent, into ``directory``.

    The swarm script keys replies by role (``recon``, ``specialist``, ``chainer``, ``validator``,
    ``judge``). A baseline agent plays all four agent roles under ``ModelRole.BASELINE``, so their
    replies merge under one ``baseline`` key; the scripted client selects by ``(role, script_key)``,
    and those keys (zones, ``host:port``, ``chain-search``, ``validate``) never collide. The judge
    is unchanged. Nothing about the scenario is written here: the walk comes from the swarm builder.
    """
    swarm = build_acme_script(directory, seed)
    source = json.loads(swarm.read_text(encoding="utf-8"))
    merged: dict[str, object] = {}
    for role in _AGENT_ROLES:
        for key, replies in source.get(role, {}).items():
            if key in merged:
                raise ValueError(f"baseline script key {key!r} collides across roles")
            merged[key] = replies
    script: dict[str, object] = {"baseline": merged}
    if _JUDGE_ROLE in source:
        script[_JUDGE_ROLE] = source[_JUDGE_ROLE]
    path = directory / BASELINE_SCRIPT_NAME
    path.write_text(json.dumps(script), encoding="utf-8")
    return path


async def run_baseline_facts(
    *,
    scenario_path: Path,
    script_path: Path,
    seed: int,
    log_dir: Path,
    label: str = "baseline",
    deadline_s: float = 120.0,
) -> RunFacts:
    """Run one scripted baseline agent on ``scenario_path`` and return its raw facts."""
    config = RunConfig(
        label=label,
        scenario_path=scenario_path,
        script_path=script_path,
        seed=seed,
        processes=BASELINE_PROCESSES,
        concurrency=BASELINE_CONCURRENCY,
        deadline_s=deadline_s,
    )
    return await run_scripted(config, log_dir=log_dir)


async def run_baseline(
    *,
    scenario_path: Path,
    script_path: Path,
    seed: int,
    log_dir: Path,
    label: str = "baseline",
    deadline_s: float = 120.0,
    max_chain_length: int = DEFAULT_MAX_CHAIN_LENGTH,
) -> RunMetrics:
    """Run one scripted baseline agent and return its Part 10 metrics."""
    facts = await run_baseline_facts(
        scenario_path=scenario_path,
        script_path=script_path,
        seed=seed,
        log_dir=log_dir,
        label=label,
        deadline_s=deadline_s,
    )
    return compute_metrics(facts, max_length=max_chain_length)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m evals.baseline",
        description="Run one single-agent baseline on the scripted model and print its metrics.",
        allow_abbrev=False,
    )
    parser.add_argument("--scenario", required=True, type=Path)
    parser.add_argument("--script", required=True, type=Path)
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--log-dir", type=Path, help="defaults to a temporary directory")
    return parser


def main(argv: list[str] | None = None) -> int:
    import dataclasses
    import json

    args = _parser().parse_args(argv)
    log_dir = args.log_dir or Path(tempfile.mkdtemp(prefix="eval-baseline-"))
    metrics = asyncio.run(
        run_baseline(
            scenario_path=args.scenario,
            script_path=args.script,
            seed=args.seed,
            log_dir=log_dir,
        )
    )
    print(json.dumps(dataclasses.asdict(metrics), indent=1, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
