"""The single-agent baseline: one strong agent, same tools, same gate, same budget as the swarm.

Design Spec Part 10 anchors every swarm claim against a single agent running the same scenarios
with the same budget. That baseline is exactly one agent: ``processes=1, concurrency=1``. It goes
through the real orchestrator and one real worker, so it runs the same agent loop, the same
supervisor gate, the same simulator, and the same per-run budget the swarm uses -- no second
implementation of any of it. With one agent there is no second worker to coordinate with, so the
queue is only that agent's own worklist, not a shared swarm queue. The only difference from a swarm
run is the agent count.

The ``baseline`` model role already exists in the routing config (``config/routing.yaml``) and in
``ModelRole.BASELINE``, reserved so a real baseline run can route every call to one strong model
instead of the swarm's per-role mix. Wiring that single strong role into the worker needs a change
in ``src/phalanx/worker`` (a role resolver that reports ``BASELINE``), which is outside this work
package's files; see the report. Until then the baseline is the one-agent configuration above,
which is what the scripted proof and the harness use, and which runs on the existing swarm script.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import tempfile
from pathlib import Path

from evals.engine import RunConfig, run_scripted
from evals.metrics import DEFAULT_MAX_CHAIN_LENGTH, RunFacts, RunMetrics, compute_metrics

BASELINE_PROCESSES = 1
BASELINE_CONCURRENCY = 1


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
