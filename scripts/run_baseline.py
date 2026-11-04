"""Run the WP-K.1 single-agent baseline on Acme, charged to the same session ledger as the swarm.

    uv run python scripts/run_baseline.py --mode real|scripted --label NAME --seed N \\
        [--script PATH] [--ledger PATH]

The baseline is the swarm driver (``scripts/run.py``) with four differences, and nothing else:

1. ONE agent: one orchestrator and one worker, concurrency 1. Not the swarm's 20 to 50 agents.
2. ONE strong model: every role routes to ``ModelRole.BASELINE`` (``config/routing.yaml`` reserves
   it; the judge already shares that model), not the swarm's cheaper per-role mix.
3. FULL context: every task reads the whole attack graph, never a per-host slice, so a finding on
   one host is never stuck there.
4. A higher per-task step budget (``BASELINE_STEP_LIMIT``), because a lone agent reasons over the
   whole graph rather than a sliced piece.

Differences 2 and 3 are the worker's doing, through ``WorkerOptions(baseline=True)``; this file
spawns that worker in place of the stock one. Everything else -- the $30 run budget, the $500 session
cap, the one shared ledger file, fresh database per run, child reaping, the wall-clock deadline, the
stop-signal exit codes, and the result record -- is reused unchanged from ``scripts/run.py``. Real
mode is charged through that one ledger: the whole budget reserved before, settled to actual after.

Scripted runs are never charged, and make no model call. Real mode makes no call until a preflight
confirms both API keys are present by name and the routing config loads.

This file is also the baseline worker: ``python scripts/run_baseline.py worker ...`` runs one
``baseline=True`` worker, which is what the driver spawns for each run.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import importlib.util
import json
import logging
import os
import sys
import uuid
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Any

from phalanx.config import InvalidSettingsError, load_settings
from phalanx.core.errors import PhalanxError
from phalanx.core.types import RunId
from phalanx.llm.recording import RecordingModelClient
from phalanx.sim.loader import load_scenario
from phalanx.worker.__main__ import serve
from phalanx.worker.wiring import WorkerMode, WorkerOptions

HERE = Path(__file__).resolve()

# A lone full-context agent reasons over the whole graph, so it gets a larger per-task step budget
# than the swarm's sliced agents. It is still bounded; a task that overruns dead-letters as always.
BASELINE_STEP_LIMIT = 40
WORKER_SUBCOMMAND = "worker"
BASELINE_PROCESSES = 1
BASELINE_CONCURRENCY = 1


def _load_run() -> ModuleType:
    """Load the sibling swarm harness, to reuse its ledger, limits, driver, and result record."""
    spec = importlib.util.spec_from_file_location("phalanx_run_harness", HERE.parent / "run.py")
    if spec is None or spec.loader is None:  # pragma: no cover - the file is right there
        raise RuntimeError("cannot load scripts/run.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


run = _load_run()

logger = logging.getLogger("phalanx.baseline")


# --- the baseline worker (what the driver spawns per run) ---------------------------------------


def _worker_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog=f"run_baseline.py {WORKER_SUBCOMMAND}", add_help=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scenario", required=True, type=Path)
    parser.add_argument("--mode", required=True, type=WorkerMode, choices=list(WorkerMode))
    parser.add_argument("--script", type=Path)
    parser.add_argument("--concurrency", type=int, default=BASELINE_CONCURRENCY)
    parser.add_argument("--process-share", type=int, default=BASELINE_PROCESSES)
    parser.add_argument("--capture-dir", type=Path)
    return parser


def _baseline_options(args: argparse.Namespace) -> WorkerOptions:
    return WorkerOptions(
        run_id=RunId(args.run_id),
        scenario_path=args.scenario,
        mode=args.mode,
        script_path=args.script,
        concurrency=args.concurrency,
        process_share=args.process_share,
        baseline=True,
    )


def _worker_main(argv: Sequence[str]) -> int:
    """One baseline worker: the whole graph, the baseline model, the larger step budget."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _worker_parser().parse_args(list(argv))
    wrap_model = lambda model: model  # noqa: E731
    if args.capture_dir is not None:
        args.capture_dir.mkdir(parents=True, exist_ok=True)
        path = args.capture_dir / f"replies-{os.getpid()}.jsonl"
        wrap_model = lambda model, _p=path: RecordingModelClient(model, _p)  # noqa: E731
    try:
        settings = load_settings()
        settings = settings.model_copy(
            update={"agent_step_limit": max(settings.agent_step_limit, BASELINE_STEP_LIMIT)}
        )
        reason = asyncio.run(
            serve(_baseline_options(args), settings=settings, wrap_model=wrap_model)
        )
    except (InvalidSettingsError, PhalanxError) as error:
        print(f"baseline worker refusing or failing: {error}", file=sys.stderr)
        return 1
    logger.info("baseline worker %d stopped: %s", os.getpid(), reason)
    return 0


# --- the driver (ledger, one orchestrator, one baseline worker, record) -------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scripts/run_baseline.py",
        description="Run one single-agent baseline on Acme with the swarm's spend limits.",
        allow_abbrev=False,
    )
    parser.add_argument("--mode", choices=("real", "scripted"), required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--script", type=Path, help="reply script, for --mode scripted only")
    parser.add_argument("--ledger", type=Path, default=run.DEFAULT_LEDGER)
    parser.add_argument("--results", type=Path, default=run.DEFAULT_RESULTS)
    parser.add_argument("--log-dir", type=Path, help=f"default: under {run.DEFAULT_LOG_ROOT}")
    return parser


def _plan_from(args: argparse.Namespace) -> Any:
    """A one-agent plan. The agent band is deliberately not checked: a baseline is one agent."""
    real = args.mode == "real"
    run.check_label(args.label)
    run.check_script(real=real, script=args.script)
    log_dir = (
        args.log_dir
        or run.DEFAULT_LOG_ROOT / f"baseline-{args.label}-{args.seed}-{uuid.uuid4().hex[:8]}"
    )
    return run.RunPlan(
        real=real,
        label=args.label,
        seed=args.seed,
        processes=BASELINE_PROCESSES,
        concurrency=BASELINE_CONCURRENCY,
        script=args.script,
        scenario_path=run.SCENARIO_PATH,
        scenario=load_scenario(run.SCENARIO_PATH),
        log_dir=log_dir,
        worker_prefix=(sys.executable, str(HERE), WORKER_SUBCOMMAND),
    )


def _driver_main(argv: Sequence[str]) -> int:
    args = build_parser().parse_args(list(argv))
    plan = _plan_from(args)
    ledger = None
    entry = ""
    if plan.real:
        run.preflight(os.environ, run.ROUTING_PATH, processes=BASELINE_PROCESSES)
        run.ensure_ignored(args.ledger)
        ledger = run.SpendLedger(args.ledger)
        entry = ledger.reserve(plan.label, plan.seed)
    run.ensure_ignored(plan.log_dir)
    result = asyncio.run(run.execute(plan, os.environ))
    result = dataclasses.replace(result, baseline=True)
    if ledger is not None:
        ledger.settle(entry, Decimal(result.cost_usd))
    run.append_record(args.results, result)
    _print_report(result, ledger)
    return run.exit_code(result)


def _print_report(result: Any, ledger: Any) -> None:
    print(json.dumps(run.record_of(result), indent=1, sort_keys=True))
    if ledger is not None:
        print(f"session spend: ${ledger.spent()} of ${run.SESSION_CAP_USD}")
    fired = run.stop_signals(result)
    if fired:
        banner = "!" * 72
        print(
            f"{banner}\nSTOP: {', '.join(fired)}\nkept database: {result.database}\n{banner}",
            file=sys.stderr,
        )


def main(argv: Sequence[str] | None = None) -> int:
    chosen = list(sys.argv[1:] if argv is None else argv)
    if chosen and chosen[0] == WORKER_SUBCOMMAND:
        return _worker_main(chosen[1:])
    try:
        return _driver_main(chosen)
    except run.RefusedError as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        return run.EXIT_REFUSED
    except (PhalanxError, OSError, ValueError) as error:
        print(f"HARNESS FAILED, any real run stays charged: {error}", file=sys.stderr)
        return run.EXIT_HARNESS_ERROR


if __name__ == "__main__":
    sys.exit(main())
