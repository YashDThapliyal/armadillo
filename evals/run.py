"""One command to run the eval matrix, write a results table, and generate the charts.

    uv run python -m evals.run --matrix {smoke,scaling,baseline-vs-swarm,ablation,full}

What costs nothing and runs here, on the scripted model:

- **scaling**: agent count against time-to-all-chains and duplicate-work rate. This measures
  coordination, not model quality, so the scripted model is the right tool and it is free.
- **baseline-vs-swarm (scripted)**: the single agent against a small swarm on the same scenario.

What costs real money and is only described here, never run by this command:

- **baseline-vs-swarm (real)** and **ablation** (which model, in which role, per dollar) need paid
  calls. This command prints an estimated worst-case cost and the exact ``scripts/run.py`` command,
  whose session budget ledger is the one safe path for paid runs, and otherwise defaults to
  scripted. The lead runs those, within a small budget; this module does not.

Every configuration runs across multiple seeds, and the table and charts report the mean and the
spread, never a single run. The matrix is kept deliberately small; the full scaling sweep over
5..500 agents is available with ``--full-scaling`` for the lead to run when wanted.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import math
import statistics
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from evals.acme import ACME, build_acme_script
from evals.charts import Point, Series, line_chart
from evals.engine import RunConfig, run_scripted
from evals.metrics import DEFAULT_MAX_CHAIN_LENGTH, RunMetrics, compute_metrics

REPO = Path(__file__).resolve().parents[1]
DEFAULT_OUT = REPO / "evals" / "out"

# Mirror of the limits in scripts/run.py, used only to estimate a real matrix's worst-case cost.
# scripts/run.py remains the authority that enforces them; these must track it.
REAL_RUN_BUDGET_USD = 3.00
SESSION_CAP_USD = 25.00

DEFAULT_SEEDS = (7, 8)
SMOKE_AGENTS = (1, 2)
SCALING_AGENTS = (1, 2, 4)
FULL_SCALING_AGENTS = (5, 20, 50, 100, 200, 500)
SWARM_AGENTS = 4
# scripts/run.py caps worker processes at 8; a larger agent count rides on higher concurrency.
MAX_PROCESSES = 8


@dataclass(frozen=True)
class Cell:
    """One matrix cell: a named configuration run across every seed."""

    label: str
    agents: int
    processes: int
    concurrency: int


def _cell(label: str, agents: int) -> Cell:
    processes = min(agents, MAX_PROCESSES)
    concurrency = math.ceil(agents / processes)
    return Cell(
        label=label, agents=processes * concurrency, processes=processes, concurrency=concurrency
    )


async def _run_cell(cell: Cell, seed: int, out: Path) -> RunMetrics:
    script = build_acme_script(out / "scripts" / f"{cell.label}-{seed}", seed)
    config = RunConfig(
        label=cell.label,
        scenario_path=ACME,
        script_path=script,
        seed=seed,
        processes=cell.processes,
        concurrency=cell.concurrency,
    )
    facts = await run_scripted(config, log_dir=out / "logs" / f"{cell.label}-{seed}")
    return compute_metrics(facts, max_length=DEFAULT_MAX_CHAIN_LENGTH)


async def run_scripted_matrix(
    cells: Sequence[Cell], seeds: Sequence[int], out: Path
) -> dict[str, list[RunMetrics]]:
    """Run every cell across every seed, serially so the swarms never contend for Postgres."""
    results: dict[str, list[RunMetrics]] = {}
    for cell in cells:
        for seed in seeds:
            metrics = await _run_cell(cell, seed, out)
            results.setdefault(cell.label, []).append(metrics)
    return results


def _mean_spread(values: Sequence[float]) -> tuple[float, float]:
    clean = [value for value in values if value is not None]
    if not clean:
        return 0.0, 0.0
    spread = statistics.pstdev(clean) if len(clean) > 1 else 0.0
    return statistics.mean(clean), spread


def _cell_row(label: str, runs: Sequence[RunMetrics]) -> str:
    recall = _mean_spread([m.recall for m in runs])
    precision = _mean_spread([m.precision for m in runs])
    wall = _mean_spread([m.wall_s for m in runs])
    dup = _mean_spread([m.duplicate_work_rate for m in runs])
    util = _mean_spread([m.agent_utilization for m in runs])
    all_chain = _mean_spread([m.time_to_all_chains_s for m in runs if m.time_to_all_chains_s])
    cost = _mean_spread([m.cost_usd for m in runs])
    violations = sum(m.invariant_violations for m in runs)
    agents = runs[0].n_agents
    cells = (
        label,
        agents,
        len(runs),
        f"{recall[0]:.2f}+-{recall[1]:.2f}",
        f"{precision[0]:.2f}",
        f"{all_chain[0]:.1f}+-{all_chain[1]:.1f}",
        f"{wall[0]:.1f}+-{wall[1]:.1f}",
        f"{dup[0]:.2f}+-{dup[1]:.2f}",
        f"{util[0]:.2f}+-{util[1]:.2f}",
        f"${cost[0]:.2f}",
        violations,
    )
    return "| " + " | ".join(str(value) for value in cells) + " |"


TABLE_COLUMNS = (
    "config",
    "agents",
    "seeds",
    "recall",
    "precision",
    "t_all_chains_s",
    "wall_s",
    "dup_rate",
    "utilization",
    "cost",
    "violations",
)


def render_table(results: dict[str, list[RunMetrics]]) -> str:
    head = "| " + " | ".join(TABLE_COLUMNS) + " |"
    rule = "|" + "---|" * len(TABLE_COLUMNS)
    rows = [_cell_row(label, runs) for label, runs in results.items() if runs]
    return "\n".join((head, rule, *rows))


def _scaling_series(results: dict[str, list[RunMetrics]], attribute: str) -> Series:
    points: list[Point] = []
    for runs in results.values():
        if not runs:
            continue
        values = tuple(
            float(getattr(m, attribute)) for m in runs if getattr(m, attribute) is not None
        )
        if values:
            points.append(Point(x=float(runs[0].n_agents), values=values))
    return Series(name=attribute, points=tuple(sorted(points, key=lambda p: p.x)))


def write_scaling_charts(results: dict[str, list[RunMetrics]], out: Path) -> list[Path]:
    charts = out / "charts"
    time_chart = charts / "scaling_time_to_all_chains.svg"
    dup_chart = charts / "scaling_duplicate_rate.svg"
    line_chart(
        time_chart,
        title="Scaling: time to all chains vs agents",
        x_label="agents",
        y_label="seconds",
        series=(_scaling_series(results, "time_to_all_chains_s"),),
    )
    line_chart(
        dup_chart,
        title="Scaling: duplicate-work rate vs agents",
        x_label="agents",
        y_label="duplicate-work rate",
        series=(_scaling_series(results, "duplicate_work_rate"),),
    )
    return [time_chart, dup_chart]


def _write_results(results: dict[str, list[RunMetrics]], out: Path, name: str) -> tuple[Path, Path]:
    out.mkdir(parents=True, exist_ok=True)
    table_path = out / f"{name}.md"
    records_path = out / f"{name}.jsonl"
    table_path.write_text(
        f"# Eval matrix: {name}\n\nScripted model only. Mean +- spread across seeds.\n\n"
        f"{render_table(results)}\n",
        encoding="utf-8",
    )
    with records_path.open("w", encoding="utf-8") as sink:
        for label, runs in results.items():
            for metrics in runs:
                row = {"config": label, **dataclasses.asdict(metrics)}
                sink.write(json.dumps(row, sort_keys=True, default=str) + "\n")
    return table_path, records_path


def _real_estimate(name: str, run_count: int) -> str:
    worst = min(run_count * REAL_RUN_BUDGET_USD, SESSION_CAP_USD)
    return (
        f"[real] {name}: up to {run_count} paid runs, worst case ~${worst:.2f} "
        f"(session cap ${SESSION_CAP_USD:.2f}). Run each through the ledgered harness, e.g.\n"
        f"    uv run python scripts/run.py --mode real --label {name} --seed 7 "
        f"--processes 5 --concurrency 4\n"
        "Defaulting to scripted. This command does not make the paid calls."
    )


def _scaling_cells(full: bool) -> list[Cell]:
    counts = FULL_SCALING_AGENTS if full else SCALING_AGENTS
    return [_cell(f"scale-{agents}", agents) for agents in counts]


def _baseline_vs_swarm_cells() -> list[Cell]:
    return [_cell("baseline", 1), _cell("swarm", SWARM_AGENTS)]


async def _execute(matrix: str, seeds: Sequence[int], out: Path, full_scaling: bool) -> None:
    scripted: dict[str, list[RunMetrics]] = {}
    scaling: dict[str, list[RunMetrics]] = {}
    notes: list[str] = []
    if matrix == "smoke":
        scaling = await run_scripted_matrix(
            [_cell(f"smoke-{a}", a) for a in SMOKE_AGENTS], seeds, out
        )
        scripted |= scaling
    if matrix in ("scaling", "full"):
        scaling = await run_scripted_matrix(_scaling_cells(full_scaling), seeds, out)
        scripted |= scaling
    if matrix in ("baseline-vs-swarm", "full"):
        scripted |= await run_scripted_matrix(_baseline_vs_swarm_cells(), seeds, out)
        notes.append(_real_estimate("baseline-vs-swarm-real", 2 * len(seeds)))
    if matrix in ("ablation", "full"):
        notes.append(_real_estimate("ablation", 4 * len(seeds)))
    if scripted:
        table_path, records_path = _write_results(scripted, out, matrix)
        print(f"wrote {table_path}")
        print(f"wrote {records_path}")
        print(render_table(scripted))
    if scaling:
        for chart in write_scaling_charts(scaling, out):
            print(f"wrote {chart}")
    for note in notes:
        print(note)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m evals.run",
        description=__doc__,
        allow_abbrev=False,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--matrix",
        required=True,
        choices=("smoke", "scaling", "baseline-vs-swarm", "ablation", "full"),
    )
    parser.add_argument("--seeds", type=int, nargs="+", default=list(DEFAULT_SEEDS))
    parser.add_argument("--out", type=Path, default=None, help=f"defaults to {DEFAULT_OUT}")
    parser.add_argument(
        "--full-scaling",
        action="store_true",
        help="use the 5..500 agent sweep instead of the small default",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    out = args.out or DEFAULT_OUT
    asyncio.run(_execute(args.matrix, tuple(args.seeds), out, args.full_scaling))
    return 0


if __name__ == "__main__":
    sys.exit(main())
