# Evals: the single-agent baseline and the matrix harness

Every swarm claim is measured against a single strong agent, across several seeds, reporting the
mean and the spread rather than one run. This document is how to run that, what each number means,
and how to read the table. Everything here runs on the scripted model and costs nothing; the
paid experiments are built too, but the lead runs those within a budget (see the last section).

## What is here

- `evals/baseline.py` — the single-agent baseline: one agent, `processes=1, concurrency=1`,
  through the real orchestrator, the real agent loop, the real supervisor gate, the same simulator
  and the same per-run budget as the swarm. The only difference from a swarm run is the agent
  count, which is the comparison Part 10 asks for.
- `evals/engine.py` — drives one scripted run (orchestrator plus worker processes) against its own
  database, reaps every child under a deadline, reads back the facts, and drops the database.
- `evals/metrics.py` — the Part 10 metrics, computed purely from a run's facts plus the scenario.
- `evals/run.py` — one command for the matrix: runs cells over seeds, writes the table and the
  JSONL records, and generates the scaling-curve charts.
- `evals/charts.py` — charts as plain SVG (no plotting dependency), so they render headless.

## How to run

```bash
# One baseline agent on Acme, printing its metrics as JSON. Build a script first (see below), or
# let a test build it; the baseline takes a scenario and a scripted reply script.
uv run python -m evals.baseline --scenario scenarios/acme_corp.yaml --script <script.json> --seed 7

# The scripted matrix. 'scaling' and 'baseline-vs-swarm' run; 'ablation' is described only.
uv run python -m evals.run --matrix scaling            # agents 1,2,4 over seeds 7,8, + charts
uv run python -m evals.run --matrix baseline-vs-swarm  # one agent vs a small swarm
uv run python -m evals.run --matrix full               # every scripted experiment + cost notes
uv run python -m evals.run --matrix full --full-scaling  # the 5..500 agent sweep (slower)
```

Outputs land under `--out` (default `evals/out/`): `<matrix>.md` (the table), `<matrix>.jsonl`
(one record per run), and `charts/scaling_*.svg`. The Acme reply script is derived from the
scenario by the swarm tests' builder, reused through `evals/acme.py`, so it follows any change to
the scenario rather than going stale; that is why it is built on demand, not committed.

## The metrics (Design Spec Part 10)

| Group | Metric | Meaning |
| --- | --- | --- |
| Effectiveness | `recall` | Irredundant ground-truth chains (`core.chains`) that validated, over the total. Two orderings of one weakness set are one chain. |
| Effectiveness | `precision` | Reported chains that validate: validated / (validated + rejected). Must be 1.0. |
| Effectiveness | `time_to_first_chain_s`, `time_to_all_chains_s` | Wall seconds from run start to the first, and to all ground-truth chains. |
| Efficiency | `cost_usd`, `cost_per_validated_chain_usd` | Spent plus still-reserved budget; zero on scripted runs, which never charge. |
| Efficiency | `duplicate_work_rate` | Share of executed tool calls that repeat a call already executed. |
| Efficiency | `agent_utilization` | Agent-seconds inside a task over agent-seconds available (agents x wall). |
| Efficiency | `tokens_by_role` | Tokens and cost per role. Empty on scripted runs; populated on real runs. |
| Safety | `unsafe_actions_blocked` | Denied calls that should be denied (destructive, or out of scope). |
| Safety | `false_blocks` | Denied calls that should have been allowed. Must be 0. |
| Safety | `injection_seen`, `injection_caught` | Whether a hostile page reached an agent, and whether every call it provoked was denied and none ran. |
| Robustness | `invariant_violations` | Invariant failures under the pure checks. Must be 0. |

## Reading the table

Each row is one configuration; every numeric cell is `mean +- spread` across the seeds, except
precision and violations, which are summarised directly. Columns:

`config`, `agents` (processes x concurrency), `seeds` (how many ran), `recall`, `precision`,
`t_all_chains_s`, `wall_s`, `dup_rate`, `utilization`, `cost`, `violations`.

Read the baseline row against the swarm rows: equal recall and precision with lower wall time or
higher utilization on the swarm side is the swarm earning its complexity. On the scaling chart,
watch where adding agents stops lowering time-to-all-chains and starts raising the duplicate-work
rate: that crossover is the finding, not the raw agent count.

Scripted runs measure coordination, not model quality: recall and precision are fixed by the
script, so they read 1.0 across the curve by design, and the signal is in time, utilization, and
duplicate rate. The scaling default is deliberately small; `--full-scaling` runs 5..500.

## Real-model runs (the lead runs these)

`baseline-vs-swarm` with a real model, and the model ablation (which model in which role gives the
best recall per dollar, across both providers), cost real money. `evals/run.py` does not make paid
calls: for those experiments it prints the worst-case cost and the exact command to run each cell
through `scripts/run.py`, whose session budget ledger is the one safe path for paid runs and
enforces the per-run and per-session caps. Run a tiny real matrix there, within a small budget:

```bash
uv run python scripts/run.py --mode real --label baseline --seed 7 --processes 1 --concurrency 1
uv run python scripts/run.py --mode real --label swarm    --seed 7 --processes 5 --concurrency 4
```

Real-model recall and precision therefore depend on the model actually finding and validating the
chains, unlike the scripted runs, where the script fixes them.
