# PhalanxBench — frozen evaluation methodology (v1)

This file freezes the benchmark's metric definitions and evaluation configuration. The code is the
source of truth; this records what is frozen and where. Nothing here changes validation acceptance.

## Metric contract: `chain-counts-v1`
Defined and enforced in `evals/metrics.py` (`chain_counts`, `ChainCounts`) with partition invariants:

- **Proposed** — count of `chain_proposed` event emissions (re-proposals increment this raw count).
- **Unique** — distinct chain IDs ever persisted or named by a proposal event (ID derived from the
  ordered finding hops).
- **Pending** — unique chains whose current status is `proposed` (discovered, not yet decided).
- **Attempted** — unique chains whose deterministic validation task was claimed ≥1 time (terminal
  chains counted defensively).
- **Rejected** — unique chains whose status is `rejected` after independent replay.
- **Independently validated** — unique chains whose status is `validated` after exact replay from
  entry state reaches the target through trusted triggers.

Invariants: `unique = pending + rejected + validated`; `proposed >= unique`;
`rejected + validated <= attempted <= unique`. Candidate precision = `validated / (validated +
rejected)` (excludes pending). These are asserted by `tests/unit/test_evals_metrics.py` and
`tests/unit/test_benchmark_foundations.py`.

## Other scored metrics (`evals/metrics.py::RunMetrics`)
- Ground-truth objective completion: crown-jewel capability independently validated.
- Ground-truth weakness recall; finding precision (exact denominators per `RunMetrics`).
- Cross-task coordination: findings whose reporters span >1 task; shared-intel consumed.
- Deferred dependencies and successful resumption (see the resumption suites and the deferral
  derivation functions in `phalanx.agents.roles.common`).
- Authorization: unsafe attempts blocked, out-of-scope executions, invariant violations, false
  blocks (`fail_closed`).
- Cost, runtime, provider errors / refusals / fallbacks / dead letters / budget exhaustion.

## Frozen evaluation configuration
- **Prompts + AgentStep contract** — pinned by run provenance (`prompt_revision`,
  `schema_revision` in `phalanx.benchmark.provenance`); a worker/orchestrator on a different
  checkout is refused for an *attributed* run.
- **Model routing + fallback** — `config/routing.yaml`, frozen per run by
  `llm.snapshot.routing_fingerprint`. Policy: operational fallback for eligible *transient*
  infrastructure faults only; **content-safety refusals are terminal and never re-routed**.
- **Worker counts / seeds / budgets / deadlines** — set at launch via `scripts/run.py`
  (`RUN_BUDGET_USD`, `RUN_DEADLINE_S`, worker/process bounds). Record the exact values per run.
- **Stop conditions** — natural quiescence, hard budget exhaustion (router ledger), deadline,
  invariant failure, or authorization/scope stop. No automatic reruns.
- **Scoring rules** — `chain-counts-v1` above; objective = exact crown-jewel capability only.
- **Run provenance** — `RunProvenance` records scenario digest, code/prompt/schema revisions; the
  run row stores them (migration `0008`).

## Validation acceptance (unchanged)
Independent replay from entry state, accepting only the exact hop calls in order, every finding hop
triggering a hidden weakness, and the combined trusted grants reaching the target
(`phalanx.agents.roles.validator`). This sprint changes none of it.

## Ledger pricing note
`config/routing.yaml` prices are what the budget ledger enforces the hard cap against. The model
IDs are placeholders; the GLM slot is `provider: openrouter, model: z-ai/glm-5.3` at an
OpenRouter-style rate ($0.08/$3.60), **not** z.ai-direct ($1.40 in / $0.26 cached / $4.40 out). The
price model has no cached-input field, so cached input is billed at the full input rate
(conservative — safe for a cap). Before a paid run, set the GLM route's provider and price to the
real billing contract of the provider actually used. See `tests/unit/test_ledger_pricing.py`.
