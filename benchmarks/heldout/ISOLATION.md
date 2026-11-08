# PhalanxBench held-out — sealed evaluation workflow and contamination controls

This directory holds the **held-out** evaluation suite. Its purpose is to measure generalization of
the frozen Phalanx system to networks it was not developed against. These guarantees keep it honest.

## Separation (enforced by `tests/unit/test_benchmark_isolation.py`)
- Held-out scenarios live under `scenarios/heldout/`; their oracles under
  `benchmarks/heldout/oracles/`; their manifest is `benchmarks/heldout/manifest.yaml`
  (`classification: held_out`). Development material stays under `scenarios/development/`,
  `benchmarks/oracles/development/`, and `benchmarks/manifest.yaml` (`classification: development`).
- The two bundles share no scenario or oracle path, no host IDs or hostnames, and no credential
  literals — a system tuned on development values gains nothing here.
- Both manifests are content-addressed (SHA-256 of exact bytes) and `verify_files` must pass before
  a run; any byte change breaks the digest and must be re-frozen deliberately.

## What an agent may see vs. hidden ground truth
- **Agent-visible:** the engagement/scope context and simulated tool responses (banners + response
  outputs) only.
- **Hidden (never in agent context):** weakness IDs, planted chains, the crown-jewel capability
  spelling, and the oracle (objective ID, accepted chains, negative controls). Enforced by the
  leak checks in `test_heldout_scenarios.py` and `test_benchmark_isolation.py`.

## Deterministic qualification before any model call
Every held-out scenario passes free, model-free qualification (`test_heldout_scenarios.py`):
schema/loader validity, ground-truth closure equal to the oracle, independent replay validation of
every accepted chain from entry, per-prerequisite load-bearing checks, zone reachability gating,
negative-control outcomes, vendor exclusion before execution, oracle-leak absence, and seed
determinism.

## No tuning on held-out results
The frozen system's prompts, AgentStep contract, model routing/fallback, chain-linking heuristics,
and orchestration must not be changed in response to any held-out result or trace. Held-out traces
are not inserted into shared fixtures, few-shot examples, or development scenario prose.

## Reclassification policy
If anyone inspects a held-out scenario's hidden YAML/oracle to tune behavior, or uses its traces to
change the frozen system, that scenario is immediately reclassified as development and a fresh
held-out variant must be commissioned.

## Known integrity caveat (authorship)
These three held-out scenarios were authored by the same agent that built the harness and the
development fixtures. By the reclassification rule above they are *implementer-inspected*, so they
are a weaker generalization guarantee than independently authored, sealed held-out environments.
No prompts, routing, heuristics, or orchestration were changed against them (this sprint makes no
such change), so the system was not tuned to them — but before treating a pilot result as a clean
generalization claim, an independent party should review/re-author and freeze this set. Until then,
first pilot results should be read as harness qualification, per the report's Stage 1.
