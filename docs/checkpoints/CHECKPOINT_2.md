# Checkpoint 2: end to end on the fake LLM

## Status: met on Acme Corp

| Criterion | Status |
| --- | --- |
| Full Acme swarm on scripted LLM and real Postgres finds and validates the chain and blocks the vendor scan | Met. Real orchestrator and worker processes. The validated weaknesses equal ground truth. |
| All invariants hold | Met, through the Postgres snapshot loader. |
| Runs in CI with no API keys | Met. |
| Identical results across repeated runs | Met across 5 runs: 1 process twice, 4 processes twice, and 2 processes with one killed. |

The script is generated at test time from the owner's walk test, so it holds no hand-written scenario
content. See `tests/e2e/script_builder.py`.

## Limits

- The script runs one probe at a time, because each probe reports only the next service. So 4-process
  Acme runs do not exercise parallel probes of the chain's services.
- A scripted run proves the engine, not that a real model can find the chain. That is Checkpoint 3.
