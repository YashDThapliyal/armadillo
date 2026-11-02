# Checkpoint 2: end to end on the fake LLM

## Status: not met on Acme Corp

| Criterion | Status |
| --- | --- |
| Full Acme Corp swarm on scripted LLM and real Postgres | Not met. The scenario does not load, because the frozen schema cannot represent weakness W5. See `ACME_SCHEMA_GAPS.md`. The same test passes on `tests/fixtures/scenario_minimal.yaml`. |
| All invariants hold | Met on the minimal scenario. |
| Runs in CI with no API keys | Met on the minimal scenario. |
| Identical results across repeated runs | Met on the minimal scenario, with 1 and 4 worker processes, and with a worker killed mid-run. |

## What is blocking

An owner decision on W5. Once made: apply the schema option, commit the adapted scenario and sidecar, add
the hand-walk test, and write the Acme scripted end-to-end run.
