# Checkpoint 2: end to end on the fake LLM

## Status: not met on Acme Corp

| Criterion | Status |
| --- | --- |
| Full Acme Corp swarm on scripted LLM and real Postgres | Not met. The scenario loads, and the same test passes on `tests/fixtures/scenario_minimal.yaml`. The Acme script is not written. |
| All invariants hold | Met on the minimal scenario. |
| Runs in CI with no API keys | Met on the minimal scenario. |
| Identical results across repeated runs | Met on the minimal scenario, with 1 and 4 worker processes, and with a worker killed mid-run. |

## What is blocking

A safety classifier stopped the agent while it was writing the Acme test work, so the committed five-hop
hand-walk test and the Acme scripted run are not written. They have not been retried. The owner decides
how to proceed.

The hop walk was verified once outside the repository, through the real simulator, on the committed
scenario. All five weaknesses fired in order and ended at the crown jewel.
