# Checkpoint 0: contracts

## What was built and what passed

- Repo scaffold, tooling, typed settings, Postgres in Docker (WP-0.1).
- Domain types, deterministic IDs, typed errors (WP-0.2).
- Protocol interfaces with documented guarantees (WP-0.3).
- First migration and migration runner (WP-0.4).
- Scenario schema, event schema, fixture event log (WP-0.5).

All checks pass locally: ruff, ruff format, mypy strict, the core purity linter, and pytest against
real Postgres. Saved output is in `acceptance/`.

**Not verified:** "CI green on push." The repo has no GitHub remote. The CI workflow runs the same
commands, but it has never run on GitHub.

## Codex findings

Six rounds on Phase 0 plus three on WP-0.1. Every finding and resolution is in `REVIEW_LOG.md`. The
last round reports no critical or major findings. One major was disputed rather than fixed: editing
migration 0001 instead of adding a forward migration. It was only ever applied to disposable test
databases, and contracts were not yet frozen.

## Departures from IMPLEMENTATION.md

- **The unit of work moved to `phalanx/uow/`,** from the planned `core/uow_postgres.py`. The spec
  says core does no I/O and the import linter enforces it.
- **`design_spec.md` and `IMPLEMENTATION.md` are untracked.** They hold private notes, so they stay
  local. `DESIGN.md` will be the public design document.
- **Added contracts:** `ToolGate`, `VerdictLog`, `ExecutionLog`, `RunStore`, `BudgetLedger`.
- **Added tables:** `runs`, `chains`, `chain_hops`, `tool_executions`, `attacker_capabilities`.
- **Zone links were dropped.** Reachability is only the `network:<zone>` capability.

## Five decisions to be able to defend

1. **The simulator holds no state.** It is a pure function of scenario, seed, call, and attacker
   state. Separate worker processes cannot disagree, a crash loses nothing, and a validator can
   replay a chain from the start to prove it.

2. **Fencing is checked under a row lock, in the commit transaction.** Each claim bumps
   `lease_version`. A commit locks the task row first and proceeds only if its version still
   matches. If a lease expires mid-commit, one of two things happens. The claim landed first, so the
   version moved and the commit is rejected with nothing written. Or the commit holds the lock, so
   the claim waits and then finds the task completed. Clocks are only the database's.

3. **An expired task is claimed directly and never passes through pending.** That avoids a race with
   the "one pending chain search per run" index. A coalesced trigger also locks the pending search
   until its transaction commits. Otherwise a search could start before the new capability is
   visible and miss it for good.

4. **Agents cannot see ground truth, by construction.** The gate returns an object with nowhere to
   hold grants. Trusted code reads grants from the execution log, where a denied call has no record.
   Evidence IDs are hashes checked by the database, and a finding cannot commit without a citation.

5. **The event log orders by transaction, then sequence.** Sequence numbers are assigned before
   commit, so transaction B with sequence 6 can commit before A with sequence 5. A reader following
   sequence alone would skip 5 forever. Reading stops short of any transaction still in flight.

## What the database enforces, and what it cannot

It enforces: an execution matches an allow verdict for the same task, attempt, step, and action. It
cannot prove the recorded fingerprint is honest. That rests on `ToolGate` being the only writer, so
Phase 2 must keep agents from ever holding a `Simulator`.
