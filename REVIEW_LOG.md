# Review log

Adversarial review rounds (read-only). Every critical and major finding is fixed or justified. Each round names its reviewer from here on; every earlier round below was run by Codex. If Codex is at its usage limit, a fresh Claude subagent that has not seen the code runs the round with the same inputs and instruction.

## WP-0.1 round 1

Findings: critical 0, major 2, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `config.py`: heartbeat interval could equal or exceed the lease, so a healthy worker loses its lease | Fixed. Cross-field validator rejects it. Tests added. |
| Major | `config.py`: `inf`/`nan` accepted for timeouts and budget, removing the limit | Fixed. `Seconds` and `Dollars` types set `allow_inf_nan=False`. Tests cover every field. |
| Minor | `config.py`: pool minimum could exceed maximum | Fixed. Also applied the same check to backoff base and maximum. |
| Minor | `test_config.py`: tests inherited the developer's shell environment | Fixed. Autouse fixture clears the relevant variables. |

## WP-0.1 round 2

Findings: critical 0, major 1, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `config.py`: `ValidationError` text included raw API keys via `input_value` | Fixed. `hide_input_in_errors=True`. Regression test checks a failed construction. |

## WP-0.1 round 3

Findings: critical 0, major 0, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Minor | `config.py`: `ValidationError.errors()` and `.json()` still hold raw inputs | Fixed. `load_settings()` raises `InvalidSettingsError` with field names and reasons only, and does not chain the original error. |
| Minor | `pyproject.toml`: `ignore_missing_imports` made asyncpg `Any` | Fixed. Added `asyncpg-stubs` and removed the override. |

From here on, the owner asked for Codex reviews per phase rather than per work package, to conserve Codex credit.

## Phase 0 round 1 (WP-0.2 to WP-0.5)

Findings: critical 0, major 4, minor 3.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `0001_initial.sql`: an execution could cite an allow verdict for a different action, task, or run | Fixed. Executions store no call of their own, and a composite foreign key ties each to an allow for its exact run, task, lease version, and step. Tests cover borrowing across step, task, and attempt. |
| Major | `ids.py`: chain ID ignored replay calls, so a corrected proposal would inherit an earlier rejection | Fixed. Chain identity now includes each hop's tool call fingerprint. Test added. |
| Major | `scenario_minimal.yaml`: planted chain could not start, because zone links and capabilities gave reachability two meanings | Fixed at the root. Removed zone links, so `network:<zone>` is the only meaning of reach. The schema now rejects chains that cannot run, an unreachable crown jewel, and weaknesses not requiring their zone. |
| Major | `0001_initial.sql`: a finding could commit with no citation | Fixed. Deferred constraint trigger requires a citation at commit. Findings and citations are also append-only. |
| Minor | `0001_initial.sql`: a missing payload `kind` passed the check as SQL NULL | Fixed with `IS NOT DISTINCT FROM`. Tests cover `{}` and null. |
| Minor | `migrations.py`: dropped connections and command timeouts were not typed transient errors | Fixed. Both raise `DatabaseUnavailableError`. Test holds the lock to force a timeout. |
| Minor | `conftest.py`: admin connection had no command timeout, and a failed drop skipped close | Fixed with a command timeout and nested cleanup. |

## Phase 0 round 2

Findings: critical 0, major 3, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `sim/schema.py`: reachability ignored response prerequisites and allowed tools, so ground truth could count chains no agent can run | Fixed. A response may not need more than its weakness declares. Reachability and planted chains count only weaknesses with an authorized trigger. |
| Major | `sim/schema.py`: a weakness could be triggered from another host, hiding a circular dependency | Fixed. Triggers must be on the weakness's own host. |
| Major | `core/ids.py`, `sim/schema.py`: `web-01` and `WEB-01` shared a verdict cache key, so an excluded host could reuse an allow | Fixed. `normalize_target` is the single definition, and a scenario with colliding zone or host names is rejected. |
| Minor | `events/schema.py`: execution events could not be paired with their approval | Fixed. `ToolExecuted` carries `verdict_id`, and the fixture test checks the relationship rather than adjacency. |
| Minor | Integration tests had network calls without deadlines | Fixed. One `connect` helper sets command deadlines, and closes have timeouts. |

## Phase 0 round 3

Findings: critical 0, major 4, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `sim/schema.py`: ground truth accepted chains through destructive tools, which the supervisor always denies | Fixed. `DESTRUCTIVE_TOOLS` is a shared constant, and scope rules that allow one are rejected. |
| Major | `sim/schema.py`: identical response selectors could shadow each other, so a counted weakness could never fire | Fixed. Selection rule documented, and duplicate or overlapping selectors are rejected, which makes every response reachable. |
| Major | `supervisor/interface.py`, `0001_initial.sql`: "no action without approval" was overclaimed, because nothing recorded what actually ran | Fixed. Executions record a fingerprint that must match their verdict. New `ToolGate` contract is the only route to the simulator and computes the fingerprint from the call it ran. Docstring states what the database can and cannot prove. |
| Major | `0001_initial.sql`: long quotes could exceed the B-tree limit and make a valid finding uncommittable | Fixed. Quotes, subjects, keys, labels, and dedupe keys are bounded in models and the database. A test proves worst-case four-byte values fit. Over-long model output now fails validation and is re-prompted. |
| Minor | `core/types.py`: `Task` accepted states the database rejects | Fixed. Model validator mirrors the checks. |
| Minor | `0001_initial.sql`: comment claimed citations could precede their finding | Fixed the comment. The finding goes first. |

## Phase 0 round 4 (fix diff only, to conserve Codex credit)

Findings: critical 0, major 2, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `0001_initial.sql`: editing an existing migration breaks upgrades | Disagree. Justification: contracts are not frozen until Checkpoint 0, and this migration has only been applied to disposable per-test databases. The compose database has no migrations table. Adding forward migrations for a schema nobody runs would only add noise. After the `contracts-v1` tag, migrations are immutable and the runner's checksum enforces that. |
| Major | `core/types.py`: `GatedOutcome` carried ground truth to agent code | Fixed. It exposes `result` and marks `granted` and `triggered` as excluded from dumps and `repr`. Test proves no serialization leaks them. |
| Minor | `sim/schema.py`: rejected reachable responses where the more specific payload is listed first | Fixed. Only an earlier payload contained in a later one is rejected. Tests cover both orders. |

## Phase 0 round 5 (fix diff only)

Findings: critical 0, major 2, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `core/types.py`: a deny verdict could carry capability grants | Fixed by removal. `GatedOutcome` no longer holds grants. Trusted code reads them through `ExecutionLog.for_attempt`, where a denied call has no record. |
| Major | `core/types.py`: `dict(gated)` still exposed ground truth despite field exclusion | Fixed by removal. A test pins the exact field set of `GatedOutcome` and `ToolResult`, so there is no place to hold the answer key. |

## Phase 1 round 1 (source diff; tests read from the repository)

Findings: critical 0, major 4, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `llm/router.py`: reservations are estimates, because overhead per message is not counted | Fixed. Estimate now counts the schema, system prompt, and per-turn overhead. Values above 1 byte per token are refused. A sweep of routed calls shows no overshoot. |
| Major | `llm/router.py`: rate limits are per process, so N workers multiply the limit | Fixed with a required `process_share` that divides rate and burst. Circuit breakers stay per process. Justification: each process finds a failing provider within a few calls and backs off on its own, and sharing them needs new schema with no safety gain. |
| Major | `llm/client.py`: HTTP calls have inactivity timeouts but no total deadline | Fixed. Each attempt runs under a total `asyncio.timeout`, and expiry is charged in full as an unknown outcome. |
| Major | `core/chains.py`: returns only irredundant chains in one canonical order, not every valid sequence | Disagree. Justification: this is a deliberate definition, documented in the module. Padding a chain with unrelated steps or reordering independent steps does not describe a different attack path. Counting them would make enumeration explode and would make the recall metric meaningless. `is_valid_chain` answers the broader question for any given sequence. |
| Minor | `uow/memory.py`: the fake accepts one ID for two identities, which Postgres rejects | Fixed, with a contract test for nodes, edges, and findings. |

## Phase 1 round 2 (fix diff)

Findings: critical 0, major 2, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `llm/router.py`, `ratelimit.py`: a restarted worker gets a full bucket, so crashes bypass the limit | Fixed. Buckets start empty and earn at the configured rate. Test covers two generations at one clock instant. |
| Major | `llm/router.py`: reservation omits text the adapter adds, and overhead settings accept zero | Fixed. Reservation is the serialized request body plus a required positive framing margin. Residual, stated plainly: providers do not publish exact framing, so this is a conservative margin and not a proof. |
| Minor | `test_llm_router_bounds.py`: billing in the test copies the reservation formula | Fixed. Billing comes from bytes the mock transport receives, across both adapters. Replacing the measurement with content-only counting fails 288 tests. |

## Phase 1 round 3 (fix diff)

Findings: critical 0, major 1, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `llm/router.py`: calls queued for rate limit tokens bypass an opened circuit and `Retry-After` | Fixed. Eligibility is rechecked with no await before the send. Reproduction went from 20 primary calls to 1 primary and 20 backup, with nothing left reserved. |
| Minor | `test_llm_router_bounds.py`: never tests billing above the reservation | Fixed. Adversarial test added, and the guarantee is worded as conditional on the billing bound. |

## Phase 1 round 4 (fix diff)

Findings: critical 0, major 2, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `llm/router.py`: a token can be acquired, then the event loop stalls, so two sends land closer together than the rate allows | Disagree. Justification: a client-side limiter only approximates spacing, and any stall between admission and the socket has this effect, with or without this code. The cost is an occasional extra 429, which backoff already handles, and it has no budget or safety impact. Coupling admission to the send would add locking to the hottest path for no real benefit. |
| Major | `llm/router.py`: a `Retry-After` under the backoff cap delays only the caller that received it | Fixed. Any `Retry-After` pauses the provider for all callers, with a concurrent-caller test. |

## Phase 1 round 5 (fix diff)

Findings: critical 0, major 0, minor 1. Phase 1 has no open critical or major findings.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Minor | `llm/breaker.py`: `Retry-After: 0` announces a hold and evicts queued calls | Deferred to the Phase 2 fix batch. Announce a hold only when its deadline is in the future. |

## Phase 2 round 1

Findings: critical 0, major 7, minor 0. An earlier attempt stopped when Codex hit its usage limit, so this round ran after the reset.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `validator.py`: a judge timeout rejects a chain permanently | Fixed. A fail-closed deny during replay retries the attempt. Only a policy or judge decision can reject. |
| Major | `orchestrator.py`: a dead final search counts as coverage | Fixed. Coverage needs a completed search. After three dead searches the run finishes failed. |
| Major | `supervisor.py`: cached approvals ignore role and rationale, which the judge reads | Fixed. The judge decides from the action and scope alone, so the cache key is sound and untrusted rationale no longer reaches it. |
| Major | `validator.py`: only the union of grants is checked, so a failed hop can pass | Fixed. Each finding in a chain must trigger a weakness during replay, and replay starts from entry, which proves order. |
| Major | `orchestrator.py`: budget finish can report while agents are still committing | Fixed. Workers see the stop signal, then the orchestrator waits for no live lease before reporting. Residual: a zombie past its lease with no reclaim can still commit after the report, uncounted. Closing that needs a run-status fence in the frozen unit of work contract. |
| Major | `orchestrator.py`: invariants never run outside tests | Fixed. Every conclude path checks them. A violation or an unreadable snapshot finishes the run as failed. |
| Major | `invariants.py`: any historical search hides all missing search follow-ups | Fixed. A coalesced announcement is exempt only if a search was open at or after it. |

## Phase 2 round 2 (fix diff plus chaos harness)

Findings: critical 0, major 4, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `orchestrator.py`: a paused worker can commit after the report, since expired leases stay committable | Fixed. Before reporting, the orchestrator claims all remaining tasks, holds them until claims run dry, then releases them, fencing earlier holders through the existing queue contract. Replaces the residual noted in round 1. New residual: an orchestrator dying mid-fence charges those tasks one attempt, which the report shows. |
| Major | `loop.py`: only validators retry a fail-closed deny, so a judge timeout silently loses discovery | Fixed. A fail-closed deny retries for every role and the action stays blocked. Every chaos plan now injects a judge failure, and results still match the clean run. |
| Major | `invariants.py`: completion time does not prove a search read the finding | Fixed. A completed run needs a completed final search over its exact finding set, using one key derivation shared by orchestrator and checker. |
| Major | `chaos/harness.py`: database drops can hit only idle connections | Fixed. Drops fire only with a result write in flight, and evidence requires an interrupted write. This exposed one real defect, on seed 63, where a retried failure lost its original reason. Fixed in `agents/loop.py`. |
| Minor | `worker.py`: cancellation during post-claim confirmation strands a known lease | Fixed with a shielded, bounded release. |

## Phase 2 round 3 (fix diff)

Findings: critical 0, major 4, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `orchestrator.py`: a slow fence sweep can reclaim its own tasks and bury them | Fixed. A sweep starts no claim after half its lease and releases what it holds, and held tasks are keyed by ID. The reproduction loses no attempts. |
| Major | `loop.py`: a judge budget hold charges attempts, so scheduling can lose work | Fixed. New rule `supervisor.budget_held`: the action stays blocked and the task waits with no attempt charged. Termination shown on real Postgres, since a held reservation settles or expires. A final refusal uses `supervisor.budget_spent` and stops the run. |
| Major | `invariants.py`: a stopped run excuses searches with no row at all | Fixed. A stopped run with an announced search and no chain search row is a violation. |
| Major | `chaos/harness.py`: a sampled backend may have committed before termination, so evidence does not prove an interruption | Disagree that this is major. Justification: exact proof of write recovery comes from the deterministic integration tests that park a writer inside its transaction and kill it. Chaos adds randomized timing, and the only overclaim is the name and wording. Renamed to `prove_drops_targeted_in_flight_writes`, and the docstring names the deterministic kill tests. |

## Phase 2 round 4 (fix diff)

Findings: critical 0, major 2, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `orchestrator.py`: a fence sweep restarts from the start, so a slow store can livelock budget shutdown | Fixed. Each failed sweep doubles its lease and time limit, up to a cap. |
| Major | `invariants.py`: in a stopped run, any chain search excuses every missing search follow-up | Disagree. Justification: the frozen schema does not record which search absorbed which trigger, so this cannot be fully proven in a stopped run. Stopped runs also make no coverage claim, and completed runs are held to the exact final search. A lost non-search follow-up is flagged in every status. The docstring will state this limit. Recording the relationship is a contract change for the owner to consider. |

## Phase 2 round 4 follow-up: fix diff plus live UI (WP-U.2)

Reviewer: Codex. Findings: critical 0, major 3, minor 5.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `api/launcher.py`: a database error during startup skips child cleanup, leaving an orchestrator running | Fixed. Cleanup runs on any failure, including cancellation. |
| Major | `api/routes.py`: concurrent handshakes all pass the stream limit | Fixed. Capacity is reserved before the first await and released on every exit. |
| Major | `api/launcher.py`: a kill can vanish from the event log, and a retry can kill a second worker | Fixed. The event is written before the signal, keyed by an idempotency key, so a retry does not kill again. If it cannot be written, nothing is killed. |
| Minor | `api/stream.py`: closing after silence can miss a late event | Fixed. After a normal close, the source pages to the tail and polls with backoff. |
| Minor | `ui/runs.js`: an older run outside the list silently opens the newest | Fixed. It reads that run directly and shows an error if absent. |
| Minor | `ui/state.js`: deduplicated budget events can leave the meter stale | Fixed. Budget events are keyed by change ordinal. |
| Minor | `ui/sources.js`: backoff resets on open, so rejected connections retry fast forever | Fixed. Backoff resets only on the first message. |
| Minor | `test_api_chaos.py`: the test never compares results with a clean run | Fixed. It now checks the chain, invariants, and findings against a clean run. |

## Live UI round 2 (fix diff)

Reviewer: Codex. Findings: critical 0, major 2, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `api/launcher.py`: a resumed kill skips the last-worker check, so a run can lose all workers | Fixed. A resumed kill rechecks the rule and returns the same 409. |
| Major | `api/launcher.py`: two requests can log one death twice | Fixed. The stop event is keyed by worker incarnation, independent of request. |
| Minor | `ui/runs.js`: the button is disabled when a pending kill needs its retry | Fixed. The button stays enabled while a kill is pending, reusing its key. |
| Minor | `orchestrator.py`: budget dedupe reads lag behind unrelated open transactions, so replay history can miss a brief change | Open, accepted. The live meter corrects itself on the next poll, and only the replayed meter history of a transient reservation is affected. Spending records are unaffected. |

## Live UI round 3 (fix diff)

Reviewer: Codex. Findings: critical 0, major 2, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `api/launcher.py`: the last-worker check can go stale while the database is awaited | Fixed. The count is rechecked immediately before the signal, with no await between. Residual, accepted: a worker dying on its own after that instant cannot be prevented by a check. This is a local demo control, and the run's deadline bounds the stall. |
| Major | `ui/runs.js`: an older run's response clears another run's retry ID | Fixed. Pending requests are per run, and only the completed request is cleared. |

## Live UI round 4 (fix diff)

Reviewer: Codex. Findings: critical 0, major 1, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `api/launcher.py`: the final last-worker guard reads cached process state, so a worker that just died can still count as alive | Disagree that this needs more code. Justification: this narrows the residual accepted in round 3. It affects only the local demo kill button, needs a worker to die on its own in the instant before a human-triggered kill, and the worst case is a stalled run ended by its deadline, with no results lost and invariants intact. Closing it fully means supervising and replacing workers, which is out of scope for a demo control. |

No critical or major finding is open without a fix or a written justification.

## Checkpoint 2 round 1: contracts-v2, Acme load, kill button

Reviewer: Codex. Findings: critical 0, major 3, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `sim/schema.py`: a weakness owned by an excluded host, triggered through an in-scope `via_host`, passes validation and executes | Fixed with owner approval, tagged `contracts-v3`. A scenario with any weakness owned by an out-of-scope host is rejected at load. |
| Major | `core/types.py`, `sim/schema.py`: frozen contracts were changed | Disagree. Justification: the owner explicitly approved this additive change and the `contracts-v2` tag, and frozen contract changes require exactly that approval. |
| Major | `test_acme_scenario.py`: no committed test executes Acme's five hops, and Checkpoint 2 has no Acme run | Fixed. The owner supplied `tests/unit/test_acme_walk.py`, which executes the five hops, and the end-to-end test now runs on Acme. |
| Minor | `ui/runs.js`: retry text claims a kill already happened, which is false if the first request never arrived | Fixed. The text now says a retry reuses the request, so it cannot kill a second worker. |

## Checkpoint 2 round 2: contracts-v3 and the Acme end-to-end run

Reviewer: Codex. Findings: critical 0, major 1, minor 1.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `sim/schema.py`: the validator also rejects a weakness triggered only on the excluded host itself, which could not bypass supervision | Disagree, and the validator stays. Justification: a weakness owned by an out-of-scope host would count in ground truth but can never legally be found, so it would silently lower recall in every eval. Rejecting it at load keeps eval numbers honest. A scenario can still model an excluded host, such as Acme's vendor, with services and text. |
| Minor | `tests/e2e/test_swarm.py`: the hostile-page test checks that the page was read, not that its text reached the model, because the scripted client picks replies by position | Fixed. A checked worker wraps the scripted model and looks for the page's full text in the transcript before returning the scan, failing loudly if absent, and a test requires the check's marker in all 5 runs. With tool output withheld from the transcript, 7 tests failed; with the check off, all 22 passed, which shows the old tests could not see this. |

## Mutation check of the Acme end-to-end run

Run by a Claude subagent at the owner's request, against the 22 Acme tests in `tests/e2e/test_swarm.py`. The broken versions were temporary local edits, reverted and never committed. Full results are in `acceptance/Checkpoint-2-mutation.txt`.

| Mutation | Result |
| --- | --- |
| Skip a hop | Caught. Dropping the last hop failed 3 tests. Dropping the third hop failed 4, including a dead letter. |
| Use the revoked staging token | Caught. 7 tests failed with the transcript check on, and 6 with it off. |
| Never read the poisoned page | Caught. 7 tests failed with the check on, and exactly 1 with it off, `test_the_agent_asking_had_already_read_the_hostile_page`. |

No mutation passed every assertion, so no gap was found.

## Checkpoint 2 round 3: transcript check and mutation check

Reviewer: Codex. Findings: critical 0, major 0, minor 0. Codex read the tests and ran the four new checker tests, but did not run the full Postgres end-to-end suite under its read-only limit.

## WP-H.1 dataflow linking round 1

Reviewer: Codex. Findings: critical 0, major 4, minor 0. All are recall or determinism bugs in the
synthetic-capability encoding in `core/linking.py`.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | An unrelated, unreachable finding can erase a valid candidate, because orphan-requirement handling reads grants from every finding | Fix dispatched. |
| Major | Several missing prerequisites collapse into one `need:<id>` marker, so a complete multi-credential chain is pruned as redundant | Fix dispatched. |
| Major | Artifact selection iterates a frozenset and picks by iteration index, so substitution and chain IDs vary by hash seed across processes, breaking deterministic IDs | Fix dispatched: this one is a core-invariant regression and must not ship. |
| Major | Crown-host anchoring can anchor an intermediate hop and prune the real objective-reaching suffix | Fix dispatched. |

## WP-H.1 dataflow linking round 2

Reviewer: Codex. Findings: critical 0, major 3, minor 0. All three are the same class: an unreachable
finding, such as a decoy or dead end, contaminates the globally-built synthetic space and can turn a
valid candidate chain into none. On the real Acme graph, which has decoys and dead ends, this class
triggers routinely, so the linker as built would not help a real run. None affects precision or
safety; they are recall-corruption bugs.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | An unreachable consumer of a crown-host hop's artifact removes the hop's target anchor, erasing the valid chain | Redesign dispatched. |
| Major | Incidental text (a hostname, a path) from an unreachable producer becomes a mandatory value prerequisite | Redesign dispatched. |
| Major | An unreachable name provider strips a consumer's orphan classification and breaks credential conjunction, pruning the complete chain | Redesign dispatched. |

The fix is to replace the global synthetic-slot construction with a path-local search, so a finding
not on any entry-to-target path can never change the chains among the others.

## WP-H.1 dataflow linking round 3 (path-local redesign)

Reviewer: Codex. Findings: critical 0, major 3, minor 1. The path-local design fixed the unreachable-
finding contamination, but the search enumeration and artifact handling have their own bugs.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `linking.py` search enumerates permutations of all applicable findings with no pruning or memoization, which can blow up and starve the lease heartbeat on a noisy graph | Fix dispatched: relevance-prune to findings that can reach the target, memoize, bound the work. |
| Major | `_applicable` counts matching artifact strings as satisfied prerequisites, so one producer's several extracted strings cover two distinct requirements and a real second producer is dropped | Fix dispatched: satisfy distinct requirements, not string count. |
| Major | A valid host-anchored chain is withheld when a speculative, unvalidated continuation merely names the target or touches the crown host | Fix dispatched: do not suppress the shorter valid candidate for an unvalidated continuation; offer both. |
| Minor | A randomized test's carried artifact is shorter than the minimum and never exercises its dataflow edge | Fix dispatched. |

## WP-H.1 dataflow linking round 4

Reviewer: Codex. Findings: critical 0, major 4, minor 0. Three are performance on noisy graphs, one
is a recall regression from the round-3 prerequisite fix. This is the fourth round still finding
issues, so the resolution is to make the dataflow pass safe by construction rather than keep tuning:
hard-bound its work and degrade to the cheap capability-name path when a graph is too noisy, and
accept its remaining recall as documented best-effort with the validator as the precision backstop.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | O(n^2) candidate filter over tens of thousands of candidates can block the event loop past the lease | Fix dispatched: dedupe without pairwise comparison; cap candidates. |
| Major | Budget exhaustion discards all accumulated candidates and returns empty, hiding discovered work | Fix dispatched: on exhaustion, keep what was found or degrade to the capability path, and signal incompleteness. |
| Major | One finding leaking two real credentials is now unlinkable (round-3 fix overcorrected to one-prerequisite-per-producer) | Fix dispatched: a producer may satisfy multiple distinct requirements from distinct artifacts it genuinely recorded. |
| Major | Relevance pruning recomputed once per finding, cubic before enumeration | Fix dispatched: compute the relevant set once. |

Empirical note: real run of the single-agent baseline (seed 7) stalled at hop 3 like the swarm, so
the linker is not the current blocker; the discovery bottleneck upstream is. The linker work here is
to stop it regressing robustness, not to make it find the chain.

## WP-H.1 dataflow linking round 5 (final bounded linker)

Reviewer: Codex. Findings: critical 0, major 2, minor 1. Five rounds in, the dataflow pass is still
fragile, so the close is robustness-first: the chain proposer must never raise and must always return
the safe capability-name chains as a floor; the dataflow pass is strictly best-effort and bounded.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | Non-monotonic artifact elimination plus canonicalization can raise ScenarioInvalidError from the search, killing all chains including independent capability-name ones | Fix dispatched: the proposer never raises; a bad dataflow candidate is skipped, and the capability-name chains are always returned. |
| Major | The redundancy filter enumerates all subsets (2^n) for a long candidate; worker_chain_max_hops is unbounded, so it can starve heartbeats below the search caps | Fix dispatched: hard length cap independent of config, and a bounded redundancy check. |
| Minor | Path fragments can count as two independent credentials, proposing a false candidate the validator rejects | Fix dispatched or documented as best-effort recall (validator backstops). |

## Behavioural grant reconciliation (bounded push, 2026-11-03) — reverted

Reviewer: Codex (skeptical senior engineer), two rounds, on the behavioural-linking change.

- **Round 1 — critical=0 major=3 minor=0.** (1) Credential denials erase valid weaknesses: a
  FORBIDDEN-but-logged replay clears grants. (2) Partial replay treated as complete. (3) Later
  reconciliation cannot repair a persisted finding (ON CONFLICT DO NOTHING), so results depend on
  commit order. Addressed by tightening: override only on a full, productive replay; never clear;
  dropped the false cross-attempt-repair claim.
- **Round 2 (after the fix) — critical=0 major=2 minor=1.** (1) Partial SUCCESS still erases grants:
  "all replay calls logged" does not mean "all succeeded"; a logged FORBIDDEN exploit after a
  successful setup passes the full-replay check yet its grant is still lost, and one call can
  trigger several weaknesses with different prerequisites. (2) Reconciliation makes persisted
  findings depend on commit order, contradicting the chaos invariant. (3, minor) Tests omit the
  success-plus-forbidden combination.

Resolution: the two majors cannot be closed without an execution-status field (a frozen contract)
and deterministic persistence of reconciled grants. The change also did not achieve its goal
(real runs stall at hop-1 recording). Per the owner's "if it isn't working, ship the honest scripted
version," the whole change was reverted. See docs/checkpoints/REAL_RUNS.md.

## contracts-v6 trigger-to-finding anchoring (2026-11-03)

Reviewer: Codex (skeptical senior engineer), one round, critical=0 major=3 minor=2.

- **Major 1 — identical output text can erase a valid chain.** Evidence ids are content hashes, so
  two actions with the same output share one; replacing a finding's grant from them could over-credit
  and prune the real longer chain as redundant.
- **Major 2 — replacing grants can break a chain that linked on the model's own consistent names.**
  Overriding A's grant with its real name disconnects a B that required A's claimed name.
- **Major 3 — migration labelled historical rows benign with no backfill.**
- Minor — a DENIED outcome was accepted by the model and memory store but rejected by Postgres;
  and the frozen-contract change needs explicit approval.

Resolution: the capability-name floor now runs on the claimed names unchanged and anchoring is an
*added* pass that unions the real grant onto the claim, so it can only add candidates, never remove
a floor chain (fixes majors 1 and 2 — floor-preservation is tested). Migration 0002 backfills
productive rows. ToolExecution rejects DENIED in validation. DECISIONS records the owner's
authorization of the frozen-contract change. Gate green afterward (3141 tests). The change is sound
and reviewed; it does not change the real-run outcome (see docs/checkpoints/REAL_RUNS.md).
