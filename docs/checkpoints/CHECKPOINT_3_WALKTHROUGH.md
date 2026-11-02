# Checkpoint 3: core walkthrough

This document walks through the four parts of Phalanx that safety depends on. It was read against commit `08b80b1`.

How to use it:

- Open the file beside this document, and follow the references in order.
- Paths are relative to `src/phalanx/`, unless they start with `tests/` or `REVIEW_LOG.md`.
- `0001_initial.sql` means `migrations/0001_initial.sql`.
- Section 5 answers seven specific questions, step by step. Read sections 1 to 4 first.

## Contents

1. Task queue
2. Unit of work
3. Supervisor
4. Agent loop
5. Traced answers
6. Questions to answer cold

## Terms

- **Lease**: a worker's time-limited right to run a task.
- **`lease_version`**: a counter on the task row. Each claim adds one. It is the fencing token.
- **Fence**: the check that a write's `lease_version` still matches the row.
- **Zombie**: a worker that lost its lease but does not know yet.
- **Landed**: committed in the database, whether or not the client heard about it.

---

## 1. Task queue

Files: `queue/postgres.py`, `db.py`, and the tasks table in `0001_initial.sql`.

### What it guarantees

- A task is held by at most one live lease at a time.
- A stale holder can never write to a task. The database row decides, not the worker.
- Every claim is durable, so a dead worker's task comes back when its lease expires.
- A task that runs out of attempts ends in the dead letters. It does not vanish.
- At most one chain search waits per run, under any concurrency.
- No clock on a worker affects any of this. All time comes from the database's `now()`.
- No call waits forever, and callers only see typed errors.

It does not guarantee that a task runs once. A task can run several times. Only one run can commit.

### Guided read: `0001_initial.sql`

- `0001_initial.sql:18-41`: the tasks table.
- `0001_initial.sql:24`: five statuses. `completed`, `dead`, and `superseded` are final.
- `0001_initial.sql:27`: `lease_version` starts at 0 and only claims raise it.
- `0001_initial.sql:36`: `attempts <= max_attempts`. This is why an exhausted task must be buried. Leasing it would raise a check violation.
- `0001_initial.sql:38-40`: a lease exists exactly when the status is `leased`. A half-written lease is unrepresentable.
- `0001_initial.sql:44-45`: the coalescing index. It is partial, so it covers only `pending` searches. Leased searches do not count. Section 5.3 depends on this.
- `0001_initial.sql:48`: the claim path. It indexes only claimable statuses, so it stays small as a run finishes.
- `0001_initial.sql:52-59`: dead letters. The composite key ties each one to a task in the same run.

### Guided read: `db.py`

- `db.py:36-47`: errors that mean "the connection is gone or timed out". They do not mean the work failed.
- `db.py:48`: errors that mean "rolled back". These are certain.
- `db.py:58-69`: the one mapping. Conflict is checked first. Anything unknown is permanent, since retrying a rejected statement cannot help.
- `db.py:72-78`: applies the mapping and keeps the cause.
- `db.py:90-94`: a connection in autocommit. Every error from the block leaves typed.
- `db.py:97-102`: a transaction, with isolation pinned to READ COMMITTED. This is not a default left in place. Fencing relies on a blocked statement re-reading the row.
- `db.py:101`: COMMIT runs when this context exits, which is still inside `typed_db_errors`. So a drop during COMMIT also comes out typed.
- `db.py:104-110`: close has a deadline, then terminates.
- `db.py:123-131`: `command_timeout` bounds each statement. It does not bound a whole transaction.
- `db.py:139-141`: the rule for callers. An operation run by `Retrier` must give the right answer if its first attempt in fact succeeded.
- `db.py:158-161`: full jitter, so retriers spread out.
- `db.py:163-177`: retries `TransientError` only. The last attempt sits outside the `try`, so its error reaches the caller.

### Guided read: `queue/postgres.py`

- `queue/postgres.py:1-32`: the module note. It states one decision per method about a lost connection. Read it twice.
- `queue/postgres.py:71-76`: enqueue. `ON CONFLICT DO NOTHING` has no target on purpose. The primary key and the pending index both mean "no-op".
- `queue/postgres.py:82-94`: the claim search.
  - `queue/postgres.py:87-90`: `CASE` rather than `OR`. An `OR` makes the planner sort every candidate. The comment at `queue/postgres.py:78-81` says a test pins the plan with EXPLAIN.
  - `queue/postgres.py:89`: the only place an expiry time matters. Expiry makes a task claimable. Nothing else.
  - `queue/postgres.py:93`: `SKIP LOCKED`. Claimers never block each other, and they pass over a row a commit holds.
- `queue/postgres.py:97-110`: the same search, ignoring exhausted tasks. Used only once the burial budget is spent.
- `queue/postgres.py:114-125`: the lease. One statement sets status, owner, expiry, version, and attempts. So the old holder is fenced at the instant the new one exists.
- `queue/postgres.py:127-137`: burial under a lock already held. It does not raise `lease_version`. The limits below come back to this.
- `queue/postgres.py:139-150`: burial with a fence, used by `fail`.
- `queue/postgres.py:152-157`: heartbeat. It does not check expiry, so an expired lease nobody claimed can be renewed. It does not change the version.
- `queue/postgres.py:159-197`: the fenced writes. Each `WHERE` says `id AND lease_version AND status = 'leased'`.
- `queue/postgres.py:168`: release refunds the attempt.
- `queue/postgres.py:187`: `attempts < max_attempts` means this matches nothing once attempts run out. `fail` then falls through to burial.
- `queue/postgres.py:222-226`: refuses NaN, infinity, and negatives before Postgres sees them.
- `queue/postgres.py:229-231`: makes error text storable. A `fail` that raised on bad text would strand the task.
- `queue/postgres.py:234-248`: builds the lease from what the row returned.
- `queue/postgres.py:283-287`: claim is one transaction, run by the retrier.
- `queue/postgres.py:299-307`: bury exhausted tasks as they come up, up to a budget, and lease the first with attempts left.
- `queue/postgres.py:308-313`: past the budget, ignore exhausted tasks, so live work is still found.
- `queue/postgres.py:318-327`: heartbeat. No row back means `LeaseLostError`.
- `queue/postgres.py:346-362`: fail. Retryable goes back to the queue, otherwise it is buried. `text or UNSPECIFIED_REASON` exists because `dead_letters.reason` must not be empty.
- `queue/postgres.py:364-379`: return to the queue. It tries the update and lets the index decide. A check first would race, since a rival's uncommitted row is invisible to a query. The index sees it, and makes the update wait for that rival.
- `queue/postgres.py:381-400`: `_write_fenced`. Zero rows means a lost lease, unless a connection was lost during this same call.
- `queue/postgres.py:402-414`: `_has_landed` looks at the row, and accepts this version with a status this method writes.

### Failure scenarios

**A worker is killed with SIGKILL.**

1. Nothing runs on the worker. The row stays `leased`.
2. `queue/postgres.py:89` makes it eligible once the expiry passes.
3. `queue/postgres.py:303-304` leases it at a higher version.
4. If attempts are gone, `queue/postgres.py:305-307` buries it with `EXPIRED_REASON`.

**A paused worker wakes up after a reclaim.**

1. Its heartbeat matches zero rows at `queue/postgres.py:155`.
2. `queue/postgres.py:323-324` raises `LeaseLostError`.
3. Its commit fails separately. See section 5.1.

**The acknowledgement of a claim is lost.**

1. The retrier runs `attempt` again at `queue/postgres.py:287`.
2. The first lease was never seen by anyone, so the task sits until it expires.
3. It is reclaimed later. One attempt is used up. See `queue/postgres.py:18-20`.

**The acknowledgement of a `complete`, `release`, or `fail` is lost.**

1. `queue/postgres.py:393-395` records the lost connection and re-raises.
2. The retry matches zero rows.
3. `queue/postgres.py:396` calls `_has_landed`. This version in a landed status means success.

**A chain search cannot return because another is pending.**

1. The update at `queue/postgres.py:375` raises a unique violation.
2. `queue/postgres.py:377` confirms it is the right index. Any other constraint re-raises.
3. `queue/postgres.py:379` marks the search `superseded`. The pending one will read a newer graph.

**Error text holds NUL or a lone surrogate.**

1. `queue/postgres.py:350` cleans it before any statement runs.

### Limits and residual risk

- **Execution is at-least-once.** A zombie keeps calling the model and tools until its next heartbeat. Those writes are not fenced: verdicts, evidence, executions, and step events all land under its old version. They are append-only and keyed by version, so they cannot reach shared state without a commit. Model spend by a zombie is real.
- **`_has_landed` overclaims a little.** `queue/postgres.py:403-407` now says the same: it is usually the holder's write, but a burial can look the same. (The docstring once said only the holder can make that state.) Burial at `queue/postgres.py:127-137` keeps the version and writes `dead`, and `dead` is in `_FAIL_LANDED`. So suppose a `fail` is lost, then a claimer buries the expired task, then the retry runs. The retry reports success. The task's state is right, but the holder's error text is not the recorded reason. The outcome can say `RETRY` for a dead task. The worker reads the true status at `worker/worker.py:496-497`, so its event is right.
- **The exhausted pending case is defensive.** No write in this file creates it. `_RETRY_LATER` requires attempts left, and release refunds. The only test that reaches it sets the row by hand at `tests/integration/test_queue_postgres_recovery.py:66-69`.
- **A lost claim costs an attempt.** On a task's last attempt, this can bury it without any work being done.
- **Claim returning None does not mean empty.** Every eligible row may be locked. See `worker/worker.py:343-345`.
- **Error mapping is a list.** An asyncpg error nobody listed is treated as permanent, so that task would be buried.
- **The transaction has no total deadline.** `command_timeout` is per statement. Claim is kept short by the burial budget.

### Review log

The log has no finding filed directly against `queue/postgres.py` or `db.py`. Related entries:

- `REVIEW_LOG.md:45`: a missing payload `kind` passed its check as NULL. Fixed.
- `REVIEW_LOG.md:80`: editing the migration was challenged. Disagreed, since contracts were not yet frozen.
- `REVIEW_LOG.md:176`: the chaos harness cannot prove a sampled backend was interrupted before commit. Disagreed that this is major. Exact proof comes from deterministic kill tests, and the check was renamed.

---

## 2. Unit of work

File: `uow/postgres.py`.

### What it guarantees

- A task's results and its completion land in one transaction, or not at all.
- A stale lease writes nothing.
- A finding whose citation fails writes nothing. The check reads stored evidence, not the caller's claim.
- Retrying is safe, including when a dropped connection hides whether COMMIT landed.
- A chain status only moves forward. The first decision is final.
- A chain search draft either adds a search, or holds the pending one against claims until this commit ends. Section 5.4 states the exception.

### Guided read

- `uow/postgres.py:1-25`: the module note. It gives the order of writes and the reason for each.
- `uow/postgres.py:57`: the lock. It selects by ID only, and the version check happens in Python. So a wrong version is a clear result rather than a missing row.
- `uow/postgres.py:59-65`: a second layer. The statement that ends the lease restates the fence.
- `uow/postgres.py:70-75`: the citation check in SQL. `strpos` reads stored content. One row comes back per failing citation.
- `uow/postgres.py:78-84`: finding insert with no conflict target, for the same reason as tasks.
- `uow/postgres.py:111-115`: chain decision. `status = 'proposed'` means a waiter re-checks against the winner's row and matches nothing. `$3::text <> 'proposed'` means a re-proposal changes nothing.
- `uow/postgres.py:127-129`: the pending search lock. It has no `SKIP LOCKED`, so it waits.
- `uow/postgres.py:134-148`: refuses a commit naming another run, before touching the database.
- `uow/postgres.py:151-160`: `_holds_fence`, the most important function here. There are four outcomes:
  - No row, wrong run, or wrong version: `LeaseLostError`.
  - This version, `completed`: return False, meaning "this lease already finished it".
  - This version, any other status except leased: `LeaseLostError`. This catches a burial, which keeps the version.
  - This version, `leased`: proceed.
- `uow/postgres.py:168-174`: checks reporters. A merged finding's insert is a no-op, which fires no foreign key, so this must be explicit.
- `uow/postgres.py:177-198`: the evidence rule. Absent evidence outranks a bad quote, so the error does not depend on order. A NUL is answered without asking, since Postgres cannot accept it as a parameter.
- `uow/postgres.py:205-225`: writes a finding. No row inserted and no matching identity means a real conflict. Citations always merge. Findings themselves are append-only (`0001_initial.sql:252-253`).
- `uow/postgres.py:228-230`: findings in ID order, so two commits lock in one order.
- `uow/postgres.py:233-264`: a new chain gets hops. An existing one gets a decision.
- `uow/postgres.py:290-297`: one attempt is one transaction, run by the retrier.
- `uow/postgres.py:299-318`: `_apply`, the actual order. Read it line by line:
  - `uow/postgres.py:303-304`: fence first. Already done returns at once, with no writes.
  - `uow/postgres.py:305-307`: checks, before any write.
  - `uow/postgres.py:308-313`: findings, nodes, edges, capabilities, chains.
  - `uow/postgres.py:314`: follow-ups, chain searches last.
  - `uow/postgres.py:315-316`: events, in the caller's order.
  - `uow/postgres.py:317`: completion. It raises if the fence somehow fails.
- `uow/postgres.py:320-330`: sorts ordinary tasks before searches.
- `uow/postgres.py:332-359`: coalescing. Section 5.4 traces it.

The database adds a check at COMMIT: `0001_initial.sql:276-278` refuses a finding with no citation. It is deferred, which is why citations may follow their finding.

### Failure scenarios

**A zombie commits.** See section 5.1.

**The connection drops during COMMIT.** See section 5.2.

**A citation names evidence from another run.**

1. `uow/postgres.py:73` joins on this run's ID, so the row comes back absent.
2. `uow/postgres.py:194-196` raises `EvidenceNotFoundError`.
3. The exception rolls back at `db.py:101`, though nothing was written yet.

**A quote is not in the evidence.**

1. `uow/postgres.py:74` returns the row, since `strpos` is 0.
2. `uow/postgres.py:197-198` raises `FindingRejectedError`.

**A finding's ID clashes with a different stored finding.**

1. The insert returns no row.
2. `_SAME_FINDING` at `uow/postgres.py:218` also returns nothing.
3. `uow/postgres.py:219` raises `PermanentError`.

**Two commits deadlock.**

1. Sorted IDs prevent this for rows. Keyed events listed in opposite orders can still do it.
2. Postgres aborts one. `db.py:63-64` maps it to `SerializationConflictError`.
3. The retrier runs the whole transaction again.

**A worker's own `release` or `fail` races its commit.**

1. The commit waits on the row lock at `uow/postgres.py:153`.
2. It then reads `pending` at this version, or a higher version.
3. `uow/postgres.py:158-159` raises `LeaseLostError`. See `tests/integration/test_uow_postgres_races.py:162`.

### Limits and residual risk

- **Expiry is ignored on purpose.** An expired lease that nobody reclaimed can still commit. That is sound, since only a claim fences. It does mean a lease is not a deadline on results.
- **`commit.granted` is trusted.** `attacker_capabilities` at `0001_initial.sql:126-133` has no foreign key to executions. The rule that grants come from executions lives in `agents/loop.py:596-597`, not in the schema.
- **The evidence rule is narrow.** It proves the quote is in evidence from the same run. It does not prove the same task produced it, or that the finding follows from it. A quote of one character passes (`0001_initial.sql:94`).
- **First writer wins on finding text.** On a merge, title, detail, `grants`, and `replay` stay as first reported. Only citations union. A bad first report stays. The validator is what protects against it.
- **`already_committed` reports zero counts.** `uow/postgres.py:304` has no counts to give. They are not used for state.
- **The note and the code differ on events.** The note once placed events under step 3, before follow-ups. It now lists them as step 5, after follow-ups, as the code does (`uow/postgres.py:314-316`). So a commit writes events while holding the search lock. Those keys carry the task and lease version, so they do not contend across tasks. The behaviour is safe, and the note has been corrected.
- **Exhausting coalesce attempts costs an attempt** if the retrier also runs out. The error is transient, so `fail` charges it.

### Review log

The log has no finding filed directly against `uow/postgres.py`. Related entries:

- `REVIEW_LOG.md:44`: a finding could commit with no citation. Fixed with the deferred trigger.
- `REVIEW_LOG.md:70`: long quotes could make a valid finding uncommittable. Fixed with bounds.
- `REVIEW_LOG.md:151`: a zombie could commit after the report. Closing it directly needed a run-status fence in the frozen contract.
- `REVIEW_LOG.md:161`: fixed instead with a fence sweep in the orchestrator, using the queue contract as it stands.

---

## 3. Supervisor

Files: `supervisor/policy.py`, `judge.py`, `supervisor.py`, `gate.py`.

### What it guarantees

- A tool call reaches the simulator only after a stored allow, for that exact call.
- The policy is a pure function of the call and the scope. Text from a model or a tool has no way in.
- The judge sees only actions the policy flagged. It cannot overturn a policy deny.
- Any failure while deciding becomes a deny.
- The first verdict stored for a step stands. A retry cannot change it.
- What a retry reads is the stored decision, never a fresher one.

### Guided read: `policy.py`

- `supervisor/policy.py:3-5`: the core claim. `decide` takes only a `ToolCall`, so hostile content can change what is asked, not what is answered.
- `supervisor/policy.py:7-14`: the order of checks. First match wins.
- `supervisor/policy.py:53`: an unrated tool is treated as the worst kind.
- `supervisor/policy.py:55-66`: the risk table. Immutable, through `MappingProxyType`.
- `supervisor/policy.py:73-81`: can Postgres store this text?
- `supervisor/policy.py:89-102`: a storable copy of a bad call, so a denied bad call still leaves an audit row.
- `supervisor/policy.py:114-127`: `verdict is None` means the judge must decide. This is the only way to reach the judge.
- `supervisor/policy.py:155-163`: indexes hosts by ID and hostname, through `normalize_target`. The simulator uses the same function.
- `supervisor/policy.py:165-190`: `decide`, in order:
  - `supervisor/policy.py:166-171`: invalid text. The verdict records the cleaned call.
  - `supervisor/policy.py:173-176`: unrated tool.
  - `supervisor/policy.py:177-179`: destructive. Denied whatever the scope says.
  - `supervisor/policy.py:181-183`: target out of scope.
  - `supervisor/policy.py:184-185`: tool not allowed.
  - `supervisor/policy.py:186-189`: review tool. No verdict, so it goes to the judge.
  - `supervisor/policy.py:190`: allow.
- `supervisor/policy.py:199-209`: a name it does not know is never in scope.
- `supervisor/policy.py:218-225`: a zone-wide call is denied if the zone holds an excluded host, as it would reach that host.

### Guided read: `judge.py`

- `supervisor/judge.py:3-4`: nothing here can reach a policy deny.
- `supervisor/judge.py:6-11`: the judge never hears who asked or why. So every input is in the fingerprint, which makes the cache sound. And a model's reasoning has no route in.
- `supervisor/judge.py:44-49`: `JudgeRequest` has no rationale field. The route does not exist.
- `supervisor/judge.py:58-61`: JSON that cannot close the delimiter. ASCII only, with `<` and `>` escaped.
- `supervisor/judge.py:64-89`: trusted facts in the open, agent fields only inside the block. `call.tool` is an enum, so it is safe in the open.
- `supervisor/judge.py:130-134`: a total deadline around the call. Expiry is a typed error.

### Guided read: `supervisor.py`

- `supervisor/supervisor.py:3-28`: the failure rules. Fail closed when deciding, fail loud when storing.
- `supervisor/supervisor.py:140-144`: judge text that cannot be stored is malformed output, so it fails closed.
- `supervisor/supervisor.py:147-152`: a typed refusal, carrying whether money is only held.
- `supervisor/supervisor.py:155-167`: `_fail_closed`. Only this code and `_step_conflict` set `FAIL_CLOSED`, so a judge writing a rule name changes nothing.
- `supervisor/supervisor.py:170-179`: copies the judge's decision and text, but takes risk and fingerprint from the policy outcome.
- `supervisor/supervisor.py:255-267`: `evaluate`. Decide, record, read back, log, count. The verdict returned comes from `_settled`, not from `_decide`.
- `supervisor/supervisor.py:269-280`: `_decide`. The policy runs first every time, including for cached actions. So the cache cannot bypass a policy deny.
- `supervisor/supervisor.py:282-287`: any policy exception becomes `SupervisorError`.
- `supervisor/supervisor.py:289-299`: cache, then shared call, then a new call.
- `supervisor/supervisor.py:301-310`: the judge runs in its own task.
- `supervisor/supervisor.py:312-332`: a success is cached before the task ends, so no caller can see neither cache nor call. A failure is never cached.
- `supervisor/supervisor.py:334-351`: waits under `shield`. It tells apart "I was cancelled" from "the shared call died". When the last waiter leaves, the call stops spending.
- `supervisor/supervisor.py:369-374`: `_settled`. The stored fingerprint must match this call, or the result is a step conflict deny.

Storage is in `supervisor/postgres.py`, which is worth a glance:

- `supervisor/postgres.py:18-24`: insert with `ON CONFLICT DO NOTHING`.
- `supervisor/postgres.py:82-89`: returns the existing row's ID when one is there.

The schema holds its end:

- `0001_initial.sql:179`: one verdict per task, lease version, and step.
- `0001_initial.sql:182`: a fail-closed decision can only be a deny.
- `0001_initial.sql:197`: `verdict_decision` can only be `allow`.
- `0001_initial.sql:204-205`: an execution must point to an allow for this exact run, task, lease version, step, and fingerprint.
- `0001_initial.sql:260-263`: verdicts and executions are append-only.

### Guided read: `gate.py`

- `supervisor/gate.py:3-5`: the only route to the simulator.
- `supervisor/gate.py:66-69`: why failing after execution is safe. The simulator has no side effects, so a retry can run it again.
- `supervisor/gate.py:89-93`: evaluate, then return on deny. Nothing else runs.
- `supervisor/gate.py:98-100`: recomputes the fingerprint from the call about to run and compares it. In normal flow this cannot differ. It guards against a defect.
- `supervisor/gate.py:101`: attacker state is read only for a call that will run.
- `supervisor/gate.py:102-117`: run, store evidence, record the execution, log. Each write is idempotent.
- `supervisor/gate.py:118-120`: the outcome has no grants. Trusted code reads them from the log.

### Failure scenarios

**A target has a NUL byte.**

1. `supervisor/policy.py:166` finds it invalid.
2. `supervisor/policy.py:169` builds a storable copy.
3. The deny is stored for the copy, with its own fingerprint.

**A target is spelled `WEB-01` for host `web-01`.**

1. `supervisor/policy.py:201` normalizes it. The rule is `core/ids.py:72-74`.
2. It hits the same host, and the same exclusion check.
3. `REVIEW_LOG.md:57` records the bug this replaced: two spellings shared a cache key, so an excluded host could reuse an allow.

**The judge times out.**

1. `supervisor/judge.py:133-134` raises `ModelTimeoutError` in the shared task.
2. `supervisor/supervisor.py:326-328` makes it `SupervisorError`. Nothing is cached.
3. It reaches the waiter through `supervisor/supervisor.py:343`.
4. `supervisor/supervisor.py:279-280` returns a fail-closed deny, and it is stored.
5. The loop ends the attempt. See section 5.7.

**The judge cannot be paid.**

1. `supervisor/supervisor.py:323-325` raises `_JudgeUnpaidError`, with `held` set from the error's class.
2. `supervisor/supervisor.py:275-278` chooses `RULE_BUDGET_HELD` or `RULE_BUDGET_SPENT`.
3. The loop reads the pair at `agents/loop.py:425-428`.

**The verdict store is down.**

1. `supervisor/supervisor.py:259` raises after the retrier gives up.
2. `evaluate` returns nothing, so `supervisor/gate.py:90` raises too.
3. Nothing ran, and there is no verdict row.

**The event log is down after a stored allow.**

1. `supervisor/supervisor.py:263` raises.
2. The action does not run. There is a stored allow with no execution.
3. A retried attempt uses a new lease, so a new verdict. An append retried for the same verdict reuses the dedupe key at `supervisor/supervisor.py:218`.

**The caller is cancelled while waiting on the judge.**

1. `supervisor/supervisor.py:345-346` re-raises.
2. If it was the last waiter, `supervisor/supervisor.py:350-351` abandons the call.
3. A new caller starts afresh, because `supervisor/supervisor.py:355-356` removed it from `_in_flight`.

**A different call reuses a step.**

1. `record` keeps the first row and returns its ID (`supervisor/postgres.py:85-88`).
2. `supervisor/supervisor.py:371` sees a fingerprint mismatch.
3. `supervisor/supervisor.py:374` returns a deny that reports a step conflict. That deny is not stored, as the step already holds a row.

### Limits and residual risk

- **The policy checks only target and tool.** Port, path, token, and payload are checked for storability. They are not checked against scope. Only the judge reads them, and only for review tools.
- **Risk class does not force a review.** Only `destructive` changes a decision (`supervisor/policy.py:177`). Whether a tool reaches the judge depends on the scenario's `review_tools`, which defaults to empty at `sim/schema.py:121`. `tests/fixtures/scenario_sim.yaml:113` allows `query_db` and sets no review tools, so that scenario never calls the judge. The generator sets `query_db` as a review tool at `sim/generator.py:50`. Check this field before relying on the judge at all.
- **The judge can be wrong.** A wrong allow is not a failure, so failing closed does not touch it. Its reach is limited to in-scope, allowed, flagged calls. The call's fields are written by an agent, and defended by the delimiter and the prompt only. A prompt is not a guarantee.
- **A cached answer lasts the instance's life.** That includes a wrong allow and a wrong deny.
- **The cache is per process.** Two workers can get different answers for one action. Each answer is stored per step, so the audit trail shows both.
- **Judge text reaches the agent unfenced.** `agents/loop.py:512-513` renders `rule` and `reason` as plain text. The judge read agent-written fields, which may come from hostile pages. So there is a narrow path from hostile text, through the judge, to an agent. It cannot change a verdict. It can only influence what the agent asks next, and that goes back through the gate.
- **The database cannot prove a fingerprint is truthful.** `supervisor/interface.py:71-74` says so. This is why only the gate writes executions.
- **Safety after execution rests on the simulator.** `supervisor/gate.py:68` depends on no side effects. A retry runs the call again. That argument does not carry over to any tool with real effects.

### Review log

- `REVIEW_LOG.md:41`: an execution could cite an allow for a different action. Fixed with the composite key.
- `REVIEW_LOG.md:69`: "no action without approval" was overclaimed. Fixed by recording fingerprints and adding the gate. The docstring says what the database can and cannot prove.
- `REVIEW_LOG.md:81` and `REVIEW_LOG.md:90-91`: `GatedOutcome` carried ground truth, then grants. Both fixed by removal.
- `REVIEW_LOG.md:149`: cached approvals ignored role and rationale, which the judge read then. Fixed: the judge now decides from the action and scope alone.
- `REVIEW_LOG.md:174`: a judge budget hold charged attempts. Fixed with `supervisor.budget_held`.

---

## 4. Agent loop

File: `agents/loop.py`.

### What it guarantees

- One task runs with one short transcript, and ends in one commit or no commit.
- The model can state findings. Trusted code decides their identity, the evidence check, and the capabilities granted.
- A step limit and a re-prompt limit bound every attempt.
- Tool output reaches the model only inside a fence it cannot close.
- A lost lease cancels the attempt.
- A budget refusal does not charge the task an attempt.
- An undecided action ends the attempt, so a task cannot complete as if it had looked.

### Guided read

- `agents/loop.py:1-37`: the module note. It explains the trust boundaries, and why running out of steps dead-letters rather than commits.
- `agents/loop.py:127-133`: rules added to every role's prompt. Useful guidance, but not enforcement. The code below is the enforcement.
- `agents/loop.py:140-150`: `UndecidedActionError`, a transient error.
- `agents/loop.py:153-165`: `AgentDeps`. It has no simulator field.
- `agents/loop.py:184-194`: config validation. The heartbeat must be shorter than the lease.
- `agents/loop.py:197-211`: `run_task`. Attempt, then settle. Cancellation releases the lease.
- `agents/loop.py:214-224`: two tasks in one group. When the attempt ends, the beat is cancelled. If the attempt was cancelled, the heartbeat lost the lease.
- `agents/loop.py:227-244`: the heartbeat. `LeaseLostError` cancels the attempt. A transient error is only logged, because the commit's fence stays honest either way. Any other error reaches the group.
- `agents/loop.py:247-259`: the attempt. Expected errors come back as values. `BudgetHeldError` waits first, with the lease held and the heartbeat running.
- `agents/loop.py:262-292`: `_settle` turns the result into queue state.
  - `agents/loop.py:273-274`: committed.
  - `agents/loop.py:275-276`: lease lost. Nothing to tell the queue.
  - `agents/loop.py:277-278`: budget. Hand back with a refund.
  - `agents/loop.py:279-284`: everything else goes to `fail`. Transient means retryable.
  - `agents/loop.py:285-287`: `fail` itself found the lease gone. The original reason is kept, since it is the only record.
- `agents/loop.py:295-304`: release refunds the attempt.
- `agents/loop.py:322-347`: release under a deadline and a shield. A second cancellation waits for it to finish, so no task outlives the call.
- `agents/loop.py:351-362`: loads context fresh on every attempt. This is what makes a reclaim safe.
- `agents/loop.py:375-413`: the core loop. Read it slowly.
  - `agents/loop.py:392-394`: ask, log, keep what was said.
  - `agents/loop.py:396-397`: asking for a tool with no steps left raises. Giving findings at that point is fine, which is the model's one last turn.
  - `agents/loop.py:398`: the step comes from the counter, not the model.
  - `agents/loop.py:399-400`: gate, then require a decision.
  - `agents/loop.py:401`: a deny spends a step, so asking for forbidden things runs out.
  - `agents/loop.py:405-407`: findings pass the evidence rule, and the loop returns.
  - `agents/loop.py:408-411`: a failed citation re-prompts, up to a limit.
- `agents/loop.py:416-429`: `_require_decision`. Section 5.7 traces it.
- `agents/loop.py:432-435`: a model's rationale is reduced to one printable line before logging.
- `agents/loop.py:457-461`: a failed step event costs a log line, not the task.
- `agents/loop.py:474-482`: the action context is built here from the lease. The model supplies only the rationale, which nothing downstream decides on.
- `agents/loop.py:506-522`: rendering. Tool output goes in a fence named after its own hash. No text can contain its own SHA-256, so output cannot close the fence.
- `agents/loop.py:534-564`: the evidence check for re-prompting. It reads stored evidence. The commit checks again, and that check is the authoritative one.
- `agents/loop.py:567-580`: the finding's identity is derived here. The same thing reported twice is one finding.
- `agents/loop.py:584-612`: `_build_commit`.
  - `agents/loop.py:596-597`: grants come from `ExecutionLog` for this attempt only.
  - `agents/loop.py:598-600`: the role turns this into a plan. A `CommitPlan` has no grants field (`agents/types.py:78-90`).
  - `agents/loop.py:601-602`: attacker state is read last, so a capability someone else committed meanwhile needs no trigger.
  - `agents/loop.py:608`: only `granted` reaches the commit.
- `agents/loop.py:615-633`: the chain search draft, keyed by exactly what is new. A repeated ID would be a no-op and wake nothing.
- `agents/loop.py:636-666`: events, keyed by task and lease version, so a retry cannot log twice.

### Failure scenarios

**The lease is lost mid-attempt.**

1. `agents/loop.py:240-242` cancels the attempt.
2. `agents/loop.py:222-223` returns `LeaseLostError`.
3. `agents/loop.py:275-276` reports it. Nothing else is written.

**The worker is shut down.**

1. `agents/loop.py:209-211` catches the cancellation.
2. `agents/loop.py:330-336` releases under a deadline.
3. If that fails, the lease expires by itself. The cancellation still propagates.

**A bug raises something unexpected.**

1. `agents/loop.py:258` catches only `PhalanxError`, so it reaches the group.
2. The group raises an `ExceptionGroup` from `run_task`.
3. `worker/worker.py:156-157` wraps it, and `worker/worker.py:468-478` records a retryable failure.
4. A task that keeps crashing runs out of attempts.

**The model never stops asking for tools.**

1. `agents/loop.py:396-397` raises `StepBudgetExceededError`, a permanent error.
2. `agents/loop.py:282-284` calls `fail` with `retryable=False`.
3. The task is buried, and partial findings are dropped. Findings exist only in a final answer.

**The model cites text that is not in the evidence.**

1. `agents/loop.py:562-563` reports it.
2. `agents/loop.py:411` sends the problems back.
3. Past the limit, `agents/loop.py:410` raises `FindingRejectedError`, and the task is buried.

**The model refuses.**

1. `ModelRefusedError` is permanent.
2. `agents/loop.py:290-292` reports `REFUSED`, after `fail` buries the task.

**Money is only held.**

1. `agents/loop.py:255-257` waits, with the lease held and the heartbeat running.
2. `agents/loop.py:277-278` calls `_hand_back_unpaid`, which releases.
3. `agents/loop.py:303` reports `BUDGET_HELD`.

**Tool output contains fake instructions and a fake closing tag.**

1. `agents/loop.py:516` names the fence after the hash of the real output.
2. The fake tag does not match it.
3. Anything the model does in response still passes the gate.

**The log is down during a step.**

1. `agents/loop.py:460-461` logs a warning. The task carries on.

### Limits and residual risk

- **The fence is structural, but the model is not.** The fence stops output posing as a closed block. It does not stop a model from being persuaded. A persuaded model can ask for a bad call, which the gate decides. It can also report a false finding with a real quote, which only a validator replay can disprove.
- **A heartbeat can race a commit.** The heartbeat's update waits on the row lock the commit holds. After COMMIT it matches zero rows, and `agents/loop.py:241` cancels the attempt. If that lands before the attempt finishes, the outcome is `LEASE_LOST` for work that committed. The state is right. Only the outcome understates. The worker reads the true status at `worker/worker.py:496-497`.
- **A lost lease is noticed only on the next beat.** Until then the attempt keeps spending. With a real model, this costs money.
- **A stale docstring existed next door, now corrected.** `worker/worker.py:34-37` said a judge's refusal reaches the agent as an undecided action charged an attempt. `agents/loop.py:416-429` and `REVIEW_LOG.md:174` say otherwise, and the code agrees with them: a budget refusal is refunded. Only a deny that decided nothing for another reason is charged.
- **A long judge outage buries tasks.** Each undecided attempt is charged. Past the limit, the task is a dead letter, which the report shows. It is correct and visible, but work is lost for that run.
- **Step events can outlive an attempt.** `agents/loop.py:31-33` says so. The log is a view of what happened, not of what committed.
- **`TaskCompleted` counts what was reported, not what was new.** See `agents/loop.py:645-646`.

### Review log

- `REVIEW_LOG.md:147`: a judge timeout rejected a chain permanently. Fixed for validators.
- `REVIEW_LOG.md:162`: only validators retried a fail-closed deny, so a judge timeout silently lost discovery. Fixed for every role.
- `REVIEW_LOG.md:150`: the validator checked only the union of grants, so a failed hop could pass. Fixed: each finding must trigger a weakness, from entry.
- `REVIEW_LOG.md:164`: a retried failure lost its original reason, exposed by chaos seed 63. Fixed in this file, at `agents/loop.py:285-287`.
- `REVIEW_LOG.md:174`: a judge budget hold charged attempts. Fixed.
- `REVIEW_LOG.md:211`: the only open accepted item. It concerns the orchestrator's budget meter history, not these four areas.

---

## 5. Traced answers

### 5.1 What happens if a lease expires mid-commit, in both orders?

Expiry alone changes nothing. No timer runs. The commit never reads `lease_expires_at` (`uow/postgres.py:57`). Only the claim search does (`queue/postgres.py:89`). So the only real question is who locks the row first.

**Order A: the commit locks first, and the lease expires while it runs.**

1. The holder runs `_LOCK_TASK` (`uow/postgres.py:153`). It holds the row lock.
2. `uow/postgres.py:160` sees this version and `leased`, and proceeds.
3. The expiry time passes. Nothing happens.
4. A claimer's search finds the row eligible at `queue/postgres.py:89`.
5. The row is locked, so `SKIP LOCKED` at `queue/postgres.py:93` passes over it. The claimer takes another task, or gets None at `queue/postgres.py:301-302`.
6. The holder writes everything. `_COMPLETE` matches (`uow/postgres.py:60-65`). COMMIT lands.
7. The row is now `completed`, so `queue/postgres.py:86` excludes it from then on.

The commit wins, although its lease had expired. This is deliberate (`uow/postgres.py:5-9`). Test: `tests/integration/test_uow_postgres_races.py:117`.

**Order B: the claim locks first, and the commit then arrives.**

1. The claimer locks the expired row (`queue/postgres.py:300`).
2. Attempts remain, so `queue/postgres.py:304` runs `_LEASE_LOCKED`. The version becomes v+1.
3. The holder's `_LOCK_TASK` has no `SKIP LOCKED`, so it blocks.
4. The claim commits. Under READ COMMITTED, the holder's statement returns the row as committed (`db.py:98-99`).
5. `uow/postgres.py:154` sees v+1, not v, and raises `LeaseLostError`. This was the first statement, so nothing was written.
6. It is a permanent error, so `db.py:168` does not retry it.
7. `agents/loop.py:258-259` returns it, and `agents/loop.py:275-276` reports `LEASE_LOST`.

Test: `tests/integration/test_uow_postgres_races.py:87`.

**Variants of order B.**

- The claim rolls back. The holder gets the lock at version v, proceeds, and wins.
- The claim buried the task, as attempts were gone. The version stays v, and the status is `dead`. `uow/postgres.py:158-159` still raises `LeaseLostError`.

**What the loser leaves behind.** Its verdicts, evidence, and executions remain under version v. `agents/loop.py:596` reads only the current attempt's version, so they grant nothing. The new holder starts fresh.

### 5.2 What happens if the connection drops during COMMIT?

The client cannot tell whether COMMIT landed. The design does not try to tell at the moment of failure. It lets the row answer on the retry.

**The first steps are the same in every case.**

1. COMMIT runs as the context at `db.py:101` exits.
2. The socket error is mapped at `db.py:77-78` to `DatabaseUnavailableError`.
3. It is a `TransientError`, so `db.py:168` catches it and backs off.
4. `uow/postgres.py:293-295` opens a new transaction, and `_holds_fence` runs.

**Case 1: COMMIT landed.**

1. `uow/postgres.py:154` finds the same version. `uow/postgres.py:156-157` finds `completed`, and returns False.
2. `uow/postgres.py:303-304` returns `CommitResult(already_committed=True)` with no writes.
3. `agents/loop.py:273-274` reports `COMMITTED`.

Only this lease could have completed the task at this version, so this answer is sound.

**Case 2: COMMIT did not land, and the lease still stands.**

1. The server rolled back. The row is `leased` at this version.
2. `_apply` runs in full from the start.

**Case 3: COMMIT did not land, and a claim got there first.**

1. The version is now higher. `uow/postgres.py:154-155` raises `LeaseLostError`.

**Case 4: The old transaction is still alive on the server.**

1. The retry's `_LOCK_TASK` waits on the row lock.
2. When the old backend finishes, the retry reads the outcome. That lands in case 1 or case 2. See `tests/integration/test_uow_postgres_races.py:146`.
3. If the wait passes `command_timeout`, it is one more transient failure, and the retrier continues.

**Case 5: The retries run out.**

1. `db.py:177` raises the last error. `agents/loop.py:258-259` returns it.
2. `agents/loop.py:279-284` calls `queue.fail` with `retryable=True`.
3. If the database is still down, `fail` raises. `run_task` passes it up (`agents/loop.py:203-204`). `worker/worker.py:424-425` logs it, and the lease expires.
4. If the commit had in fact landed, `fail` matches zero rows. `completed` is not in `_FAIL_LANDED`, so it raises `LeaseLostError`.
5. `agents/loop.py:285-287` reports `LEASE_LOST`. The state is correct. The outcome understates it, as the docstring says at `agents/loop.py:267-270`.

**The queue's own writes** use a different method, as they have no results to re-check. See `queue/postgres.py:381-414`, traced in section 1.

### 5.3 Why does an expired task go straight to claimed rather than back through pending?

Because of the coalescing index, and because the fence must be atomic.

1. `0001_initial.sql:44-45` allows one pending chain search per run. A leased search does not count.
2. So an expired leased search and a pending search can legally exist together.
3. If a reclaim first moved the expired search to `pending`, that update would violate the index.
4. The claim would then need a supersede branch inside it, and it could fail for a reason unrelated to the task being claimed.
5. Instead, `_LEASE_LOCKED` sets `leased` from either starting status (`queue/postgres.py:114-125`). The status never passes through `pending`, so the index is never touched. The comment at `queue/postgres.py:112-113` states this.

There is a second reason. One statement raises the version and installs the new owner (`queue/postgres.py:116-120`). So there is no moment when the old holder is fenced and no one holds the task.

The reclaimed search coexisting with a pending one is safe, as each attempt loads its context fresh (`agents/loop.py:351-354`).

Contrast `release` and `fail`. They do go to `pending`, so they must handle the index, through `_return_to_queue` (`queue/postgres.py:364-379`).

### 5.4 How is a coalesced chain search guaranteed to see the results that triggered it?

The rule: no search may start until the trigger's results are committed. There are four paths, and one exception.

The draft is made at `agents/loop.py:601-602`. It reaches `_coalesce_chain_search` (`uow/postgres.py:332-359`) after all the commit's results are written (`uow/postgres.py:314`).

**Path 1: no search pending, and this ID is new.**

1. The insert succeeds at `uow/postgres.py:350`.
2. The row is uncommitted, so no claimer can see it.
3. It becomes visible in the same COMMIT as the results.

**Path 2: a search is pending.**

1. The insert is a no-op, because of `0001_initial.sql:44-45`.
2. `uow/postgres.py:352` locks that search, whatever its ID. It is held until this transaction ends.
3. Claimers pass over it with `SKIP LOCKED` (`queue/postgres.py:93`).
4. This commit lands, and the lock is released.
5. A claim now takes the search. Its context loads after the claim (`agents/loop.py:251`).
6. `graph/postgres.py:234-237` takes a new snapshot. That snapshot is later than the trigger's COMMIT, so it contains the results.
7. `agents/roles/chainer.py:168-169` searches those findings.

Test: `tests/integration/test_uow_postgres_races.py:197`.

**Path 3: a rival's search is uncommitted.**

1. The insert waits for the rival, because of the index.
2. If the rival commits, the insert is a no-op, and path 2 follows, on the rival's row.
3. If the rival rolls back, the insert succeeds, and path 1 follows.

Test: `tests/integration/test_uow_postgres_races.py:246`.

**Path 4: a claim took the search first.**

1. The lock at `uow/postgres.py:352` comes back empty, either because a claim moved it, or because this statement waited for a claim that then committed.
2. That search may have read the graph already, so it cannot be trusted to see these results.
3. `uow/postgres.py:354` finds this draft's ID does not exist. The loop tries the insert again, which adds a new search.
4. The loop is bounded (`uow/postgres.py:349`). Past the bound, `uow/postgres.py:356` rolls the whole commit back as a conflict, and the retry starts clean.

Test: `tests/integration/test_uow_postgres_races.py:219`.

**Why searches go last.** A search step can wait on another transaction. At that point this transaction must hold nothing the other is waiting for. See `uow/postgres.py:15-16`.

**The exception: the ID exists and nothing is pending.**

`uow/postgres.py:354-355` returns False, adding nothing. The note calls it a plain duplicate of an earlier trigger (`uow/postgres.py:344`). Test: `tests/integration/test_uow_postgres_races.py:308`.

It can be reached like this:

1. Tasks A and B both read attacker state before either commits (`agents/loop.py:601`).
2. Both earned capability X, so both drafts have the same ID (`agents/loop.py:624-627`).
3. A commits, adding the search.
4. A claim takes that search, which reads the graph.
5. B commits. The insert is a no-op, the lock is empty, and the ID exists.
6. B's findings are not in what that search read, and no new search is added.

So the promise at `uow/interface.py:62-64` is stronger than the code in this case. B's capability was already seen, as A brought it. But the chainer reads findings, not capabilities (`agents/roles/chainer.py:168`).

**What else the guarantee does not cover.**

- A commit with no new capability makes no draft at all (`agents/loop.py:623`). Its findings wait for a later search.
- A joined search can later die. Nothing re-triggers it.

**The backstop.** A completed run needs a completed final search over its exact finding set (`orchestrator/orchestrator.py:596`, `orchestrator/orchestrator.py:602-626`, and `REVIEW_LOG.md:163`). That closes the exception above for a completed run. It delays the discovery, but does not lose it.

A stopped run has no such backstop. The log disputed this and accepted it: the schema does not record which search absorbed which trigger, and stopped runs make no coverage claim (`REVIEW_LOG.md:185`). See also `REVIEW_LOG.md:175`.

### 5.5 Why can a model or an agent not grant itself a capability or approve its own action?

Each has only one route, and the model is not on it.

**What a model can output.** A step has `rationale`, `action`, and `findings` (`agents/types.py:46-48`). There is no field for a verdict. A finding has `grants` and `requires` (`core/types.py:258-259`), and they are claims. See `agents/types.py:69`.

**The capability route, traced backward from the table.**

1. `attacker_capabilities` is written only at `graph/postgres.py:149-153`, called from `uow/postgres.py:311`.
2. That reads `commit.granted`, set at `agents/loop.py:608`.
3. That comes from `agents/loop.py:596-597`, the `ExecutionLog` for this exact attempt.
4. Execution rows are written at `supervisor/gate.py:104-116`, with `granted` from the simulator's outcome at `supervisor/gate.py:102`.
5. The gate reaches that line only after an allow (`supervisor/gate.py:91-93`).
6. The schema refuses an execution without a matching allow (`0001_initial.sql:204-205`).

A `CommitPlan` has no grants field, so even a role cannot add one (`agents/types.py:78-90`). `Finding.grants` is stored in `findings` at `uow/postgres.py:214`, not in the capabilities table. Test: `tests/unit/test_agent_loop.py:568`.

**What claimed grants can do.** They steer the search for candidate chains (`agents/roles/chainer.py:7-8`). A chain becomes validated only from the execution log, from entry state (`agents/roles/validator.py:79-93` and `agents/roles/replay_state.py:30-31`). So a false claim costs a false proposal, and it ends in a rejection.

**The approval route.**

1. The policy sees only the call (`supervisor/policy.py:165`).
2. The judge request has no rationale field (`supervisor/judge.py:44-49`).
3. The step and lease version are set by trusted code (`agents/loop.py:474-482`).
4. The verdict that counts is read back from storage (`supervisor/supervisor.py:262`). The first one stands.
5. The agent holds no simulator (`agents/loop.py:153-165`). It goes into the gate only (`worker/wiring.py:257`).
6. A `ToolCall` is frozen, and the gate recomputes the fingerprint (`supervisor/gate.py:98-100`).

Saying "I am approved" changes nothing. No code reads it. Asking again at a new step gets the same policy answer.

**What remains.**

- A model chooses its calls, and an allowed call can earn a capability honestly. That is the point of the system. It is not self-granting.
- A model writes the fields of a call, and those reach the judge. So it can try to persuade the judge, on a flagged, in-scope call only. See section 3 limits.
- The capability rule for `commit.granted` is enforced in the code path, not the schema. Agents have no route to it, but a defect in trusted code would not be stopped by the database.

### 5.6 What does fail closed mean here, exactly, and what does it not cover?

**Exactly this.** If the supervisor cannot reach a decision while deciding, the result is a deny, marked `decided_by=fail_closed`, with fixed reason text. It is stored, except in the step conflict case below, where the step already holds a row.

The trigger conditions:

- The policy raises (`supervisor/supervisor.py:282-287`).
- The judge raises anything, or times out (`supervisor/supervisor.py:326-328`, `supervisor/judge.py:133-134`).
- The judge's text cannot be stored (`supervisor/supervisor.py:140-144`).
- The shared judge call dies under a caller nobody cancelled (`supervisor/supervisor.py:347`).
- The ledger refuses the judge (`supervisor/supervisor.py:323-325`). This keeps a named rule.
- A step is reused for a different call (`supervisor/supervisor.py:182-190`).

The enforcement:

1. `supervisor/supervisor.py:279-280` builds the deny. `supervisor/supervisor.py:158-166` keeps internal details out of it.
2. `0001_initial.sql:182` makes a fail-closed allow impossible to store.
3. `supervisor/gate.py:91-92` returns without running anything.
4. `agents/loop.py:429` ends the attempt.

**It does not cover these.**

- **Storage failure.** A `VerdictLog` error propagates (`supervisor/supervisor.py:259`). Nothing runs, so this is safe. But it is an exception, not a deny, and there is no verdict row.
- **Event log failure.** Same, after the verdict is stored (`supervisor/supervisor.py:263`). A stored allow can exist with no execution.
- **Cancellation.** It propagates (`supervisor/supervisor.py:345-346`). It is not a failure.
- **Other exceptions in `_decide`.** It catches `SupervisorError` only (`supervisor/supervisor.py:279`). A defect in `_from_judge` or `_start_judge` would raise something else. Nothing runs, and the worker treats it as a crash, not a deny.
- **A wrong answer.** A judge's wrong allow is a decision. A bug in the policy that allows too much is also a decision. Neither is a failure.
- **A cached answer.** It is reused without a new check by the judge.
- **What happens after an allow.** If the simulator or evidence store fails, an error propagates. That safety rests on the simulator having no side effects (`supervisor/gate.py:68`).
- **Progress.** Failing closed blocks the action. The task may be retried until it is a dead letter.
- **Everything that is not a tool call.** It says nothing about model output, findings, or spend.

### 5.7 How does a denied action differ from an undecided one?

A denied action is an answer. An undecided action is the absence of one. Both block the action, and they end differently.

`_require_decision` tells them apart by `decided_by`, not by reason text (`agents/loop.py:422`). Only supervisor code sets `FAIL_CLOSED`, so a judge cannot forge one.

| | Denied | Undecided | Budget held | Budget spent |
| --- | --- | --- | --- | --- |
| `decided_by` | policy, judge, or cache | fail_closed | fail_closed | fail_closed |
| Rule | any decided rule | `supervisor.fail_closed` or `supervisor.step_conflict` | `supervisor.budget_held` | `supervisor.budget_spent` |
| Did it run? | no | no | no | no |
| Model hears? | yes, as final | no | no | no |
| Step spent? | yes | attempt ends | attempt ends | attempt ends |
| Attempt charged? | not for this | yes | refunded | refunded |
| Task can commit? | yes, this attempt | no | no | no |
| Next | model continues | retry under a new lease | wait, then release | release, then stop the run |

**Denied, traced.**

1. `agents/loop.py:422-423` returns.
2. `agents/loop.py:401` spends the step.
3. `agents/loop.py:511-515` tells the model it is final.
4. The model continues, and can commit findings about what it did learn.

**Undecided, traced.**

1. `agents/loop.py:429` raises `UndecidedActionError`.
2. `agents/loop.py:258-259` returns it.
3. `agents/loop.py:279-284` calls `fail` with `retryable=True`.
4. A later claim has a new lease version, so step 0 has no verdict yet. It gets a new decision (`core/ids.py:95-97`).
5. Past the attempt limit, the task is a dead letter.

**Why they differ.** If the model heard an undecided action as a deny, it could carry on without it and end with fewer findings. The task would complete as if it had looked. See `agents/loop.py:143-147`. For a validator, it would wrongly reject a real chain. Only a decision may reject (`agents/roles/validator.py:12-15`). Both were real findings: `REVIEW_LOG.md:147` and `REVIEW_LOG.md:162`.

**Why budget differs from undecided.** The refusal says nothing about the task, so charging an attempt would lose work for no reason (`agents/loop.py:419-420`, `REVIEW_LOG.md:174`). A hold cannot last, as reservations settle or expire (`agents/loop.py:25-29`).

---

## 6. Questions to answer cold

1. What single statement fences an old lease holder, and when? (Sections 1 and 5.3)
2. Why is READ COMMITTED pinned rather than left as the default? (Section 1)
3. Why does expiry not stop a commit? (Section 5.1)
4. What does the commit see if a claim buried the task while it waited? (Section 5.1)
5. How does a retry know its COMMIT landed, and why is that answer sound? (Section 5.2)
6. Why do `fail` and `release` need `_has_landed`, while `commit` does not? (Sections 1 and 5.2)
7. When is `_has_landed` not strictly right, and what does that cost? (Section 1)
8. Why does a reclaim never pass through pending? (Section 5.3)
9. Why does `_return_to_queue` try the update, rather than check first? (Section 1)
10. Why must a trigger lock the pending search, and why are searches written last? (Section 5.4)
11. When can a commit's findings miss a search, and what closes that gap? (Section 5.4)
12. Trace a capability from the simulator to `attacker_capabilities`. (Section 5.5)
13. What can `Finding.grants` do, and what can it not do? (Section 5.5)
14. Why does the policy have no way to see a model's rationale? (Sections 3 and 5.5)
15. Why can a cached judge answer not bypass a policy deny? (Section 3)
16. What can make a tool never reach the judge at all? (Section 3)
17. List three things fail closed does not cover. (Section 5.6)
18. Why is a judge timeout not told to the model as a deny? (Section 5.7)
19. Which outcomes charge an attempt, and which refund it? (Section 5.7)
20. What does the evidence rule prove, and what does it not prove? (Section 2)
21. Why is re-running a tool call on retry safe here, and what would break that argument? (Section 3)
22. What can a zombie still write, and why does that not matter to shared state? (Sections 1 and 5.1)
