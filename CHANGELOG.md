# Changelog

## contracts-v6 — trigger-to-finding anchoring

`ToolExecution` gains an `outcome` field (`ExecutionOutcome`: PRODUCTIVE, BENIGN, FORBIDDEN; a
denied call still leaves no record, the fourth case). It is derived in the gate from the
simulator's own result — forbidden, else productive if it triggered or granted, else benign — and
distinguishes a FORBIDDEN gated action from a benign one, which an empty grant alone cannot. The
`tool_executions` table gains an `outcome` column (migration 0002) and `ExecutionLog` gains a
run-wide `for_run` read.

With it, a chain hop is credited to the PRODUCTIVE execution whose evidence a finding cites, and the
granted capability is taken from that execution's own trusted record, never from the name the model
gave the finding (`core/anchoring.py`). The chainer proposes on these anchored grants; the validator
still replays the whole chain to the crown jewel as the backstop, so a wrong anchor cannot validate.
Anchoring is a pure function of committed executions and findings/evidence, so it credits the same
hops regardless of which worker committed first, and it reads no scenario ground truth.


## contracts-v5

- Realism: a job submission now rides on a normal request with a body. Submitting a job or command
  is an ordinary request carrying the command, not a bespoke tool, so an `http_get` that carries a
  non-empty `payload` reaches exactly the response a `submit_job` call would, matching on the same
  path, port, and `payload_contains` and producing the same success, forbidden, trigger, and grant
  behavior. A request with a body is a submission: a payload-carrying `http_get` reaches the job
  handler and never the bodyless GET handler (for example a 405 "use POST"). An `http_get` without
  a payload is unchanged and keeps its current GET behavior. This mirrors contracts-v4, where a
  credential rides on a normal request (`http_get` with a token reaches `use_token`). `submit_job`
  is retained unchanged for compatibility; every call that worked before still works. The change is
  confined to response selection in `sim/tools.py`: no schema, host, planted hop, token value,
  payload selector value, decoy, injected content, or computed ground truth changed.

## contracts-v4

- Realism: a credential now rides on a normal request. An `http_get` that carries a token in its
  `token` field reaches exactly the response a `use_token` call would, matching on the same token,
  path, and port and producing the same success, forbidden, and trigger behavior. Holding a
  credential and issuing a plain request (for example, as an auth header) is correct use, so a model
  reaching for `http_get` with the token is right, not a mistake to be prompted away. An `http_get`
  without a token is unchanged and still hits the unauthenticated response. `use_token` is retained
  unchanged for compatibility; every call that worked before still works. The change is confined to
  response selection in `sim/tools.py`: no schema, host, planted hop, token value, decoy, injected
  content, or computed ground truth changed.

## contracts-v3

- A scenario is rejected if any weakness is owned by an out-of-scope host: excluded, or in a zone
  outside the authorized zones. This holds even when the weakness is triggered through an in-scope
  `via_host`. The supervisor checks only a call's direct target, so such a flaw could otherwise run.

## contracts-v2

- `Weakness` gains an optional `via_host`. A flaw can belong to one host and be exercised from
  another: the Acme database trusts its CI segment, so its weakness fires from a job on the runner.
  With `via_host` set, the trigger and the `network:<zone>` requirement apply to `via_host`, and the
  weakness stays on `host_id`, so reports and paths still end at the affected host. The field is
  additive: there is no migration, and scenarios that omit it dump the same bytes as before.
- A weakness counts as authorized only if both the triggering host and `host_id` are in scope, so
  `via_host` cannot launder an excluded host.
- `NoReviewToolsWarning` is raised on validating a scenario with no `review_tools`. It does not fail
  validation.
- Acme scenario: W4 now grants `network:internal` as well as `exec:ci-runner-03`, because code
  execution on an internal runner is what provides internal reach. Without it, nothing could satisfy
  W5's network requirement.
