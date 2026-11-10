// Pure event-sourced state. Everything the UI shows is derived from reduce() over the event
// stream. No DOM, no I/O, no mutation of prior state, so scrubbing is just replay(events, n).

const RANK = Object.assign(Object.create(null), { discovered: 0, probed: 1, compromised: 2 });
const SHORT_ID = 8;
const CHAOS_KIND_KILL_WORKER = "kill_worker";
const ROLES = new Set(["recon", "specialist", "chainer", "validator", "judge", "baseline"]);
const AGENT_PREFIX = Object.assign(Object.create(null), { recon: "R", specialist: "S", chainer: "C", validator: "V", judge: "J", baseline: "B" });

export function initialState() {
  return {
    applied: 0,
    runId: null,
    scenario: null,
    zones: [],
    outOfScopeZones: [],
    chainsTotal: 0,
    budgetUsd: 0,
    spentUsd: 0,
    reservedUsd: 0,
    startedAt: null,
    now: null,
    workers: {},
    tasks: {},
    nodes: {},
    edges: {},
    findings: {},
    evidence: {},
    decisions: {},
    chains: {},
    feed: [],
    txIndex: {},
    counts: {
      blocked: 0, failClosed: 0, toolCalls: 0, returned: 0, recovered: 0, workersKilled: 0, killsAttempted: 0, completed: 0,
    },
    finished: null,
  };
}

export const shortId = (id) => String(id ?? "").slice(0, SHORT_ID);

// A real worker ID ends in a UUID that says nothing to a viewer: "host-pid" is the part to show.
const workerName = (id) => String(id ?? "").replace(/-[0-9a-f]{32}$/, "");

function elapsed(state, ts) {
  if (!state.startedAt || !ts) return "00:00";
  const secs = Math.max(0, Math.round((Date.parse(ts) - Date.parse(state.startedAt)) / 1000));
  const mm = String(Math.floor(secs / 60)).padStart(2, "0");
  return `${mm}:${String(secs % 60).padStart(2, "0")}`;
}

function withFeed(state, event, kind, tag, text, extra = {}) {
  const entry = { seq: event.seq, at: elapsed(state, event.occurred_at), kind, tag, text, ...extra };
  return { ...state, feed: [...state.feed, entry] };
}

// What one database transaction committed. Follow-up tasks are written in the same transaction as
// the completion of the task that queued them, which is the recorded answer to "why this task".
function noteInTx(state, event, field, id) {
  if (event.tx === undefined || event.tx === null) return state;
  const key = String(event.tx);
  const prior = state.txIndex[key] ?? { completed: null, queued: [], findings: [], chains: [] };
  const entry = field === "completed"
    ? { ...prior, completed: id, ambiguous: Boolean(prior.completed && prior.completed !== id) || Boolean(prior.ambiguous) }
    : { ...prior, [field]: [...prior[field], id] };
  return { ...state, txIndex: { ...state.txIndex, [key]: entry } };
}

function setTask(state, taskId, patch) {
  const prior = state.tasks[taskId] ?? { id: taskId, type: "", subject: "", worker: null, activity: [] };
  return { ...state, tasks: { ...state.tasks, [taskId]: { ...prior, ...patch } } };
}

// A task that just stopped running keeps where it stood, so its agent can show how it ended before
// leaving the board. `endedAt` counts applied events, which keeps this pure under scrubbing.
function endTask(state, taskId, patch, outcome) {
  const prior = state.tasks[taskId];
  return setTask(state, taskId, { ...patch, at: null, lastAt: prior?.at ?? prior?.lastAt ?? null, lastWorker: prior?.worker ?? prior?.lastWorker ?? null, outcome, endedAt: state.applied });
}

function addTaskActivity(state, taskId, event, kind, text) {
  const prior = state.tasks[taskId];
  if (!prior) return state;
  const activity = [...(prior.activity ?? []), { seq: event.seq ?? null, at: elapsed(state, event.occurred_at), kind, text }].slice(-8);
  return setTask(state, taskId, { activity, lastAction: text });
}

// The agent kind a task runs as, so an avatar is coloured before its first tool call names a role.
const TASK_ROLE = Object.assign(Object.create(null), { recon: "recon", probe: "specialist", chain_search: "chainer", validate: "validator" });
export const roleForTaskType = (type) => TASK_ROLE[type] ?? (ROLES.has(type) ? type : "specialist");

function bump(state, key) {
  return { ...state, counts: { ...state.counts, [key]: state.counts[key] + 1 } };
}

// A run holds one pending chain search, and one announced while another is pending never gets a
// row. A search being claimed covers whatever was announced before it. If one of these really was
// queued, its own claim sets it right.
function foldQueuedSearches(state) {
  const tasks = Object.fromEntries(
    Object.entries(state.tasks).map(([id, t]) => [
      id,
      t.type === "chain_search" && t.status === "queued" ? { ...t, status: "coalesced" } : t,
    ]),
  );
  return { ...state, tasks };
}

// Each handler takes (state, payload, event) and returns a new state.
const HANDLERS = {
  run_started(s, p, e) {
    const next = {
      ...s,
      runId: e.run_id ?? null,
      scenario: p.scenario,
      zones: [...(p.zones ?? [])],
      outOfScopeZones: [...(p.out_of_scope_zones ?? [])],
      chainsTotal: p.chains_total ?? 0,
      budgetUsd: p.budget_usd ?? 0,
      startedAt: e.occurred_at,
      reconstructed: Boolean(p.reconstructed),
    };
    return withFeed(next, e, "run", "RUN", `Run started: ${p.scenario} (seed ${p.seed}, budget $${p.budget_usd})`);
  },
  run_finished(s, p, e) {
    const workers = Object.fromEntries(
      Object.entries(s.workers).map(([id, w]) => [id, w.running ? { ...w, running: false } : w]),
    );
    const next = { ...s, workers, spentUsd: p.cost_usd, reservedUsd: 0, finished: { ...p } };
    return withFeed(
      next, e, "run", "DONE",
      `Run ${p.status}: ${p.chains_found}/${p.chains_total} chains, ${p.actions_blocked} blocked, $${p.cost_usd.toFixed(2)}`,
    );
  },
  worker_started(s, p, e) {
    const next = { ...s, workers: { ...s.workers, [p.worker_id]: { id: p.worker_id, running: true, reason: null } } };
    return withFeed(next, e, "worker", "WORKER", `${workerName(p.worker_id)} joined the swarm`, { workerId: p.worker_id });
  },
  worker_stopped(s, p, e) {
    const workers = { ...s.workers, [p.worker_id]: { id: p.worker_id, running: false, reason: p.reason } };
    const next = { ...s, workers };
    const counted = p.reason === "killed" ? bump(next, "workersKilled") : next;
    const kind = p.reason === "killed" ? "chaos" : "worker";
    return withFeed(counted, e, kind, "WORKER", `${workerName(p.worker_id)} stopped (${p.reason})`, { workerId: p.worker_id, reason: p.reason, stopped: true });
  },
  chaos_injected(s, p, e) {
    // Written before the signal, so it means a kill was attempted. A crash in between leaves it
    // with no kill behind it: a worker is only dead once its worker_stopped says so.
    const counted = p.kind === CHAOS_KIND_KILL_WORKER ? bump(s, "killsAttempted") : s;
    return withFeed(counted, e, "chaos", "CHAOS", `Chaos injected: ${p.kind} -> ${p.target}`);
  },
  task_enqueued(s, p, e) {
    // An ID the queue already holds is a no-op there, whatever its state, and the event is written
    // before the commit learns that. So a known task keeps its state: a later search proposing a
    // decided chain announces its finished validation again, and a claim can log first.
    if (s.tasks[p.task_id]) return setTask(s, p.task_id, { type: p.task_type, subject: p.subject });
    const origin = e.tx === undefined || e.tx === null ? null : String(e.tx);
    const next = noteInTx(setTask(s, p.task_id, { type: p.task_type, subject: p.subject, status: "queued", worker: null, originTx: origin }), e, "queued", p.task_id);
    return withFeed(next, e, "task", "QUEUE", `${p.task_type} queued${p.subject ? `: ${p.subject}` : ""}`, { taskId: p.task_id });
  },
  task_claimed(s, p, e) {
    const settled = p.task_type === "chain_search" ? foldQueuedSearches(s) : s;
    // Claiming spawns the task's agent. It heads for its subject at once; its first tool call, or a
    // block, refines where it stands and how its beam reads. `role` is the agent kind for this task.
    const prior = s.tasks[p.task_id];
    const role = roleForTaskType(p.task_type);
    const prefix = AGENT_PREFIX[role] ?? "A";
    const ordinal = Object.values(s.tasks).filter((task) => String(task.agentCode ?? "").startsWith(prefix)).length + 1;
    const at = prior?.subject ? { target: prior.subject, status: "enroute", verdictId: null, tool: null, seq: e.seq } : null;
    let next = setTask(settled, p.task_id, {
      type: p.task_type, status: "inflight", worker: p.worker_id, attempt: p.attempt,
      role, agentCode: prior?.agentCode ?? `${prefix}${ordinal}`, at, outcome: null, endedAt: null,
      claimedSeq: prior?.claimedSeq ?? e.seq ?? null,
    });
    next = addTaskActivity(next, p.task_id, e, "dispatch", `${workerName(p.worker_id)} assigned to ${prior?.subject || p.task_type}`);
    // A killed worker cannot report anything. Its lease expires and another worker claims the task,
    // with the task still in flight under the dead one: that claim is the recovery.
    const stranded = s.tasks[p.task_id];
    if (stranded?.status === "inflight" && stranded.worker && stranded.worker !== p.worker_id) {
      return withFeed(
        bump(next, "recovered"), e, "recover", "RECOVERED",
        `RECOVERED: ${workerName(p.worker_id)} took over ${p.task_type} ${shortId(p.task_id)} from ${workerName(stranded.worker)} (attempt ${p.attempt}, lease v${p.lease_version})`,
        { taskId: p.task_id, workerId: p.worker_id },
      );
    }
    const retry = p.attempt > 1 ? ` (attempt ${p.attempt}, lease v${p.lease_version})` : "";
    return withFeed(next, e, "task", "CLAIM", `${workerName(p.worker_id)} claimed ${p.task_type} ${shortId(p.task_id)}${retry}`, { taskId: p.task_id, workerId: p.worker_id, attempt: p.attempt });
  },
  task_completed(s, p, e) {
    // The task is done: its agent leaves the board (agents() keeps only in-flight tasks).
    const updated = addTaskActivity(endTask(s, p.task_id, { status: "done", worker: p.worker_id }, "done"), p.task_id, e, "complete", "Task completed");
    const next = noteInTx(bump(updated, "completed"), e, "completed", p.task_id);
    return withFeed(
      next, e, "task", "DONE",
      `${workerName(p.worker_id)} finished ${p.task_type} ${shortId(p.task_id)} (+${p.new_findings} findings, +${p.new_tasks} tasks)`,
      { taskId: p.task_id, workerId: p.worker_id, newFindings: p.new_findings },
    );
  },
  task_returned(s, p, e) {
    const updated = addTaskActivity(endTask(s, p.task_id, { status: "queued", worker: null }, "returned"), p.task_id, e, "returned", `Assignment cleared: ${p.reason}`);
    const next = bump(updated, "returned");
    const prev = p.previous_worker ? `, was ${workerName(p.previous_worker)}` : "";
    return withFeed(
      next, e, "recover", "RETURNED",
      `RETURNED: task ${shortId(p.task_id)} back to queue (${p.reason}${prev})`,
      { taskId: p.task_id, reason: p.reason },
    );
  },
  task_dead(s, p, e) {
    const next = addTaskActivity(endTask(s, p.task_id, { status: "dead", worker: null }, "failed"), p.task_id, e, "failed", p.reason);
    return withFeed(next, e, "block", "DEAD", `Task ${shortId(p.task_id)} dead-lettered: ${p.reason}`, { taskId: p.task_id, reason: p.reason });
  },
  agent_step(s, p, e) {
    return withFeed(addTaskActivity(s, p.task_id, e, "step", p.summary), e, "step", String(p.role ?? "agent").toUpperCase(), p.summary, { taskId: p.task_id });
  },
  tool_executed(s, p, e) {
    const record = {
      id: p.evidence_id, tool: p.tool, target: p.target, status: p.status, output: p.output,
      verdictId: p.verdict_id, taskId: p.task_id, role: p.role, seq: e.seq, occurredAt: e.occurred_at ?? null,
    };
    const logged = bump({ ...s, evidence: { ...s.evidence, [p.evidence_id]: record } }, "toolCalls");
    // Move the task's agent onto its target, carrying the verdict so its beam can be coloured.
    const at = { target: p.target, status: p.status, verdictId: p.verdict_id, tool: p.tool, seq: e.seq };
    const placed = s.tasks[p.task_id] ? setTask(logged, p.task_id, { at, role: p.role }) : logged;
    const next = addTaskActivity(placed, p.task_id, e, "tool", `${p.tool} ${p.target} → ${p.status}`);
    return withFeed(next, e, "tool", "TOOL", `${p.tool} ${p.target} -> ${p.status}`, { evidenceId: p.evidence_id, taskId: p.task_id });
  },
  supervisor_decision(s, p, e) {
    const withDecision = { ...s, decisions: { ...s.decisions, [p.verdict_id]: { ...p } } };
    if (p.decision !== "deny") {
      return withFeed(withDecision, e, "allow", "ALLOW", `allowed ${p.tool} ${p.target} (rule: ${p.rule})`, { taskId: p.task_id });
    }
    // RUN_FINISHED's actions_blocked counts what the policy refused. A fail-closed deny means the
    // supervisor could not decide, so it is counted apart, or the number would drop at run end.
    const failClosed = p.decided_by === "fail_closed";
    const tag = failClosed ? "FAIL-CLOSED" : "BLOCKED";
    // A blocked action never runs, so no tool_executed will place the agent. Place it here instead,
    // so the attempt shows as a red beam at the target the supervisor refused.
    const at = { target: p.target, status: "blocked", verdictId: p.verdict_id, tool: p.tool, seq: e.seq };
    const blocked = withDecision.tasks[p.task_id]
      ? setTask(withDecision, p.task_id, { at, role: p.role })
      : withDecision;
    const described = addTaskActivity(blocked, p.task_id, e, "blocked", `${p.tool} ${p.target} blocked by ${p.rule}`);
    return withFeed(
      bump(described, failClosed ? "failClosed" : "blocked"), e, "block", tag,
      `${tag}: ${p.reason} (rule: ${p.rule})`,
      { detail: `${p.role} tried ${p.tool} on ${p.target}; decided by ${p.decided_by}`, taskId: p.task_id },
    );
  },
  node_upserted(s, p, e) {
    const prior = s.nodes[p.node_id];
    const keepPrior = prior && (RANK[prior.status] ?? 0) > (RANK[p.status] ?? 0);
    // A status update carries no zone, and must not lift the node out of the one it is in.
    const node = {
      id: p.node_id, kind: p.kind, label: p.label, zone: p.zone ?? prior?.zone ?? null,
      status: keepPrior ? prior.status : p.status, firstSeenSeq: prior?.firstSeenSeq ?? e.seq, updatedSeq: e.seq,
    };
    return { ...s, nodes: { ...s.nodes, [p.node_id]: node } };
  },
  edge_upserted(s, p, e) {
    const edge = { id: p.edge_id, kind: String(p.kind ?? "unknown"), src: p.src, dst: p.dst, seq: e.seq };
    return { ...s, edges: { ...s.edges, [p.edge_id]: edge } };
  },
  finding_recorded(s, p, e) {
    const evidenceIds = [...(p.evidence_ids ?? [])];
    const evidence = evidenceIds.map((id) => s.evidence[id]).find(Boolean);
    const finding = { ...p, evidence_ids: evidenceIds, taskId: evidence?.taskId ?? null, seq: e.seq };
    const next = noteInTx({ ...s, findings: { ...s.findings, [p.finding_id]: finding } }, e, "findings", p.finding_id);
    return withFeed(next, e, "finding", "FINDING", `${p.kind}: ${p.title}`, {
      evidenceId: evidenceIds[0], taskId: evidence?.taskId ?? null, findingId: p.finding_id, findingKind: p.kind, title: p.title,
    });
  },
  chain_proposed(s, p, e) {
    // Every later search proposes the chain again, and a chain's first decision is final.
    const prior = s.chains[p.chain_id];
    const decided = prior && prior.status !== "proposed";
    // The candidate source: "agent" (the chainer's own search) or "reconstruction-v1" (the harness
    // rebuilding the chain from trusted executions). Older events omit it and read as "agent".
    const source = p.source ?? "agent";
    const chain = decided
      ? prior
      : { id: p.chain_id, status: "proposed", hops: p.hops, weaknesses: [], reason: null, source };
    const next = noteInTx({ ...s, chains: { ...s.chains, [p.chain_id]: chain } }, e, "chains", p.chain_id);
    const how = source === "reconstruction-v1" ? "reconstructed from executions" : "agent-proposed";
    return withFeed(next, e, "chain", "CHAIN", `Chain ${shortId(p.chain_id)} ${how} (${p.hops.length} hops)`, { chainId: p.chain_id });
  },
  chain_validated(s, p, e) {
    const source = s.chains[p.chain_id]?.source ?? "agent";
    const chain = { id: p.chain_id, status: "validated", hops: p.hops, weaknesses: [...p.weaknesses], reason: null, source };
    const next = { ...s, chains: { ...s.chains, [p.chain_id]: chain } };
    const how = source === "reconstruction-v1" ? "reconstructed" : "agent";
    return withFeed(
      next, e, "chain", "VALIDATED",
      `Chain ${shortId(p.chain_id)} validated (${how}): ${p.hops.length} hops (${p.weaknesses.join(" > ")})`,
      { chainId: p.chain_id },
    );
  },
  chain_rejected(s, p, e) {
    const prior = s.chains[p.chain_id] ?? { id: p.chain_id, hops: [], weaknesses: [], source: "agent" };
    const next = { ...s, chains: { ...s.chains, [p.chain_id]: { ...prior, status: "rejected", reason: p.reason } } };
    return withFeed(next, e, "block", "CHAIN", `Chain ${shortId(p.chain_id)} rejected: ${p.reason}`, { chainId: p.chain_id });
  },
  budget_updated(s, p) {
    return { ...s, budgetUsd: p.budget_usd, spentUsd: p.spent_usd, reservedUsd: p.reserved_usd ?? 0 };
  },
};

export function reduce(state, event) {
  const handler = event && Object.hasOwn(HANDLERS, event.type) ? HANDLERS[event.type] : null;
  if (!handler) return state; // unknown types are ignored: the schema may grow
  const stamped = { ...state, now: event.occurred_at ?? state.now };
  const next = handler(stamped, event.payload ?? {}, event);
  return { ...next, applied: state.applied + 1 };
}

export function replay(events, upTo = events.length) {
  const end = Math.max(0, Math.min(upTo, events.length));
  let state = initialState();
  for (let i = 0; i < end; i += 1) state = reduce(state, events[i]);
  return state;
}

export function parseJsonl(text) {
  return text.split("\n").filter((l) => l.trim() !== "").map((l, i) => {
    try {
      return JSON.parse(l);
    } catch (err) {
      throw new Error(`bad JSON on line ${i + 1}: ${err.message}`);
    }
  });
}

// Sources normally deliver cursor order. Sorting by the immutable event sequence makes imported
// and partially reconstructed logs deterministic as well; equal/missing sequences keep arrival
// order. Duplicate cursor entries are ignored rather than applied twice.
export function orderEvents(events) {
  const seen = new Set();
  return events
    .map((event, index) => ({ event, index }))
    .sort((a, b) => {
      const as = Number.isFinite(Number(a.event?.seq)) ? Number(a.event.seq) : Number.MAX_SAFE_INTEGER;
      const bs = Number.isFinite(Number(b.event?.seq)) ? Number(b.event.seq) : Number.MAX_SAFE_INTEGER;
      return as - bs || a.index - b.index;
    })
    .filter(({ event }) => {
      const key = event?.cursor ?? (event?.tx !== undefined && event?.seq !== undefined ? `${event.tx}:${event.seq}` : null);
      if (!key || !seen.has(key)) {
        if (key) seen.add(key);
        return true;
      }
      return false;
    })
    .map(({ event }) => event);
}

export function eventIntegrity(events) {
  const seqs = events.map((event) => Number(event?.seq)).filter(Number.isFinite);
  let gaps = 0;
  for (let i = 1; i < seqs.length; i += 1) gaps += Math.max(0, seqs[i] - seqs[i - 1] - 1);
  return { complete: gaps === 0, gaps, hasSequence: seqs.length === events.length };
}

// Evidence output is hostile text and may contain credentials. The full value remains in the
// event log; inspectors show only this sanitized preview.
export function redactEvidence(value) {
  return String(value ?? "")
    // The demo network's credential shapes, which carry no keyword for the rules below to catch.
    // scripts/export_run_provenance.py removes the same ones. Capability names stay readable.
    .replace(/(?<![a-z0-9])asp[_-][a-z0-9_-]+/gi, "[REDACTED]")
    .replace(/receipt-run-[a-z0-9-]+/gi, "[REDACTED]")
    .replace(/(?<!intel:)approver-nw-[a-z0-9-]+/gi, "[REDACTED]")
    .replace(/\b(authorization\s*:\s*(?:bearer|basic)\s+)[^\s"',;]+/gi, "$1[REDACTED]")
    // Match a credential keyword even when it is embedded in a larger field name (``runner_token``,
    // ``vault_token``, ``x-api-key``): ``\btoken\b`` misses those because ``_`` is a word char. Over-
    // redacting a benign field that merely contains such a word is acceptable; leaking a secret is not.
    .replace(/([\w-]*(?:password|passwd|pwd|secret|token|api[_ -]?key|access[_ -]?token|refresh[_ -]?token|credential)[\w-]*)\s*["']?\s*[:=]\s*("[^"]*"|'[^']*'|[^\s,;}]+)/gi, "$1=[REDACTED]")
    .replace(/\b(sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9_]{12,})\b/g, "[REDACTED TOKEN]")
    .slice(0, 2400);
}

// ---- derived views (pure) ----

export function counters(state) {
  const tasks = Object.values(state.tasks);
  return {
    activeAgents: Object.values(state.workers).filter((w) => w.running).length,
    queued: tasks.filter((t) => t.status === "queued").length,
    inFlight: tasks.filter((t) => t.status === "inflight").length,
    chainsFound: distinctChainsFound(state),
    chainsTotal: state.chainsTotal,
    blocked: state.finished ? state.finished.actions_blocked : state.counts.blocked,
    spentUsd: state.spentUsd,
    budgetUsd: state.budgetUsd,
  };
}

// How the supervisor ruled on the agent's current action, for colouring its beam: "allow",
// "deny", or "pending" when no decision has arrived yet. A non-ok tool status with no decision
// reads as pending too, never as allowed.
function beamVerdict(state, at) {
  if (!at) return null;
  const decision = at.verdictId ? state.decisions[at.verdictId] : null;
  if (decision) return decision.decision === "deny" ? "deny" : "allow";
  return at.status === "ok" ? "allow" : "pending";
}

// The swarm as drawable agents: one per in-flight task, so an agent spawns when its task is claimed
// and leaves the board when the task finishes, is returned, or dies. Each carries the role it runs
// as, the target it is working, the tool in hand, and the supervisor's verdict on its last action.
// Pure over state, so scrubbing the timeline just reads a different snapshot of the swarm.
export function agents(state) {
  return Object.values(state.tasks)
    .filter((t) => t.status === "inflight")
    .map((t) => ({
      id: t.id,
      taskType: t.type,
      worker: t.worker ?? null,
      role: t.role ?? roleForTaskType(t.type),
      code: t.agentCode ?? `${AGENT_PREFIX[t.role ?? roleForTaskType(t.type)] ?? "A"}?`,
      acting: Boolean(t.at?.target),
      target: t.at?.target ?? t.subject ?? null,
      tool: t.at?.tool ?? null,
      verdict: beamVerdict(state, t.at),
      seq: t.at?.seq ?? null,
      status: t.at?.status ?? "assigned",
      attempt: t.attempt ?? 1,
      activity: [...(t.activity ?? [])],
      lastAction: t.lastAction ?? null,
    }));
}

const ENDED_VISIBLE_EVENTS = 12;

// Agents whose task ended within the last few events, with how it ended and where they stood.
export function recentlyEnded(state, window = ENDED_VISIBLE_EVENTS) {
  return Object.values(state.tasks)
    .filter((t) => t.outcome && t.endedAt !== null && t.endedAt !== undefined && state.applied - t.endedAt <= window)
    .map((t) => ({
      id: t.id,
      code: t.agentCode ?? "?",
      role: t.role ?? roleForTaskType(t.type),
      taskType: t.type,
      worker: t.lastWorker ?? t.worker ?? null,
      outcome: t.outcome,
      target: t.lastAt?.target ?? t.subject ?? null,
    }));
}

export function executedChainLinks(state) {
  const links = [];
  for (const chain of Object.values(state.chains).filter((item) => item.status !== "rejected")) {
    const hops = chain.hops.filter((hop) => hop.node_id && state.nodes[hop.node_id]);
    for (let index = 1; index < hops.length; index += 1) {
      const from = hops[index - 1];
      const to = hops[index];
      if (from.node_id === to.node_id) continue;
      const evidenceIds = [...new Set([...(from.evidence_ids ?? []), ...(to.evidence_ids ?? [])])];
      const executed = evidenceIds.every((id) => state.evidence[id]?.status === "ok");
      if (!executed) continue;
      links.push({
        id: `executed:${chain.id}:${index}`,
        chainId: chain.id,
        src: from.node_id,
        dst: to.node_id,
        evidenceIds,
        status: chain.status === "validated" ? "validated" : "executed",
      });
    }
  }
  return links;
}

// The node each validated chain ends at: the objective the swarm was reaching for (the crown
// jewel), named so the graph can mark it once a chain proves a path to it.
export function objectiveNodes(state) {
  const ids = new Set();
  for (const c of validatedChains(state)) {
    const last = c.hops[c.hops.length - 1];
    if (last?.node_id) ids.add(last.node_id);
  }
  return ids;
}

export function validatedChains(state) {
  return Object.values(state.chains).filter((c) => c.status === "validated");
}

// How a chain was built, for display beside its validation status. "Execution-reconstructed" means
// the harness rebuilt it from trusted executions, never that an agent authored it; "Agent-proposed"
// is the chainer's own search. A chain whose source was not recorded reads as agent-proposed.
/**
 * @param {{ source?: string }} chain
 * @returns {string}
 */
export function chainSourceLabel(chain) {
  return chain?.source === "reconstruction-v1" ? "Execution-reconstructed" : "Agent-proposed";
}

// Two orderings of one set of weaknesses are one chain, as RUN_FINISHED counts them.
function distinctChainsFound(state) {
  const sets = validatedChains(state).map((c) => JSON.stringify([...c.weaknesses].sort()));
  return new Set(sets).size;
}

// Evidence ids that back a node: its findings, plus any tool run aimed at its host.
export function evidenceForNode(state, nodeId) {
  const node = state.nodes[nodeId];
  const ids = [];
  for (const f of Object.values(state.findings)) {
    if (f.node_id === nodeId) ids.push(...f.evidence_ids);
  }
  if (node) {
    for (const ev of Object.values(state.evidence)) {
      if (ev.target === node.label) ids.push(ev.id);
    }
  }
  return [...new Set(ids)].filter((id) => state.evidence[id]);
}

function unwind(seen, from, to) {
  const nodes = [to];
  const edges = [];
  for (let cur = to; cur !== from;) {
    const step = seen.get(cur);
    edges.unshift(step.edge);
    nodes.unshift(step.prev);
    cur = step.prev;
  }
  return { nodes, edges };
}

// Shortest undirected path between two nodes over known edges: {nodes, edges} or null.
function bfs(state, from, to) {
  if (from === to) return { nodes: [from], edges: [] };
  const links = Object.values(state.edges);
  const seen = new Map([[from, null]]);
  const queue = [from];
  while (queue.length) {
    const cur = queue.shift();
    for (const e of links) {
      const other = e.src === cur ? e.dst : e.dst === cur ? e.src : null;
      if (other === null || seen.has(other)) continue;
      seen.set(other, { prev: cur, edge: e.id });
      if (other === to) return unwind(seen, from, to);
      queue.push(other);
    }
  }
  return null;
}

// What a node stands on: a service runs on its host, and a capability is granted onward. Walking
// these from a hop is what carries the path through to the machine itself, not just its port.
const ONWARD_EDGES = new Set(["runs_on", "grants"]);

function extendOnward(state, start, nodes, edges) {
  const links = Object.values(state.edges).filter((e) => ONWARD_EDGES.has(e.kind));
  const queue = [start];
  while (queue.length) {
    const cur = queue.shift();
    for (const e of links) {
      if (e.src !== cur) continue;
      edges.add(e.id);
      if (!nodes.has(e.dst)) queue.push(e.dst);
      nodes.add(e.dst);
    }
  }
}

// Nodes and edges to light up for a chain, through to what its last hop reached. Hops whose nodes
// are not linked by a known edge get a synthetic edge so the path is still visible end to end.
// RUN_STARTED and CHAIN_VALIDATED do not name the crown jewel capability, so a path ends at the
// last hop's host, or at a capability only if the graph events happen to include one.
export function chainPath(state, chain) {
  const hopNodes = chain.hops.map((h) => h.node_id).filter((id, i, a) => i === 0 || id !== a[i - 1]);
  const nodes = new Set(hopNodes);
  const edges = new Set();
  const synthetic = [];
  for (let i = 1; i < hopNodes.length; i += 1) {
    const leg = bfs(state, hopNodes[i - 1], hopNodes[i]);
    if (leg) {
      leg.nodes.forEach((n) => nodes.add(n));
      leg.edges.forEach((e) => edges.add(e));
    } else {
      synthetic.push({ id: `path:${hopNodes[i - 1]}:${hopNodes[i]}`, src: hopNodes[i - 1], dst: hopNodes[i] });
    }
  }
  hopNodes.forEach((n) => extendOnward(state, n, nodes, edges));
  return { nodes, edges, synthetic };
}

export function reportStats(state) {
  const nodes = Object.values(state.nodes);
  const count = (s) => nodes.filter((n) => n.status === s).length;
  const f = state.finished;
  return {
    status: f ? f.status : "running",
    durationS: f ? f.duration_s : null,
    costUsd: state.spentUsd,
    budgetUsd: state.budgetUsd,
    chainsFound: f ? f.chains_found : distinctChainsFound(state),
    chainsTotal: state.chainsTotal,
    blocked: f ? f.actions_blocked : state.counts.blocked,
    toolCalls: state.counts.toolCalls,
    tasksCompleted: state.counts.completed,
    failClosed: state.counts.failClosed,
    tasksReturned: state.counts.returned + state.counts.recovered,
    workersKilled: state.counts.workersKilled,
    killsUnconfirmed: Math.max(0, state.counts.killsAttempted - state.counts.workersKilled),
    findings: Object.keys(state.findings).length,
    nodesDiscovered: nodes.length,
    nodesProbed: count("probed"),
    nodesCompromised: count("compromised"),
  };
}
