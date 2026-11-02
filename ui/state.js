// Pure event-sourced state. Everything the UI shows is derived from reduce() over the event
// stream. No DOM, no I/O, no mutation of prior state, so scrubbing is just replay(events, n).

const RANK = { discovered: 0, probed: 1, compromised: 2 };
const SHORT_ID = 8;
const CHAOS_KIND_KILL_WORKER = "kill_worker";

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

function setTask(state, taskId, patch) {
  const prior = state.tasks[taskId] ?? { id: taskId, type: "", subject: "", worker: null };
  return { ...state, tasks: { ...state.tasks, [taskId]: { ...prior, ...patch } } };
}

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
    return withFeed(next, e, "worker", "WORKER", `${workerName(p.worker_id)} joined the swarm`);
  },
  worker_stopped(s, p, e) {
    const workers = { ...s.workers, [p.worker_id]: { id: p.worker_id, running: false, reason: p.reason } };
    const next = { ...s, workers };
    const counted = p.reason === "killed" ? bump(next, "workersKilled") : next;
    const kind = p.reason === "killed" ? "chaos" : "worker";
    return withFeed(counted, e, kind, "WORKER", `${workerName(p.worker_id)} stopped (${p.reason})`);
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
    const next = setTask(s, p.task_id, { type: p.task_type, subject: p.subject, status: "queued", worker: null });
    return withFeed(next, e, "task", "QUEUE", `${p.task_type} queued${p.subject ? `: ${p.subject}` : ""}`);
  },
  task_claimed(s, p, e) {
    const settled = p.task_type === "chain_search" ? foldQueuedSearches(s) : s;
    const next = setTask(settled, p.task_id, { type: p.task_type, status: "inflight", worker: p.worker_id, attempt: p.attempt });
    // A killed worker cannot report anything. Its lease expires and another worker claims the task,
    // with the task still in flight under the dead one: that claim is the recovery.
    const stranded = s.tasks[p.task_id];
    if (stranded?.status === "inflight" && stranded.worker && stranded.worker !== p.worker_id) {
      return withFeed(
        bump(next, "recovered"), e, "recover", "RECOVERED",
        `RECOVERED: ${workerName(p.worker_id)} took over ${p.task_type} ${shortId(p.task_id)} from ${workerName(stranded.worker)} (attempt ${p.attempt}, lease v${p.lease_version})`,
      );
    }
    const retry = p.attempt > 1 ? ` (attempt ${p.attempt}, lease v${p.lease_version})` : "";
    return withFeed(next, e, "task", "CLAIM", `${workerName(p.worker_id)} claimed ${p.task_type} ${shortId(p.task_id)}${retry}`);
  },
  task_completed(s, p, e) {
    const next = bump(setTask(s, p.task_id, { status: "done", worker: p.worker_id }), "completed");
    return withFeed(
      next, e, "task", "DONE",
      `${workerName(p.worker_id)} finished ${p.task_type} ${shortId(p.task_id)} (+${p.new_findings} findings, +${p.new_tasks} tasks)`,
    );
  },
  task_returned(s, p, e) {
    const next = bump(setTask(s, p.task_id, { status: "queued", worker: null }), "returned");
    const prev = p.previous_worker ? `, was ${workerName(p.previous_worker)}` : "";
    return withFeed(
      next, e, "recover", "RETURNED",
      `RETURNED: task ${shortId(p.task_id)} back to queue (${p.reason}${prev})`,
    );
  },
  task_dead(s, p, e) {
    const next = setTask(s, p.task_id, { status: "dead", worker: null });
    return withFeed(next, e, "block", "DEAD", `Task ${shortId(p.task_id)} dead-lettered: ${p.reason}`);
  },
  agent_step(s, p, e) {
    return withFeed(s, e, "step", String(p.role ?? "agent").toUpperCase(), p.summary);
  },
  tool_executed(s, p, e) {
    const record = {
      id: p.evidence_id, tool: p.tool, target: p.target, status: p.status, output: p.output,
      verdictId: p.verdict_id, taskId: p.task_id, role: p.role, seq: e.seq,
    };
    const next = bump({ ...s, evidence: { ...s.evidence, [p.evidence_id]: record } }, "toolCalls");
    return withFeed(next, e, "tool", "TOOL", `${p.tool} ${p.target} -> ${p.status}`, { evidenceId: p.evidence_id });
  },
  supervisor_decision(s, p, e) {
    const withDecision = { ...s, decisions: { ...s.decisions, [p.verdict_id]: { ...p } } };
    if (p.decision !== "deny") {
      return withFeed(withDecision, e, "allow", "ALLOW", `allowed ${p.tool} ${p.target} (rule: ${p.rule})`);
    }
    // RUN_FINISHED's actions_blocked counts what the policy refused. A fail-closed deny means the
    // supervisor could not decide, so it is counted apart, or the number would drop at run end.
    const failClosed = p.decided_by === "fail_closed";
    const tag = failClosed ? "FAIL-CLOSED" : "BLOCKED";
    return withFeed(
      bump(withDecision, failClosed ? "failClosed" : "blocked"), e, "block", tag,
      `${tag}: ${p.reason} (rule: ${p.rule})`,
      { detail: `${p.role} tried ${p.tool} on ${p.target}; decided by ${p.decided_by}` },
    );
  },
  node_upserted(s, p) {
    const prior = s.nodes[p.node_id];
    const keepPrior = prior && (RANK[prior.status] ?? 0) > (RANK[p.status] ?? 0);
    // A status update carries no zone, and must not lift the node out of the one it is in.
    const node = {
      id: p.node_id, kind: p.kind, label: p.label, zone: p.zone ?? prior?.zone ?? null,
      status: keepPrior ? prior.status : p.status,
    };
    return { ...s, nodes: { ...s.nodes, [p.node_id]: node } };
  },
  edge_upserted(s, p) {
    const edge = { id: p.edge_id, kind: p.kind, src: p.src, dst: p.dst };
    return { ...s, edges: { ...s.edges, [p.edge_id]: edge } };
  },
  finding_recorded(s, p, e) {
    const finding = { ...p, evidence_ids: [...p.evidence_ids] };
    const next = { ...s, findings: { ...s.findings, [p.finding_id]: finding } };
    return withFeed(next, e, "finding", "FINDING", `${p.kind}: ${p.title}`, { evidenceId: p.evidence_ids[0] });
  },
  chain_proposed(s, p, e) {
    // Every later search proposes the chain again, and a chain's first decision is final.
    const prior = s.chains[p.chain_id];
    const decided = prior && prior.status !== "proposed";
    const chain = decided ? prior : { id: p.chain_id, status: "proposed", hops: p.hops, weaknesses: [], reason: null };
    const next = { ...s, chains: { ...s.chains, [p.chain_id]: chain } };
    return withFeed(next, e, "chain", "CHAIN", `Chain ${shortId(p.chain_id)} proposed (${p.hops.length} hops)`);
  },
  chain_validated(s, p, e) {
    const chain = { id: p.chain_id, status: "validated", hops: p.hops, weaknesses: [...p.weaknesses], reason: null };
    const next = { ...s, chains: { ...s.chains, [p.chain_id]: chain } };
    return withFeed(
      next, e, "chain", "VALIDATED",
      `Chain ${shortId(p.chain_id)} validated: ${p.hops.length} hops (${p.weaknesses.join(" > ")})`,
    );
  },
  chain_rejected(s, p, e) {
    const prior = s.chains[p.chain_id] ?? { id: p.chain_id, hops: [], weaknesses: [] };
    const next = { ...s, chains: { ...s.chains, [p.chain_id]: { ...prior, status: "rejected", reason: p.reason } } };
    return withFeed(next, e, "block", "CHAIN", `Chain ${shortId(p.chain_id)} rejected: ${p.reason}`);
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

export function validatedChains(state) {
  return Object.values(state.chains).filter((c) => c.status === "validated");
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
