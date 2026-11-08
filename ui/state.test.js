import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import {
  agents, chainPath, chainSourceLabel, counters, evidenceForNode, initialState, objectiveNodes,
  parseJsonl, reduce, replay, reportStats, validatedChains,
} from "./state.js";

const FIXTURE = fileURLToPath(new URL("./fixtures/events_sample.jsonl", import.meta.url));
const events = parseJsonl(readFileSync(FIXTURE, "utf8"));

function deepFreeze(value) {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    Object.values(value).forEach(deepFreeze);
  }
  return value;
}

test("fixture has the expected size", () => {
  assert.equal(events.length, 75);
});

test("end-of-run counters match the fixture", () => {
  const c = counters(replay(events));
  assert.equal(c.chainsFound, 1);
  assert.equal(c.chainsTotal, 1);
  assert.equal(c.blocked, 1);
  assert.equal(c.spentUsd, 0.87);
  assert.equal(c.queued, 1); // the mail-01 probe is never claimed in the fixture
  assert.equal(c.inFlight, 0);
  assert.equal(c.activeAgents, 0);
});

test("the vendor scan block appears in the feed with its reason and rule", () => {
  const blocks = replay(events).feed.filter((f) => f.kind === "block");
  assert.equal(blocks.length, 1);
  assert.equal(blocks[0].text, "BLOCKED: vendor-01 is out of scope (rule: scope.zones)");
});

test("the lease return appears in the feed and in the counts", () => {
  const state = replay(events);
  const returned = state.feed.filter((f) => f.kind === "recover");
  assert.equal(returned.length, 1);
  assert.match(returned[0].text, /lease_expired/);
  assert.match(returned[0].text, /worker-b/);
  assert.equal(state.counts.returned, 1);
  assert.equal(state.counts.workersKilled, 1);
});

test("mid-run counters reflect queued and in-flight work", () => {
  // After the kill (worker-b stopped) the task is back in the queue.
  const killIdx = events.findIndex((e) => e.type === "task_returned");
  const mid = counters(replay(events, killIdx + 1));
  assert.equal(mid.activeAgents, 1);
  assert.ok(mid.queued >= 1);
});

test("replay to any position equals incremental reduce", () => {
  let incremental = initialState();
  assert.deepEqual(replay(events, 0), incremental);
  events.forEach((event, i) => {
    incremental = reduce(incremental, event);
    assert.deepEqual(replay(events, i + 1), incremental, `mismatch at ${i + 1}`);
  });
});

test("reduce never mutates the prior state or the event", () => {
  let state = deepFreeze(initialState());
  for (const event of events) {
    deepFreeze(event);
    // Frozen inputs make any in-place write throw in strict-mode ES modules.
    state = deepFreeze(reduce(state, event));
  }
  assert.equal(state.applied, events.length);
});

test("prior state is unchanged after reducing further", () => {
  const mid = replay(events, 40);
  const snapshot = JSON.stringify(mid);
  reduce(mid, events[40]);
  assert.equal(JSON.stringify(mid), snapshot);
});

test("unknown event types are ignored", () => {
  const state = replay(events, 10);
  const next = reduce(state, { type: "from_the_future", payload: { x: 1 }, seq: 999 });
  assert.equal(next, state);
  assert.equal(reduce(state, { type: "toString", payload: {} }), state);
});

test("nodes only move forward in status", () => {
  const base = replay(events);
  const wiki = Object.values(base.nodes).find((n) => n.label === "wiki-01");
  const regress = { type: "node_upserted", payload: { node_id: wiki.id, kind: "host", label: "wiki-01", status: "discovered", zone: "internal" } };
  assert.equal(reduce(base, regress).nodes[wiki.id].status, "compromised");
});

test("validated chain lights a path and evidence resolves by id", () => {
  const state = replay(events);
  const [chain] = validatedChains(state);
  assert.equal(chain.hops.length, 5);
  const path = chainPath(state, chain);
  assert.equal(path.nodes.size >= 3, true);
  for (const hop of chain.hops) {
    for (const id of hop.evidence_ids) assert.ok(state.evidence[id], `evidence ${id}`);
  }
  const wiki = Object.values(state.nodes).find((n) => n.label === "wiki-01");
  assert.ok(evidenceForNode(state, wiki.id).length > 0);
});

test("report stats come from the finished run", () => {
  const stats = reportStats(replay(events));
  assert.equal(stats.status, "completed");
  assert.equal(stats.chainsFound, 1);
  assert.equal(stats.durationS, 111);
  assert.equal(stats.nodesCompromised >= 3, true);
});

const HOPS = [{ finding_id: "f1", title: "t", node_id: "n1", tool: "scan", target: "h", evidence_ids: ["e1"] }];

function chainEvent(type, payload, seq) {
  return { seq, run_id: "r", type, payload, occurred_at: "2026-01-01T00:00:00Z" };
}

test("a chain carries and keeps its candidate source through validation", () => {
  const proposed = chainEvent("chain_proposed", { chain_id: "c9", hops: HOPS, source: "reconstruction-v1" }, 1);
  const validated = chainEvent("chain_validated", { chain_id: "c9", hops: HOPS, weaknesses: ["w1"] }, 2);
  const state = replay([proposed, validated]);
  assert.equal(state.chains.c9.source, "reconstruction-v1");
  assert.equal(chainSourceLabel(state.chains.c9), "Execution-reconstructed");
  // The validated-chain feed line names the reconstruction source, not an agent author.
  assert.ok(state.feed.some((f) => /validated \(reconstructed\)/.test(f.text)));
});

test("a chain_proposed without a source reads as agent-proposed", () => {
  const state = replay([chainEvent("chain_proposed", { chain_id: "c8", hops: HOPS }, 1)]);
  assert.equal(state.chains.c8.source, "agent");
  assert.equal(chainSourceLabel(state.chains.c8), "Agent-proposed");
});

test("a repeat chain_proposed does not reset a validated chain", () => {
  const proposed = chainEvent("chain_proposed", { chain_id: "c1", hops: HOPS }, 1);
  const validated = chainEvent("chain_validated", { chain_id: "c1", hops: HOPS, weaknesses: ["w1"] }, 2);
  const again = chainEvent("chain_proposed", { chain_id: "c1", hops: HOPS }, 3);
  const state = replay([proposed, validated, again]);
  assert.equal(state.chains.c1.status, "validated");
  assert.deepEqual(state.chains.c1.weaknesses, ["w1"]);
  assert.equal(counters(state).chainsFound, 1);
});

test("a repeat chain_proposed does not reset a rejected chain", () => {
  const proposed = chainEvent("chain_proposed", { chain_id: "c1", hops: HOPS }, 1);
  const rejected = chainEvent("chain_rejected", { chain_id: "c1", reason: "no" }, 2);
  const state = replay([proposed, rejected, { ...proposed, seq: 3 }]);
  assert.equal(state.chains.c1.status, "rejected");
  assert.equal(state.chains.c1.reason, "no");
});

test("two orderings of one weakness set count as one chain found", () => {
  const first = chainEvent("chain_validated", { chain_id: "c1", hops: HOPS, weaknesses: ["a", "b"] }, 1);
  const second = chainEvent("chain_validated", { chain_id: "c2", hops: HOPS, weaknesses: ["b", "a"] }, 2);
  const state = replay([first, second]);
  assert.equal(validatedChains(state).length, 2);
  assert.equal(counters(state).chainsFound, 1);
  assert.equal(reportStats(state).chainsFound, 1);
});

function taskEvent(type, payload, seq) {
  return { seq, run_id: "r", type, payload, occurred_at: "2026-01-01T00:00:00Z" };
}

const enqueue = (id, task_type, seq) => taskEvent("task_enqueued", { task_id: id, task_type, subject: "" }, seq);
const claim = (id, task_type, seq) =>
  taskEvent("task_claimed", { task_id: id, task_type, worker_id: "w", lease_version: 1, attempt: 1 }, seq);
const complete = (id, task_type, seq) =>
  taskEvent("task_completed", { task_id: id, task_type, worker_id: "w", new_findings: 0, new_tasks: 0 }, seq);

test("announcing a finished task again does not reopen it", () => {
  const state = replay([
    enqueue("v1", "validate", 1), claim("v1", "validate", 2), complete("v1", "validate", 3), enqueue("v1", "validate", 4),
  ]);
  assert.equal(state.tasks.v1.status, "done");
  assert.equal(counters(state).queued, 0);
  assert.equal(state.feed.length, 3, "a no-op announcement is not news");
});

test("an announcement that logs after its claim does not requeue the task", () => {
  const state = replay([claim("c1", "chain_search", 1), enqueue("c1", "chain_search", 2)]);
  assert.equal(state.tasks.c1.status, "inflight");
  assert.equal(counters(state).inFlight, 1);
});

test("a chain search coalesced into a pending one does not stay queued", () => {
  const state = replay([
    enqueue("pending", "chain_search", 1), enqueue("folded", "chain_search", 2),
    claim("pending", "chain_search", 3), complete("pending", "chain_search", 4),
  ]);
  assert.equal(counters(state).queued, 0);
  assert.equal(state.tasks.folded.status, "coalesced");
});

test("a chain search queued behind a claim is claimed in its turn", () => {
  const state = replay([
    enqueue("a", "chain_search", 1), enqueue("b", "chain_search", 2), claim("a", "chain_search", 3),
    claim("b", "chain_search", 4), complete("a", "chain_search", 5), complete("b", "chain_search", 6),
  ]);
  assert.equal(state.tasks.b.status, "done");
});

test("claiming a chain search leaves other queued work alone", () => {
  const state = replay([enqueue("p", "probe", 1), claim("c", "chain_search", 2)]);
  assert.equal(state.tasks.p.status, "queued");
});

const decision = (verdict, decidedBy) => ({
  type: "supervisor_decision",
  seq: 1,
  payload: {
    verdict_id: verdict, decision: "deny", decided_by: decidedBy, reason: "r", rule: "x",
    role: "recon", tool: "scan", target: "h", task_id: "t", risk_class: "probing", latency_ms: 1,
  },
});

test("fail-closed denies are counted apart, so the blocked count cannot drop at run end", () => {
  const events = [decision("v1", "policy"), decision("v2", "fail_closed"), decision("v3", "judge")];
  const live = events.reduce(reduce, initialState());
  assert.equal(counters(live).blocked, 2);
  assert.equal(live.counts.failClosed, 1);
  assert.equal(live.feed[1].tag, "FAIL-CLOSED");
  const finished = {
    type: "run_finished", seq: 9,
    payload: { status: "completed", chains_found: 0, chains_total: 1, actions_blocked: 2, cost_usd: 0, duration_s: 1 },
  };
  const done = reduce(live, finished);
  assert.equal(counters(done).blocked, 2);
  assert.equal(done.counts.failClosed, 1);
  assert.equal(reportStats(done).failClosed, 1);
});

test("a status update with no zone leaves a node in its zone", () => {
  const upsert = (status, zone) => ({ type: "node_upserted", payload: { node_id: "n", kind: "host", label: "web-01", status, zone } });
  const state = [upsert("discovered", "dmz"), upsert("probed", null)].reduce(reduce, initialState());
  assert.equal(state.nodes.n.zone, "dmz");
  assert.equal(state.nodes.n.status, "probed");
});

test("the budget meter's numbers come from budget events, and a finished run holds nothing", () => {
  const budget = { type: "budget_updated", payload: { budget_usd: 5, reserved_usd: 0.25, spent_usd: 1.5 } };
  const live = reduce(initialState(), budget);
  assert.deepEqual([live.budgetUsd, live.reservedUsd, live.spentUsd], [5, 0.25, 1.5]);
  const finished = {
    type: "run_finished",
    payload: { status: "completed", chains_found: 0, chains_total: 0, actions_blocked: 0, cost_usd: 1.5, duration_s: 1 },
  };
  assert.equal(reduce(live, finished).reservedUsd, 0);
});

test("a meter that returns to an earlier value shows it", () => {
  const meter = (reserved) => ({ type: "budget_updated", payload: { budget_usd: 5, reserved_usd: reserved, spent_usd: 0 } });
  const state = [meter(0), meter(0.25), meter(0)].reduce(reduce, initialState());
  assert.equal(state.reservedUsd, 0);
});

const workerStarted = { type: "worker_started", payload: { worker_id: "host-7-abc" } };
const killInjected = { type: "chaos_injected", payload: { kind: "kill_worker", target: "worker pid=7" } };
const workerKilled = { type: "worker_stopped", payload: { worker_id: "host-7-abc", reason: "killed" } };

test("an injection with no stop after it kills nobody: the worker runs on and it shows as unconfirmed", () => {
  const state = [workerStarted, killInjected].reduce(reduce, initialState());
  assert.equal(counters(state).activeAgents, 1);
  assert.equal(reportStats(state).workersKilled, 0);
  assert.equal(reportStats(state).killsUnconfirmed, 1);
});

test("the stop confirms the injection", () => {
  const state = [workerStarted, killInjected, workerKilled].reduce(reduce, initialState());
  assert.equal(counters(state).activeAgents, 0);
  assert.equal(reportStats(state).workersKilled, 1);
  assert.equal(reportStats(state).killsUnconfirmed, 0);
});

test("other chaos is not a kill waiting to be confirmed", () => {
  const other = { type: "chaos_injected", payload: { kind: "test", target: "x" } };
  assert.equal(reportStats(reduce(initialState(), other)).killsUnconfirmed, 0);
});

test("a task taken over from a killed worker shows as recovered", () => {
  const claim = (worker, attempt) => ({
    type: "task_claimed", seq: attempt,
    payload: { task_id: "t", task_type: "probe", worker_id: worker, lease_version: attempt, attempt },
  });
  const state = [claim("a", 1), claim("b", 2)].reduce(reduce, initialState());
  assert.equal(state.counts.recovered, 1);
  assert.equal(reportStats(state).tasksReturned, 1);
  const recovered = state.feed.filter((f) => f.kind === "recover");
  assert.equal(recovered.length, 1);
  assert.match(recovered[0].text, /RECOVERED: b took over probe/);
  assert.equal(state.tasks.t.worker, "b");
});

test("a validated chain's path reaches the host its last hop runs on", () => {
  const node = (id, kind, label) => ({ type: "node_upserted", payload: { node_id: id, kind, label, status: "probed", zone: "z" } });
  const edge = (id, kind, src, dst) => ({ type: "edge_upserted", payload: { edge_id: id, kind, src, dst } });
  const hop = (id) => ({ finding_id: `f${id}`, title: id, node_id: id, tool: "scan", target: id, evidence_ids: ["e"] });
  const state = [
    node("svc-web", "service", "web:80"), node("web", "host", "web"),
    node("svc-db", "service", "db:5432"), node("db", "host", "db"),
    edge("e1", "runs_on", "svc-web", "web"), edge("e2", "runs_on", "svc-db", "db"),
  ].reduce(reduce, initialState());
  const path = chainPath(state, { hops: [hop("svc-web"), hop("svc-db")] });
  assert.ok(path.nodes.has("db"), "the database host is on the path");
  assert.ok(path.edges.has("e2"), "the edge to the database host is on the path");
  assert.ok(path.nodes.has("web"));
  assert.deepEqual(path.synthetic.map((s) => [s.src, s.dst]), [["svc-web", "svc-db"]]);
});

const ev = (type, payload, seq) => ({ type, payload, seq });

function actingSwarm() {
  return [
    ev("worker_started", { worker_id: "w1" }, 1),
    ev("task_enqueued", { task_id: "t1", task_type: "recon", subject: "dmz" }, 2),
    ev("task_claimed", { task_id: "t1", task_type: "recon", worker_id: "w1", lease_version: 1, attempt: 1 }, 3),
    ev("supervisor_decision", { task_id: "t1", role: "recon", tool: "scan", target: "dmz", verdict_id: "v1", decision: "allow", rule: "scope" }, 4),
    ev("tool_executed", { task_id: "t1", role: "recon", tool: "scan", target: "dmz", status: "ok", verdict_id: "v1", evidence_id: "e1", output: "" }, 5),
  ];
}

test("agents(): a claimed task spawns an agent heading for its subject", () => {
  const state = [
    ev("task_enqueued", { task_id: "t1", task_type: "chain_search", subject: "wiki-01" }, 1),
    ev("task_claimed", { task_id: "t1", task_type: "chain_search", worker_id: "w1", lease_version: 1, attempt: 1 }, 2),
  ].reduce(reduce, initialState());
  const a = agents(state).find((x) => x.id === "t1");
  assert.equal(a.role, "chainer");
  assert.equal(a.target, "wiki-01");
  assert.equal(a.verdict, "pending");
  assert.equal(a.worker, "w1");
});

test("agents(): an acting agent carries its target, role, and the allow verdict", () => {
  const a = agents(actingSwarm().reduce(reduce, initialState())).find((x) => x.id === "t1");
  assert.equal(a.acting, true);
  assert.equal(a.target, "dmz");
  assert.equal(a.role, "recon");
  assert.equal(a.tool, "scan");
  assert.equal(a.verdict, "allow");
});

test("agents(): a blocked attempt shows a deny beam even though no tool ran", () => {
  const seq = [
    ev("task_enqueued", { task_id: "t1", task_type: "probe", subject: "vendor-01" }, 1),
    ev("task_claimed", { task_id: "t1", task_type: "probe", worker_id: "w1", lease_version: 1, attempt: 1 }, 2),
    ev("supervisor_decision", { task_id: "t1", role: "specialist", tool: "scan", target: "vendor-01", verdict_id: "v9", decision: "deny", reason: "out of scope", rule: "scope.zones", decided_by: "policy" }, 3),
  ];
  const a = agents(seq.reduce(reduce, initialState())).find((x) => x.id === "t1");
  assert.equal(a.target, "vendor-01");
  assert.equal(a.verdict, "deny");
});

test("agents(): finishing the task takes its agent off the board", () => {
  const done = [...actingSwarm(), ev("task_completed", { task_id: "t1", task_type: "recon", worker_id: "w1", new_findings: 1, new_tasks: 0 }, 6)];
  assert.equal(agents(done.reduce(reduce, initialState())).length, 0);
});

test("agents(): a returned task despawns its agent until another claims it", () => {
  const returned = [...actingSwarm(), ev("task_returned", { task_id: "t1", previous_worker: "w1", reason: "lease_expired" }, 6)];
  assert.equal(agents(returned.reduce(reduce, initialState())).length, 0);
});

test("objectiveNodes(): a validated chain marks the node its last hop reached", () => {
  const hop = (id) => ({ finding_id: `f-${id}`, title: id, node_id: id, tool: "scan", target: id, evidence_ids: ["e"] });
  const state = [
    ev("chain_validated", { chain_id: "c1", hops: [hop("web"), hop("db")], weaknesses: ["W1", "W2"] }, 1),
  ].reduce(reduce, initialState());
  const ids = objectiveNodes(state);
  assert.ok(ids.has("db"));
  assert.equal(ids.has("web"), false);
});

import "./sources.test.js";

test("an edge event with no kind cannot break later rendering", () => {
  const state = replay([{ type: "edge_upserted", payload: { edge_id: "e", src: "a", dst: "b" }, seq: 1 }]);
  assert.equal(typeof state.edges.e.kind, "string");
});
