import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import {
  chainPath, counters, evidenceForNode, initialState, parseJsonl, reduce, replay, reportStats,
  validatedChains,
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
