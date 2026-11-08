import { test } from "node:test";
import assert from "node:assert/strict";

globalThis.window ??= {};
globalThis.document ??= { createElementNS() {}, documentElement: {} };

const {
  agents, eventIntegrity, executedChainLinks, initialState, orderEvents, redactEvidence, reduce, replay,
} = await import("./state.js");
const { relationClass } = await import("./atlas.js");
const { shouldAnimate } = await import("./movement.js");

const event = (type, payload, seq) => ({
  run_id: "r", type, payload, seq, tx: 1000 + seq, occurred_at: `2026-01-01T00:00:${String(seq).padStart(2, "0")}Z`,
});

const enqueue = event("task_enqueued", { task_id: "task", task_type: "probe", subject: "web-01:443" }, 1);
const claim = (worker, seq, attempt = 1) => event("task_claimed", {
  task_id: "task", task_type: "probe", worker_id: worker, lease_version: attempt, attempt,
}, seq);

test("displayable agent count exactly matches in-flight task assignments", () => {
  const state = replay([enqueue, claim("worker-a", 2)]);
  assert.equal(agents(state).length, Object.values(state.tasks).filter((task) => task.status === "inflight").length);
  assert.equal(agents(state)[0].code, "S1");
});

test("reassignment updates the same marker identity and the correct worker", () => {
  const before = replay([enqueue, claim("worker-a", 2)]);
  const after = reduce(before, claim("worker-b", 3, 2));
  assert.equal(agents(after).length, 1);
  assert.equal(agents(after)[0].id, agents(before)[0].id);
  assert.equal(agents(after)[0].code, agents(before)[0].code);
  assert.equal(agents(after)[0].worker, "worker-b");
  assert.equal(agents(after)[0].target, "web-01:443");
});

test("completion and interruption both clear active assignment markers", () => {
  const active = [enqueue, claim("worker-a", 2)];
  const completed = event("task_completed", {
    task_id: "task", task_type: "probe", worker_id: "worker-a", new_findings: 0, new_tasks: 0,
  }, 3);
  const returned = event("task_returned", { task_id: "task", reason: "lease_expired", previous_worker: "worker-a" }, 3);
  assert.equal(agents(replay([...active, completed])).length, 0);
  assert.equal(agents(replay([...active, returned])).length, 0);
});

test("observed, unverified, executed, and validated relationships remain distinct", () => {
  assert.equal(relationClass("runs_on"), "network");
  assert.equal(relationClass("affects"), "unverified");
  assert.equal(relationClass("grants"), "unverified");

  const hop = (node, evidence) => ({ node_id: node, title: node, tool: "http_get", target: node, evidence_ids: [evidence] });
  const events = [
    event("node_upserted", { node_id: "a", kind: "host", label: "a", zone: "dmz", status: "discovered" }, 1),
    event("node_upserted", { node_id: "b", kind: "host", label: "b", zone: "internal", status: "discovered" }, 2),
    event("tool_executed", { task_id: "t", role: "specialist", tool: "http_get", target: "a", status: "ok", verdict_id: "v1", evidence_id: "e1", output: "ok" }, 3),
    event("tool_executed", { task_id: "t", role: "specialist", tool: "http_get", target: "b", status: "ok", verdict_id: "v2", evidence_id: "e2", output: "ok" }, 4),
    event("chain_proposed", { chain_id: "c", hops: [hop("a", "e1"), hop("b", "e2")] }, 5),
  ];
  assert.equal(executedChainLinks(replay(events))[0].status, "executed");
  const validated = event("chain_validated", { chain_id: "c", hops: [hop("a", "e1"), hop("b", "e2")], weaknesses: ["w"] }, 6);
  assert.equal(executedChainLinks(replay([...events, validated]))[0].status, "validated");
});

test("node discovery alone never creates an executed attack step", () => {
  const state = reduce(initialState(), event("node_upserted", {
    node_id: "n", kind: "host", label: "web", zone: "dmz", status: "discovered",
  }, 1));
  assert.equal(executedChainLinks(state).length, 0);
});

test("evidence previews redact common credential forms", () => {
  const preview = redactEvidence("password=hunter2\nAuthorization: Bearer abc.def.ghi\napi_key: secret-value\nsk-abcdefghijklmnopqrstuvwxyz");
  assert.doesNotMatch(preview, /hunter2|abc\.def|secret-value|sk-abcdef/);
  assert.match(preview, /REDACTED/);
});

test("out-of-order replay is canonical and duplicate cursor entries are ignored", () => {
  const started = event("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 0, zones: [] }, 1);
  const node = event("node_upserted", { node_id: "n", kind: "host", label: "n", status: "discovered", zone: "dmz" }, 2);
  const ordered = orderEvents([node, started, { ...node }]);
  assert.deepEqual(ordered.map((item) => item.seq), [1, 2]);
  assert.deepEqual(replay(ordered), replay([started, node]));
});

test("incomplete histories are surfaced without inventing missing events", () => {
  const integrity = eventIntegrity([event("run_started", {}, 1), event("run_finished", {}, 4)]);
  assert.equal(integrity.complete, false);
  assert.equal(integrity.gaps, 2);
});

test("reduced-motion preference disables assignment interpolation", () => {
  assert.equal(shouldAnimate(false, true), false);
  assert.equal(shouldAnimate(false, false), true);
  assert.equal(shouldAnimate(true, false), false);
});

test("evidence previews redact JSON-quoted values, Basic auth and bare tokens", () => {
  const preview = redactEvidence('{"password":"hunter2","api_key": "abc123"} Authorization: Basic dXNlcjpwdw== token=abc123 x-acme-service-token: s3cret');
  assert.doesNotMatch(preview, /hunter2|abc123|dXNlcjpwdw|s3cret/);
});
