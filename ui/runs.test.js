import { test } from "node:test";
import assert from "node:assert/strict";

const nodes = new Map();
function node() {
  return {
    disabled: false,
    hidden: false,
    textContent: "",
    children: [],
    append(...c) { this.children.push(...c); },
    replaceChildren() { this.children = []; },
    setAttribute() {},
    addEventListener() {},
  };
}
globalThis.document = {
  getElementById(id) {
    if (!nodes.has(id)) nodes.set(id, node());
    return nodes.get(id);
  },
  createElement: node,
};
const { RunControls } = await import("./runs.js");

function controls(liveWorkers, pendingKill) {
  const c = new RunControls({
    config: { chaos_enabled: true }, wanted: null, onSelect() {}, showError() {}, clearError() {},
  });
  c.runs = [{ id: "run-1", scenario: "s", created_at: 0, status: "running", live_workers: liveWorkers }];
  c.current = "run-1";
  if (pendingKill) c.pendingKills = new Map([[pendingKill.runId, pendingKill.requestId]]);
  return c;
}

test("one live worker disables a new kill", () => {
  controls(1, null).render();
  assert.equal(document.getElementById("chaos").disabled, true);
});

test("one live worker still allows retrying a pending kill of this run", () => {
  controls(1, { runId: "run-1", requestId: "k-1" }).render();
  assert.equal(document.getElementById("chaos").disabled, false);
});

test("a pending kill of another run does not enable this one", () => {
  controls(1, { runId: "run-2", requestId: "k-1" }).render();
  assert.equal(document.getElementById("chaos").disabled, true);
});

test("two live workers allow a kill", () => {
  controls(2, null).render();
  assert.equal(document.getElementById("chaos").disabled, false);
});

// The real chaos() flow, against a fetch whose kill answers are held until the test releases them.
function rig() {
  const kills = [];
  globalThis.fetch = (path, options) => {
    if (path.endsWith("/chaos/kill-worker")) {
      return new Promise((resolve) => {
        kills.push({
          runId: decodeURIComponent(path.split("/")[3]),
          key: options.headers["idempotency-key"],
          answer: (status, body) => resolve({ status, json: async () => body }),
        });
      });
    }
    const runs = ["run-1", "run-2"].map((id) => ({
      id, scenario: "s", created_at: 0, status: "running", live_workers: 1,
    }));
    return Promise.resolve({ status: 200, json: async () => ({ success: true, data: runs }) });
  };
  const c = new RunControls({
    config: { chaos_enabled: true }, wanted: null, onSelect() {}, showError() {}, clearError() {},
  });
  c.runs = ["run-1", "run-2"].map((id) => ({
    id, scenario: "s", created_at: 0, status: "running", live_workers: 2,
  }));
  return { c, kills };
}
const ok = { success: true, data: {} };
const lost = { success: false, error: { message: "unavailable" } };
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

test("an answer for run A does not discard the retry ID of run B", async () => {
  const { c, kills } = rig();
  c.pick("run-1");
  const first = c.chaos();
  c.pick("run-2");
  const second = c.chaos();
  assert.equal(kills.length, 2);
  kills[0].answer(200, ok);
  await first;
  kills[1].answer(503, lost);
  await second;
  c.pick("run-2");
  const retry = c.chaos();
  assert.equal(kills.length, 3);
  assert.equal(kills[2].key, kills[1].key);
  assert.equal(document.getElementById("chaos").disabled, true);
  kills[2].answer(200, ok);
  await retry;
});

test("run A keeps its retry ID while run B completes", async () => {
  const { c, kills } = rig();
  c.pick("run-1");
  const first = c.chaos();
  c.pick("run-2");
  const second = c.chaos();
  kills[1].answer(200, ok);
  await second;
  kills[0].answer(503, lost);
  await first;
  c.pick("run-1");
  const retry = c.chaos();
  await settle();
  assert.equal(kills[2].runId, "run-1");
  assert.equal(kills[2].key, kills[0].key);
  kills[2].answer(200, ok);
  await retry;
});

test("a completed kill of a run is followed by a fresh ID next time", async () => {
  const { c, kills } = rig();
  c.pick("run-1");
  const first = c.chaos();
  kills[0].answer(200, ok);
  await first;
  const next = c.chaos();
  assert.notEqual(kills[1].key, kills[0].key);
  kills[1].answer(200, ok);
  await next;
});

// WP-U.2: the button says why it is disabled, in visible text.
const reason = () => document.getElementById("chaos-reason").textContent;
const label = () => document.getElementById("chaos").textContent;
const LAST_WORKER = "Only one worker left: killing it would stall the run";

test("one live worker shows the reason next to the disabled button", () => {
  controls(1, null).render();
  assert.equal(document.getElementById("chaos").disabled, true);
  assert.equal(reason(), LAST_WORKER);
  assert.equal(label(), "Kill a worker");
});

test("the reason updates live and clears when a second worker appears", () => {
  const c = controls(1, null);
  c.render();
  assert.equal(reason(), LAST_WORKER);
  c.runs = c.runs.map((r) => ({ ...r, live_workers: 2 }));
  c.render();
  assert.equal(reason(), "");
  assert.equal(document.getElementById("chaos").disabled, false);
  c.runs = c.runs.map((r) => ({ ...r, live_workers: 1 }));
  c.render();
  assert.equal(reason(), LAST_WORKER);
  assert.equal(document.getElementById("chaos").disabled, true);
});

test("a pending retry stays enabled, is labelled a retry, and is not called a stall", () => {
  controls(1, { runId: "run-1", requestId: "k-1" }).render();
  assert.equal(document.getElementById("chaos").disabled, false);
  assert.equal(label(), "Retry kill");
  assert.match(reason(), /cannot kill a second worker/);
  assert.doesNotMatch(reason(), /stall/);
});

test("a plain kill is labelled Kill a worker again after a retry is done", () => {
  controls(1, { runId: "run-1", requestId: "k-1" }).render();
  controls(2, null).render();
  assert.equal(label(), "Kill a worker");
  assert.equal(reason(), "");
});

test("no run chosen shows no reason", () => {
  const c = controls(1, null);
  c.current = null;
  c.render();
  assert.equal(reason(), "");
});

test("the server's 409 last_worker message is shown as the reason, not as an error banner", async () => {
  const { c, kills } = rig();
  const errors = [];
  c.showError = (m) => errors.push(m);
  c.pick("run-1");
  const click = c.chaos();
  kills[0].answer(409, { success: false, error: { code: "last_worker", message: "Refusing to kill the last worker." } });
  await click;
  assert.equal(reason(), "Refusing to kill the last worker.");
  assert.deepEqual(errors, []);
  assert.equal(c.pendingKills.has("run-1"), false);
});
