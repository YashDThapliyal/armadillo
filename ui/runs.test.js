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
  c.pendingKill = pendingKill;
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
