import { test } from "node:test";
import assert from "node:assert/strict";

import { controllerSummary, decisionRows } from "./controller.js";
import { buildNarrative } from "./narrative.js";
import { replay } from "./state.js";

const ev = (type, payload, seq) => ({ run_id: "r", type, payload, seq, tx: 1000 + seq, occurred_at: `2026-01-01T00:00:${String(seq % 60).padStart(2, "0")}Z` });
const start = ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones: ["dmz"] }, 1);
const worker = ev("worker_started", { worker_id: "w" }, 2);
const queue = (id, seq) => ev("task_enqueued", { task_id: id, task_type: "probe", subject: `${id}:80` }, seq);
const claim = (id, seq) => ev("task_claimed", { task_id: id, task_type: "probe", worker_id: "w", lease_version: 1, attempt: 1 }, seq);
const finish = (id, findings, seq) => ev("task_completed", { task_id: id, task_type: "probe", worker_id: "w", new_findings: findings, new_tasks: 0 }, seq);

test("execution stays out of the decisions; assignment and productive ends stay in", () => {
  const events = [start, worker, queue("a", 3), claim("a", 4),
    ev("tool_executed", { task_id: "a", role: "specialist", tool: "http_get", target: "x", status: "ok", verdict_id: "v", evidence_id: "e", output: "" }, 5),
    finish("a", 0, 6), queue("b", 7), claim("b", 8), finish("b", 2, 9)];
  const rows = decisionRows(buildNarrative(events), events.length);
  assert.deepEqual(rows.map((row) => row.title), ["S2 finished", "Dispatched S2", "Dispatched S1", "Run started"]);
});

test("decisions are newest first and stop at the playhead", () => {
  const events = [start, queue("a", 2), claim("a", 3), queue("b", 4), claim("b", 5)];
  const story = buildNarrative(events);
  assert.equal(decisionRows(story, 3)[0].title, "Dispatched S1");
  assert.equal(decisionRows(story, 5)[0].title, "Dispatched S2");
  assert.deepEqual(decisionRows(story, 0), []);
});

test("the summary separates agents from workers and never counts a finished run", () => {
  const events = [start, worker, queue("a", 3), claim("a", 4), queue("b", 5)];
  assert.equal(controllerSummary(replay(events)), "1 agent on 1 of 1 worker, 1 queued");
  const finished = ev("run_finished", { status: "completed", chains_found: 0, chains_total: 1, actions_blocked: 0, cost_usd: 0, duration_s: 1 }, 6);
  assert.equal(controllerSummary(replay([...events, finished])), "Run completed");
  assert.equal(controllerSummary({ ...replay([]), map: { name: "x", zones: [], hosts: [] } }), "Scenario loaded, waiting for the swarm");
  assert.equal(controllerSummary(replay([])), "Waiting for a run");
});
