import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

import { streamRows, taskRows } from "./stream.js";
import { orderEvents, parseJsonl, replay } from "./state.js";

const ev = (type, payload, seq) => ({ run_id: "r", type, payload, seq, occurred_at: `2026-01-01T00:00:${String(seq % 60).padStart(2, "0")}Z` });
const start = ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones: ["dmz"] }, 1);
const worker = ev("worker_started", { worker_id: "host.example.edu-123-3c910f082ac044a49bf4fbb1d1ae824e" }, 2);
const queued = ev("task_enqueued", { task_id: "t", task_type: "probe", subject: "www-01:443" }, 3);
const claimed = ev("task_claimed", { task_id: "t", task_type: "probe", worker_id: worker.payload.worker_id, lease_version: 1, attempt: 1 }, 4);
const step = ev("agent_step", { task_id: "t", role: "specialist", summary: "Check the debug page." }, 5);
const allowed = ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "http_get", target: "www-01", verdict_id: "v", decision: "allow", reason: "ok", rule: "scope.allowed", decided_by: "policy" }, 6);
const tool = ev("tool_executed", { task_id: "t", role: "specialist", tool: "http_get", target: "www-01", status: "ok", verdict_id: "v", evidence_id: "e", output: "x" }, 7);
const finding = (id, kind, title, seq) => ev("finding_recorded", { finding_id: id, kind, title, node_id: "n", subject: "www-01:443", evidence_ids: ["e"] }, seq);
const weakness = finding("f1", "weakness", "Token leaked", 8);
const hostFound = finding("f2", "host", "Web host", 9);
const done = ev("task_completed", { task_id: "t", task_type: "probe", worker_id: worker.payload.worker_id, new_findings: 2, new_tasks: 0 }, 10);
const run = [start, worker, queued, claimed, step, allowed, tool, weakness, hostFound, done];

test("the findings filter shows only what was found, with who found it", () => {
  const { rows } = streamRows(replay(run), "findings");
  assert.deepEqual(rows.map((row) => [row.kind, row.code, row.text]), [
    ["weakness", "S1", "Weakness: Token leaked"],
    ["finding", "S1", "Host: Web host"],
  ]);
});

test("the agents filter follows agent work and leaves out queue and approval traffic", () => {
  const { rows } = streamRows(replay(run), "agents");
  assert.deepEqual(rows.map((row) => row.text), [
    "Dispatched to www-01:443", "Check the debug page.", "http_get www-01: ok",
    "Weakness: Token leaked", "Host: Web host", "Finished with 2 new findings",
  ]);
});

test("the all filter holds every feed entry", () => {
  const state = replay(run);
  assert.equal(streamRows(state, "all").total, state.feed.length);
});

test("machine hostnames never reach a row: workers read by their short label", () => {
  for (const row of streamRows(replay(run), "all").rows) assert.doesNotMatch(row.text, /host\.example\.edu/);
  assert.ok(streamRows(replay(run), "all").rows.some((row) => row.text === "W1 joined the swarm"));
});

test("clicking a row focuses what it is about", () => {
  const byText = Object.fromEntries(streamRows(replay(run), "agents").rows.map((row) => [row.text, row.selection]));
  assert.deepEqual(byText["Weakness: Token leaked"], { kind: "finding", id: "f1" });
  assert.deepEqual(byText["http_get www-01: ok"], { kind: "agent", id: "t" });
  const chain = replay([start, ev("chain_proposed", { chain_id: "c", hops: [] }, 2)]);
  assert.deepEqual(streamRows(chain, "findings").rows[0].selection, { kind: "chain", id: "c" });
});

test("blocks and rejected chains are findings a viewer must not miss", () => {
  const denied = ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "scan", target: "vendor-01", verdict_id: "w", decision: "deny", reason: "out of scope", rule: "r", decided_by: "policy" }, 11);
  const rejected = ev("chain_rejected", { chain_id: "c", reason: "no" }, 12);
  const rows = streamRows(replay([...run, denied, rejected]), "findings").rows;
  assert.ok(rows.some((row) => row.kind === "block" && /out of scope/.test(row.text)));
  assert.ok(rows.some((row) => /rejected/.test(row.text) && row.selection?.id === "c"));
});

test("the stream is exactly what had happened at that position", () => {
  const events = orderEvents(parseJsonl(fs.readFileSync(new URL("./fixtures/events_sample.jsonl", import.meta.url), "utf8")));
  for (const position of [0, 10, 40, events.length]) {
    const seqs = streamRows(replay(events, position), "all").rows.map((row) => row.seq);
    assert.ok(seqs.every((seq) => seq <= (events[position - 1]?.seq ?? 0)));
  }
  assert.deepEqual(streamRows(replay(events, 30), "agents"), streamRows(replay(events, 30), "agents"));
});

test("a long stream keeps its newest rows and says how many are hidden", () => {
  const many = Array.from({ length: 30 }, (_, i) => finding(`f${i}`, "weakness", `W${i}`, 20 + i));
  const { rows, total, hidden } = streamRows(replay([start, ...many]), "findings", 10);
  assert.equal(rows.length, 10);
  assert.equal(total, 30);
  assert.equal(hidden, 20);
  assert.equal(rows.at(-1).text, "Weakness: W29");
});

test("a finding with no traceable evidence still appears, without inventing an agent", () => {
  const [row] = streamRows(replay([start, ev("finding_recorded", { finding_id: "f", kind: "service", title: "FTP", node_id: "n", subject: "x" }, 2)]), "findings").rows;
  assert.equal(row.code, null);
  assert.equal(row.text, "Service: FTP");
});

test("an unknown filter falls back to agent activity", () => {
  assert.deepEqual(streamRows(replay(run), "nonsense").rows, streamRows(replay(run), "agents").rows);
});

test("an agent step with an empty summary leaves no blank row", () => {
  const blank = ev("agent_step", { task_id: "t", role: "validator", summary: "" }, 11);
  const state = replay([...run, blank]);
  assert.equal(streamRows(state, "agents").rows.some((row) => !row.text.trim()), false);
  assert.equal(streamRows(state, "all").rows.some((row) => !row.text.trim()), false);
  assert.equal(taskRows(state, "t").some((row) => !row.text.trim()), false);
});

test("an agent's own record is newest first and leaves out queue and approval traffic", () => {
  const rows = taskRows(replay(run), "t");
  assert.equal(rows[0].text, "Finished with 2 new findings");
  assert.equal(rows.at(-1).text, "Dispatched to www-01:443");
  assert.equal(rows.some((row) => /allowed|queued/.test(row.text)), false);
});

test("a worker stopping with no reason never reads as joining", () => {
  const stopped = ev("worker_stopped", { worker_id: worker.payload.worker_id }, 11);
  const rows = streamRows(replay([...run, stopped]), "all").rows;
  assert.equal(rows.at(-1).text, "W1 stopped: no reason recorded");
});
