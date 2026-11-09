import { test } from "node:test";
import assert from "node:assert/strict";

import { buildNarrative, storyAt } from "./narrative.js";

const ev = (type, payload, seq) => ({ run_id: "r", type, payload, seq, occurred_at: `2026-01-01T00:01:${String(seq % 60).padStart(2, "0")}Z` });
const started = ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones: ["dmz"] }, 1);
const host = (id, seq) => ev("node_upserted", { node_id: id, kind: "host", label: id, zone: "dmz", status: "discovered" }, seq);
const claimed = [
  ev("task_enqueued", { task_id: "t", task_type: "probe", subject: "www-01:443" }, 2),
  ev("task_claimed", { task_id: "t", task_type: "probe", worker_id: "w1", lease_version: 1, attempt: 1 }, 3),
];

test("routine traffic stays out of the story", () => {
  const story = buildNarrative([
    started,
    ev("budget_updated", { budget_usd: 1, spent_usd: 0 }, 2),
    ev("agent_step", { task_id: "t", role: "recon", summary: "thinking" }, 3),
    ev("supervisor_decision", { task_id: "t", role: "recon", tool: "scan", target: "dmz", verdict_id: "v", decision: "allow", reason: "x", rule: "r", decided_by: "policy" }, 4),
    ev("tool_executed", { task_id: "t", role: "recon", tool: "scan", target: "dmz", status: "ok", verdict_id: "v", evidence_id: "e", output: "" }, 5),
  ]);
  assert.deepEqual(story.map((item) => item.kind), ["run"]);
});

test("a worker winding down at run completion is not told as a failure", () => {
  const routine = buildNarrative([started, ev("worker_stopped", { worker_id: "w1", reason: "run_completed" }, 2)]);
  assert.deepEqual(routine.map((item) => item.kind), ["run"]);
  const crashed = buildNarrative([started, ev("worker_stopped", { worker_id: "w1", reason: "killed" }, 2)]);
  assert.equal(crashed.at(-1).kind, "failed");
  assert.match(crashed.at(-1).text, /killed/);
});

test("a dispatch names the agent and its target and focuses the agent", () => {
  const [, dispatch] = buildNarrative([started, ...claimed]);
  assert.equal(dispatch.text, "S1 dispatched to www-01:443");
  assert.deepEqual(dispatch.selection, { kind: "agent", id: "t" });
});

test("consecutive host discoveries coalesce into one line; a service does not count", () => {
  const story = buildNarrative([started, host("a", 2), host("b", 3),
    ev("node_upserted", { node_id: "s", kind: "service", label: "a:80", zone: "dmz", status: "discovered" }, 4), host("c", 5)]);
  assert.equal(story.length, 2);
  assert.equal(story[1].text, "3 hosts discovered in DMZ");
  assert.equal(story[1].index, 4);
});

test("a status update on a known host is not a new discovery", () => {
  const update = ev("node_upserted", { node_id: "a", kind: "host", label: "a", status: "probed" }, 3);
  assert.equal(buildNarrative([started, host("a", 2), update]).filter((item) => item.kind === "discovery").length, 1);
});

test("a weakness finding is told; a plain host or service finding is not", () => {
  const finding = (kind, title, seq) => ev("finding_recorded", { finding_id: title, kind, title, node_id: "n", subject: "n", evidence_ids: [] }, seq);
  const story = buildNarrative([started, finding("host", "Web host", 2), finding("weakness", "Token leaked", 3)]);
  assert.deepEqual(story.slice(1).map((item) => [item.kind, item.text]), [["finding", "Token leaked"]]);
  assert.deepEqual(story[1].selection, { kind: "finding", id: "Token leaked" });
});

test("a rejected chain says rejected, and a proposed one does not claim validation", () => {
  const story = buildNarrative([started,
    ev("chain_proposed", { chain_id: "c", hops: [{}, {}] }, 2),
    ev("chain_rejected", { chain_id: "c", reason: "replay failed" }, 3),
    ev("chain_validated", { chain_id: "d", hops: [{}], weaknesses: ["w"] }, 4)]);
  assert.deepEqual(story.slice(1).map((item) => item.text), [
    "An agent proposed a 2-step chain",
    "Chain rejected at validation",
    "Attack path independently validated — replayed from the start and reached the objective",
  ]);
  assert.deepEqual(story[2].selection, { kind: "chain", id: "c" });
});

test("a reconstructed chain proposal is told as reconstructed from executions", () => {
  const story = buildNarrative([started,
    ev("chain_proposed", { chain_id: "r", hops: [{}, {}, {}], source: "reconstruction-v1" }, 2)]);
  assert.equal(story.at(-1).text, "Reconstructed a 3-step attack path from what actually executed");
});

test("a block is told as a block and names the agent", () => {
  const story = buildNarrative([started, ...claimed,
    ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "http_get", target: "vendor-01", verdict_id: "v", decision: "deny", reason: "x", rule: "r", decided_by: "policy" }, 4)]);
  assert.equal(story.at(-1).kind, "blocked");
  assert.equal(story.at(-1).text, "S1 blocked from vendor-01");
});

test("storyAt shows only what has happened by the playhead, oldest first", () => {
  const story = buildNarrative([started, ...claimed, host("a", 4)]);
  assert.deepEqual(storyAt(story, 3, 5).map((item) => item.kind), ["run", "dispatch"]);
  assert.deepEqual(storyAt(story, 4, 1).map((item) => item.kind), ["discovery"]);
  assert.deepEqual(storyAt(story, 0, 5), []);
});

test("timestamps are relative to the run's start", () => {
  const [, dispatch] = buildNarrative([started, ...claimed]);
  assert.equal(dispatch.at, "00:02");
});

test("a run of validators reads as one counting line, as it stood at the playhead", () => {
  const validator = (id, seq) => [
    ev("task_enqueued", { task_id: id, task_type: "validate", subject: "hash" }, seq),
    ev("task_claimed", { task_id: id, task_type: "validate", worker_id: "w1", lease_version: 1, attempt: 1 }, seq + 1),
  ];
  const events = [started, ...validator("a", 2), ...validator("b", 4), ...validator("c", 6)];
  const story = buildNarrative(events);
  assert.equal(story.length, 2);
  assert.equal(story[1].text, "3 validators started on reported chains");
  assert.equal(storyAt(story, 3, 5)[1].text, "V1 started validating a chain");
  assert.equal(storyAt(story, 5, 5)[1].text, "2 validators started on reported chains");
});

test("a counting line scrubbed partway shows that moment's clock and target, not a later one", () => {
  const proposed = (id, seq) => ev("chain_proposed", { chain_id: id, hops: [] }, seq);
  const story = buildNarrative([started, proposed("a", 2), proposed("b", 30)]);
  const partway = storyAt(story, 2, 5)[1];
  assert.equal(partway.at, "00:01");
  assert.deepEqual(partway.selection, { kind: "chain", id: "a" });
  assert.equal(storyAt(story, 3, 5)[1].selection.id, "b");
});

test("a discovery line scrubbed partway shows that moment's clock", () => {
  const story = buildNarrative([started, host("a", 2), host("b", 40)]);
  assert.equal(storyAt(story, 2, 5)[1].at, "00:01");
  assert.equal(storyAt(story, 3, 5)[1].at, "00:39");
});

test("a block with no recorded target reads sensibly", () => {
  const story = buildNarrative([started, ...claimed,
    ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "http_get", verdict_id: "v", decision: "deny", reason: "x", rule: "r", decided_by: "policy" }, 4)]);
  assert.equal(story.at(-1).text, "S1 blocked from an unrecorded target");
});

test("feeding events one at a time tells the same story as building it whole", async () => {
  const { createNarrator } = await import("./narrative.js");
  const events = [started, ...claimed, host("a", 4), host("b", 5)];
  const narrator = createNarrator();
  events.forEach((event) => narrator.append(event));
  assert.deepEqual(narrator.story(), buildNarrative(events));
});

test("a dispatch carries a short title and says who queued it when that is recorded", () => {
  const tx = 70;
  const parent = [started,
    { ...ev("task_enqueued", { task_id: "r", task_type: "recon", subject: "dmz" }, 2), tx: 1 },
    { ...ev("task_claimed", { task_id: "r", task_type: "recon", worker_id: "w", lease_version: 1, attempt: 1 }, 3), tx: 2 },
    { ...ev("task_enqueued", { task_id: "p", task_type: "probe", subject: "www-01:443" }, 4), tx },
    { ...ev("task_completed", { task_id: "r", task_type: "recon", worker_id: "w", new_findings: 1, new_tasks: 1 }, 5), tx },
    { ...ev("task_claimed", { task_id: "p", task_type: "probe", worker_id: "w", lease_version: 1, attempt: 1 }, 6), tx: 3 }];
  const story = buildNarrative(parent);
  const dispatch = story.at(-1);
  assert.equal(dispatch.title, "Dispatched S1");
  assert.equal(dispatch.detail, "www-01:443, queued by R1");
  const done = story.find((item) => item.kind === "done");
  assert.equal(done.detail, "1 finding, queued 1 task");
  assert.equal(done.productive, true);
});

test("a chain re-proposed by a later search is not told as a new report", () => {
  const proposed = (seq) => ev("chain_proposed", { chain_id: "c", hops: [{}] }, seq);
  const story = buildNarrative([started, proposed(2), ev("agent_step", { task_id: "t", role: "chainer", summary: "x" }, 3), proposed(4)]);
  assert.equal(story.filter((item) => item.kind === "chain").length, 1);
});
