import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

import { objectiveOf, parentPlace, relatedAgents, sharedContext, whyDispatched } from "./provenance.js";
import { orderEvents, parseJsonl, replay } from "./state.js";

const ev = (type, payload, seq, tx = 1000 + seq) => ({ run_id: "r", type, payload, seq, tx, occurred_at: `2026-01-01T00:00:${String(seq % 60).padStart(2, "0")}Z` });
const start = ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones: ["dmz"] }, 1);
const seed = ev("task_enqueued", { task_id: "recon", task_type: "recon", subject: "dmz" }, 2);
const claimRecon = ev("task_claimed", { task_id: "recon", task_type: "recon", worker_id: "w1", lease_version: 1, attempt: 1 }, 3);
const TX = 7000;
const found = ev("finding_recorded", { finding_id: "f1", kind: "service", title: "HTTPS service", node_id: "n", subject: "www-01:443", evidence_ids: [] }, 4, TX);
const queued = ev("task_enqueued", { task_id: "probe", task_type: "probe", subject: "www-01:443" }, 5, TX);
const queuedOther = ev("task_enqueued", { task_id: "probe2", task_type: "probe", subject: "ftp-01:21" }, 6, TX);
const doneRecon = ev("task_completed", { task_id: "recon", task_type: "recon", worker_id: "w1", new_findings: 1, new_tasks: 2 }, 7, TX);
const claimProbe = ev("task_claimed", { task_id: "probe", task_type: "probe", worker_id: "w2", lease_version: 1, attempt: 1 }, 8);
const base = [start, seed, claimRecon, found, queued, queuedOther, doneRecon, claimProbe];

test("an objective states the task literally, and invents no role or goal", () => {
  const state = replay(base);
  assert.equal(objectiveOf(state.tasks.recon), "Map the dmz zone");
  assert.equal(objectiveOf(state.tasks.probe), "Probe www-01:443");
  assert.equal(objectiveOf({ type: "chain_search", subject: "" }), "Search the findings for an attack chain");
  assert.equal(objectiveOf({ type: "validate", subject: "abcdef0123456" }), "Validate reported chain abcdef01");
  assert.equal(objectiveOf({ type: "other", subject: "" }), "Task recorded without a subject");
});

test("a follow-up names the agent whose commit queued it, and the finding that matches its subject", () => {
  const why = whyDispatched(replay(base), "probe");
  assert.equal(why.kind, "follow-up");
  assert.equal(why.parentId, "recon");
  assert.equal(why.finding.title, "HTTPS service");
  assert.equal(why.text, "Queued when R1 finished, in the same commit that recorded “HTTPS service” on www-01:443.");
});

test("no finding is credited when none in that commit matches the subject", () => {
  const why = whyDispatched(replay(base), "probe2");
  assert.equal(why.parentId, "recon");
  assert.equal(why.finding, null);
  assert.equal(why.text, "Queued when R1 finished.");
});

test("a task queued outside any agent's commit is not given a parent", () => {
  const why = whyDispatched(replay(base), "recon");
  assert.equal(why.kind, "run");
  assert.equal(why.parentId, null);
  assert.match(why.text, /not by another agent/);
});

test("a log with no transaction ids admits it cannot say", () => {
  const stripped = base.map(({ tx, ...event }) => event);
  const why = whyDispatched(replay(stripped), "probe");
  assert.equal(why.kind, "unrecorded");
  assert.equal(why.parentId, null);
});

test("nearby agents are not related: only recorded links count", () => {
  const unrelated = [start, ev("task_enqueued", { task_id: "a", task_type: "probe", subject: "www-01:443" }, 2), ev("task_enqueued", { task_id: "b", task_type: "probe", subject: "www-01:443" }, 3),
    ev("task_claimed", { task_id: "a", task_type: "probe", worker_id: "w", lease_version: 1, attempt: 1 }, 4), ev("task_claimed", { task_id: "b", task_type: "probe", worker_id: "w", lease_version: 1, attempt: 1 }, 5)];
  assert.deepEqual(relatedAgents(replay(unrelated), "a"), []);
});

test("parent and children are related, in both directions", () => {
  const state = replay(base);
  assert.deepEqual(relatedAgents(state, "probe").map((item) => [item.code, item.relation]), [["R1", "Queued this agent"]]);
  const fromParent = relatedAgents(state, "recon");
  assert.deepEqual(fromParent.map((item) => item.id), ["probe", "probe2"]);
  assert.equal(fromParent[0].relation, "Queued by this agent");
});

test("a validator is tied to the chain it checks and to who found each step", () => {
  const chainTx = 8000;
  const events = [...base,
    ev("tool_executed", { task_id: "probe", role: "specialist", tool: "http_get", target: "www-01", status: "ok", verdict_id: "v", evidence_id: "ev1", output: "" }, 9),
    ev("finding_recorded", { finding_id: "w1", kind: "weakness", title: "Leak", node_id: "n", subject: "www-01", evidence_ids: ["ev1"] }, 10),
    ev("task_enqueued", { task_id: "search", task_type: "chain_search", subject: "" }, 11),
    ev("task_claimed", { task_id: "search", task_type: "chain_search", worker_id: "w1", lease_version: 1, attempt: 1 }, 12),
    ev("task_enqueued", { task_id: "val", task_type: "validate", subject: "chain0123" }, 13, chainTx),
    ev("task_completed", { task_id: "search", task_type: "chain_search", worker_id: "w1", new_findings: 0, new_tasks: 1 }, 14, chainTx),
    ev("chain_proposed", { chain_id: "chain0123456", hops: [{ finding_id: "w1", title: "Leak", node_id: "n", tool: "http_get", target: "www-01", evidence_ids: ["ev1"] }] }, 15, chainTx),
    ev("task_claimed", { task_id: "val", task_type: "validate", worker_id: "w1", lease_version: 1, attempt: 1 }, 16),
  ];
  const state = replay(events);
  const why = whyDispatched(state, "val");
  assert.equal(why.chainId, "chain0123456");
  assert.match(why.text, /Queued when C1 finished, in the same commit that reported chain chain012/);
  const related = relatedAgents(state, "val").map((item) => [item.code, item.relation]);
  assert.deepEqual(related, [["C1", "Queued this agent"], ["S1", "Found step 1 of this chain"]]);
});

test("the agent's shared context is described honestly as a count, not a claimed reading list", () => {
  const context = sharedContext(replay(base), "probe");
  assert.equal(context.findingsAtStart, 1);
  assert.match(context.text, /shared summary/);
  assert.match(context.text, /does not record/);
  assert.equal(sharedContext(replay([start, seed]), "recon"), null);
});

test("the parent's place is where it last stood, so a lineage line has real ends", () => {
  const events = [...base.slice(0, 3), ev("tool_executed", { task_id: "recon", role: "recon", tool: "scan", target: "dmz", status: "ok", verdict_id: "v", evidence_id: "e", output: "" }, 3), ...base.slice(3)];
  assert.equal(parentPlace(replay(events), "probe"), "dmz");
  assert.equal(parentPlace(replay(events), "recon"), null);
});

test("on the real log nearly every task traces to the agent that queued it", () => {
  const events = orderEvents(parseJsonl(fs.readFileSync(new URL("./fixtures/releval-30-19c22f43.jsonl", import.meta.url), "utf8")));
  const state = replay(events);
  const whys = Object.keys(state.tasks).map((id) => whyDispatched(state, id));
  assert.ok(whys.filter((why) => why.kind === "follow-up").length >= whys.length - 1);
  assert.ok(whys.filter((why) => why.finding).length >= 30);
});

test("between a task being queued and its parent's commit landing, nothing false is claimed", () => {
  const partway = replay([start, seed, claimRecon, found, queued]);
  const why = whyDispatched(partway, "probe");
  assert.equal(why.kind, "pending");
  assert.equal(why.parentId, null);
  assert.doesNotMatch(why.text, /run itself/);
});

test("two completions in one transaction credit neither as the parent", () => {
  const second = ev("task_completed", { task_id: "other", task_type: "probe", worker_id: "w1", new_findings: 0, new_tasks: 0 }, 9, TX);
  const state = replay([start, seed, claimRecon, found, queued, queuedOther, doneRecon, second, claimProbe]);
  const why = whyDispatched(state, "probe");
  assert.equal(why.parentId, null);
  assert.equal(why.kind, "unrecorded");
});
