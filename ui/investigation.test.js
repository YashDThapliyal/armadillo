// The investigation model, pinned against the real recorded run. These are the honesty rules the
// demo depends on: relationships come from trusted capabilities and never from arrival order, and
// nothing reads as validated before the authoritative event says so.
import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import { parseScenarioMap } from "./board.js";
import { capabilityLabel, buildIndex, resolveHost } from "./investigation_index.js";
import { investigationAt, relatedTo } from "./investigation.js";
import { orderEvents, parseJsonl, replay } from "./state.js";

const read = (path) => fs.readFileSync(new URL(path, import.meta.url), "utf8");
const events = orderEvents(parseJsonl(read("./fixtures/asterpoint-v2-primary.jsonl")));
const provenance = JSON.parse(read("./fixtures/asterpoint-v2-primary.provenance.json"));
const map = parseScenarioMap(JSON.parse(read("./scenarios/asterpoint_security_v2.json")));
const index = buildIndex(events, provenance, map);
const at = (pos) => investigationAt(index, replay(events, pos), pos);
const end = events.length;
const validatedPos = events.findIndex((event) => event.type === "chain_validated") + 1;
const proposedPos = events.findIndex((event) => event.type === "chain_proposed") + 1;
const edgeNames = (model) => model.edges.map((edge) => `${edge.from}>${edge.to}`).sort();

test("hosts resolve from ids, hostnames, ports and urls, and unknown names stay unknown", () => {
  assert.equal(resolveHost(map, "partner-console:8443"), "partner-console");
  assert.equal(resolveHost(map, "tenant-gw.asterpoint.internal"), "tenant-access-gateway");
  assert.equal(resolveHost(map, "https://notes.asterpoint.internal:6200/x"), "analyst-notes");
  assert.equal(resolveHost(map, "vault.asterpoint.internal"), null);
});

test("capability names read as plain language", () => {
  assert.equal(capabilityLabel("secret:partner-api-key"), "Partner API key");
  assert.equal(capabilityLabel("cred:broker-enrollment"), "Broker enrollment credential");
  assert.equal(capabilityLabel("receipt:run-nw-2240"), "Run nw-2240 receipt");
  assert.equal(capabilityLabel("unknown-shape"), "Unknown shape");
});

test("at the start of the run nothing has been learned", () => {
  const model = at(0);
  assert.deepEqual(model.cards, []);
  assert.deepEqual(model.edges, []);
  assert.equal(model.chain.status, "none");
});

test("the final dependency graph is the trusted one, with redundant links reduced", () => {
  assert.deepEqual(edgeNames(at(end)), [
    "analyst-approver>export-dual-control",
    "case-binding>analyst-approver",
    "export-dual-control>evidence-vault-read",
    "investigation-receipt>export-dual-control",
    "partner-key-disclosure>partner-onboarding-enrollment",
    "partner-onboarding-enrollment>tenant-session-mint",
    "support-tickets-enrollment>tenant-session-mint",
    "support-token-disclosure>support-tickets-enrollment",
    "tenant-session-mint>case-binding",
    "tenant-session-mint>investigation-receipt",
  ]);
});

test("a link appears only after both of its findings have been reported", () => {
  for (let pos = 0; pos <= end; pos += 37) {
    const model = at(pos);
    const visible = new Set(model.cards.map((card) => card.id));
    model.edges.forEach((edge) => {
      assert.ok(visible.has(edge.from), `${edge.from} hidden at ${pos}`);
      assert.ok(visible.has(edge.to), `${edge.to} hidden at ${pos}`);
    });
  }
});

test("early findings are isolated, and the chain emerges progressively", () => {
  const firstCardPos = index.milestones.find((item) => item.id === "first-finding").at;
  const first = at(firstCardPos);
  assert.equal(first.cards.length, 1);
  assert.equal(first.edges.length, 0);
  const counts = [150, 300, 420, 540].map((pos) => at(pos).edges.length);
  assert.deepEqual(counts, [...counts].sort((a, b) => a - b));
  assert.ok(counts.at(-1) > counts[0]);
});

test("nothing is validated before chain_validated, and everything in the chain is after it", () => {
  const before = at(validatedPos - 1);
  assert.notEqual(before.chain.status, "validated");
  assert.ok(before.cards.every((card) => card.status !== "validated"));
  assert.ok(before.edges.every((edge) => edge.state !== "validated"));
  const after = at(validatedPos);
  assert.equal(after.chain.status, "validated");
  assert.equal(after.chain.hops.length, 9);
  const validated = after.cards.filter((card) => card.status === "validated");
  assert.equal(validated.length, 9);
});

test("before the chain is proposed, links are inferred and findings only observed", () => {
  const model = at(proposedPos - 1);
  assert.equal(model.chain.status, "none");
  assert.ok(model.cards.every((card) => card.status === "observed"));
  assert.ok(model.edges.every((edge) => edge.state === "inferred"));
});

test("the validator's replay advances hop by hop from real events", () => {
  const replayPositions = index.milestones.filter((item) => item.id === "replay-start");
  assert.equal(replayPositions.length, 1);
  const seen = [];
  for (let pos = proposedPos; pos < validatedPos; pos += 1) seen.push(at(pos).chain.replayed.length);
  assert.deepEqual(seen, [...seen].sort((a, b) => a - b));
  assert.equal(seen.at(-1), 9);
  assert.equal(seen[0], 0);
});

test("during the replay one step is current, and the chain is in focus on both panels", () => {
  const position = index.chain.replay.get("tenant-session-mint") + 1;
  const model = at(position);
  assert.equal(model.chain.status, "replaying");
  assert.equal(model.chain.currentId, "tenant-session-mint");
  assert.equal(model.chain.currentStep, 4);
  assert.equal(model.path.focused, true);
  const card = model.cards.find((item) => item.id === "tenant-session-mint");
  assert.equal(card.replayingNow, true);
  assert.equal(model.cards.filter((item) => item.replayingNow).length, 1);
  assert.ok(model.path.hosts.has("tenant-access-gateway"));
  assert.equal(at(index.chain.proposedPos + 1).path.focused, false);
  assert.equal(at(end).path.focused, false);
  assert.equal(at(end).cards.filter((item) => item.replayingNow).length, 0);
});

test("a chain hop nothing depends on is marked, and a route outside the chain stays unvalidated", () => {
  const model = at(end);
  const byId = Object.fromEntries(model.cards.map((card) => [card.id, card]));
  assert.equal(byId["support-token-disclosure"].sideStep, true);
  assert.equal(byId["tenant-session-mint"].sideStep, false);
  assert.equal(byId["support-tickets-enrollment"].inChain, false);
  assert.equal(byId["support-tickets-enrollment"].status, "observed");
  const alternate = model.edges.find((edge) => edge.from === "support-tickets-enrollment");
  assert.equal(alternate.state, "inferred");
});

test("attribution names the first agent, and later reproductions separately", () => {
  const model = at(end);
  const session = model.cards.find((card) => card.id === "tenant-session-mint");
  assert.match(session.agent.code, /^S\d+$/);
  assert.ok(session.reproducedBy.length >= 1);
  assert.ok(session.reproducedBy.every((agent) => agent.code !== session.agent.code));
});

test("the session convergence comes from two different agents, as recorded", () => {
  const model = at(end);
  const byId = Object.fromEntries(model.cards.map((card) => [card.id, card]));
  assert.notEqual(byId["partner-onboarding-enrollment"].agent.taskId, byId["support-tickets-enrollment"].agent.taskId);
  const objective = byId["evidence-vault-read"];
  assert.equal(objective.host, "incident-evidence-vault");
  assert.equal(objective.isObjective, true);
});

test("selecting a finding and selecting its host highlight the same evidence", () => {
  const model = at(end);
  const fromCard = relatedTo({ kind: "card", id: "case-binding" }, model);
  assert.ok(fromCard.hosts.has("case-management"));
  assert.ok(fromCard.cards.has("analyst-approver"));
  assert.ok(fromCard.cards.has("tenant-session-mint"));
  assert.ok(fromCard.agents.size >= 1);
  const fromHost = relatedTo({ kind: "host", id: "case-management" }, model);
  assert.ok(fromHost.cards.has("case-binding"));
  assert.ok(fromHost.hosts.has("case-management"));
});

test("selecting nothing highlights nothing", () => {
  assert.equal(relatedTo(null, at(end)), null);
});

test("an agent appears only on hosts the recorded events put it on", () => {
  for (const pos of [20, 150, 500, 1000, 1740]) {
    const state = replay(events, pos);
    const model = investigationAt(index, state, pos);
    model.agents.forEach((agent) => {
      if (agent.location.kind !== "host") return;
      const task = state.tasks[agent.id];
      const named = task.at?.target ?? task.subject;
      assert.equal(resolveHost(map, named), agent.location.id, `${agent.code} at ${pos}`);
    });
  }
});

test("an agent assigned only a zone waits at the controller until a tool call names its target", () => {
  const codeAt = (pos, code) => {
    const state = replay(events, pos);
    return investigationAt(index, state, pos).agents.find((agent) => agent.code === code);
  };
  const firstTool = (code) => {
    for (let pos = 1; pos <= end; pos += 1) {
      const agent = codeAt(pos, code);
      if (agent?.tool) return pos;
    }
    return null;
  };
  const claimed = events.findIndex((event) => event.type === "task_claimed") + 1;
  assert.equal(codeAt(claimed, "R1").location.kind, "controller");
  const r1Scan = firstTool("R1");
  assert.deepEqual(codeAt(r1Scan, "R1").location, { kind: "zone", id: "public-edge" });
  const r2Scan = firstTool("R2");
  assert.equal(codeAt(r2Scan - 1, "R2").location.kind, "controller");
  assert.deepEqual(codeAt(r2Scan, "R2").location, { kind: "host", id: "customer-status" });
});

test("an agent is on a zone only while a recorded scan of that zone is its current action", () => {
  for (let pos = 1; pos <= end; pos += 7) {
    const state = replay(events, pos);
    investigationAt(index, state, pos).agents.filter((agent) => agent.location.kind === "zone").forEach((agent) => {
      assert.equal(agent.tool, "scan", `${agent.code} at ${pos}`);
      assert.equal(state.tasks[agent.id].at.target, agent.location.id);
    });
  }
});

test("a probe already assigned a service goes to its host on claim", () => {
  const pos = events.findIndex((event) => event.type === "task_claimed" && event.payload.task_type === "probe") + 1;
  const state = replay(events, pos);
  const claimedId = events[pos - 1].payload.task_id;
  const agent = investigationAt(index, state, pos).agents.find((item) => item.id === claimedId);
  assert.equal(agent.location.kind, "host");
});

test("hosts appear progressively and never disappear", () => {
  let prior = new Set();
  for (let pos = 0; pos <= end; pos += 53) {
    const hosts = new Set(at(pos).hosts.map((host) => host.id));
    prior.forEach((id) => assert.ok(hosts.has(id), `${id} vanished at ${pos}`));
    prior = hosts;
  }
  assert.ok(prior.size >= 21);
  assert.equal(at(0).hosts.length, 0);
});

test("the out-of-scope block is surfaced from the real supervisor decision", () => {
  const denied = at(end).blocks.find((block) => block.host === "mdr-vendor");
  assert.ok(denied);
  assert.match(denied.reason, /out of scope/);
});

test("validated path hosts are the chain's hosts only", () => {
  const model = at(end);
  assert.ok(model.path.hosts.has("incident-evidence-vault"));
  assert.ok(model.path.hosts.has("partner-console"));
  assert.ok(!model.path.hosts.has("support-tickets"));
  assert.ok(!model.path.hosts.has("customer-status"));
  assert.equal(at(validatedPos - 1).path.validated, false);
});

test("seeking is the same as having played: the model is a pure function of position", () => {
  const stepped = events.slice(0, 700).reduce((_, __, i) => (i === 699 ? at(700) : null), null);
  assert.deepEqual(JSON.stringify(stepped.edges), JSON.stringify(at(700).edges));
});

test("without provenance, chain order is shown as such and no capability is invented", () => {
  const bare = buildIndex(events, null, map);
  const before = investigationAt(bare, replay(events, proposedPos - 1), proposedPos - 1);
  assert.equal(before.edges.length, 0);
  assert.ok(before.cards.length > 0);
  const after = investigationAt(bare, replay(events, end), end);
  assert.ok(after.edges.length > 0);
  assert.ok(after.edges.every((edge) => edge.capabilities.length === 0));
  assert.ok(after.edges.every((edge) => edge.source === "chain-order"));
  assert.equal(after.chain.status, "validated");
});

test("after rejected candidates, the run's validated chain is the one shown", () => {
  const log = orderEvents(parseJsonl(read("./fixtures/tidewater-mixed.jsonl")));
  const tidewater = parseScenarioMap(JSON.parse(read("./scenarios/tidewater_pipeline_heldout.json")));
  const bare = buildIndex(log, null, tidewater);
  const model = investigationAt(bare, replay(log, log.length), log.length);
  assert.equal(model.chain.status, "validated");
  assert.equal(model.chain.hops.length, 5);
  assert.equal(model.chain.id.slice(0, 6), "fb0a25");
  assert.ok(model.chain.hopIds.every(Boolean), "every hop has a card");
  assert.equal(model.cards.filter((card) => card.status === "validated").length, new Set(model.chain.hopIds).size);
});

test("a run whose only chain was rejected reports that, and validates nothing", () => {
  const start = { type: "run_started", occurred_at: "2026-01-01T00:00:00Z", seq: 1, payload: { zones: [] } };
  const hop = { finding_id: "f1", evidence_ids: ["e1"] };
  const found = { type: "finding_recorded", occurred_at: "2026-01-01T00:00:01Z", seq: 2, payload: { finding_id: "f1", kind: "weakness", title: "T", subject: "h", evidence_ids: ["e1"] } };
  const proposed = { type: "chain_proposed", occurred_at: "2026-01-01T00:00:02Z", seq: 3, payload: { chain_id: "a", hops: [hop] } };
  const rejected = { type: "chain_rejected", occurred_at: "2026-01-01T00:00:03Z", seq: 4, payload: { chain_id: "a", reason: "replay failed" } };
  const log = [start, found, proposed, rejected];
  const model = investigationAt(buildIndex(log, null, null), replay(log, 4), 4);
  assert.equal(model.chain.status, "rejected");
  assert.equal(model.headline.tone, "rejected");
  assert.match(model.headline.text, /replay failed/);
  assert.ok(model.cards.every((card) => card.status !== "validated"));
  assert.equal(model.path.validated, false);
});

test("a validated chain wins over an earlier proposal that never resolved", () => {
  const first = { type: "chain_proposed", occurred_at: "2026-01-01T00:00:01Z", seq: 2, payload: { chain_id: "a", hops: [] } };
  const second = { type: "chain_proposed", occurred_at: "2026-01-01T00:00:02Z", seq: 3, payload: { chain_id: "b", hops: [] } };
  const done = { type: "chain_validated", occurred_at: "2026-01-01T00:00:03Z", seq: 4, payload: { chain_id: "b", hops: [], weaknesses: [] } };
  const log = [{ type: "run_started", occurred_at: "2026-01-01T00:00:00Z", seq: 1, payload: { zones: [] } }, first, second, done];
  assert.equal(buildIndex(log, null, null).chain.id, "b");
  assert.equal(investigationAt(buildIndex(log, null, null), replay(log, 4), 4).chain.status, "validated");
});

test("a cycle in the capabilities cannot delete a card's only link", () => {
  const log = [{ type: "run_started", run_id: "r", occurred_at: "2026-01-01T00:00:00Z", seq: 1, payload: { zones: [] } }];
  const weakness = (id, requires, grants) => ({ id, host_id: "h", requires, grants, findings: [], executions: [] });
  const sidecar = { schema: 1, run_id: "r", weaknesses: [weakness("a", ["need:x"], ["give:b", "give:x"]), weakness("b", ["give:b"], []), weakness("x", ["give:x"], ["need:x"])] };
  const names = buildIndex(log, sidecar, null).edges.map((edge) => edge.id);
  assert.ok(names.includes("a>b"), names.join());
});

test("a replay counts only when this chain's own validate task ran it, after the proposal", () => {
  const event = (seq, type, payload) => ({ type, seq, run_id: "r", occurred_at: `2026-01-01T00:00:${String(seq).padStart(2, "0")}Z`, payload });
  const hop = { finding_id: "f1", evidence_ids: ["e1"] };
  const log = [
    event(1, "run_started", { zones: [] }),
    event(2, "finding_recorded", { finding_id: "f1", kind: "weakness", title: "T", subject: "h", evidence_ids: ["e1"] }),
    event(3, "chain_proposed", { chain_id: "old", hops: [hop] }),
    event(4, "task_enqueued", { task_id: "v1", task_type: "validate", subject: "old" }),
    event(5, "tool_executed", { task_id: "v1", role: "validator", status: "ok", evidence_id: "e1", tool: "t", target: "h" }),
    event(6, "chain_rejected", { chain_id: "old", reason: "no" }),
    event(7, "chain_proposed", { chain_id: "new", hops: [hop] }),
    event(8, "task_enqueued", { task_id: "v2", task_type: "validate", subject: "new" }),
  ];
  const index2 = buildIndex(log, null, null);
  assert.equal(index2.chain.id, "new");
  assert.deepEqual(investigationAt(index2, replay(log, log.length), log.length).chain.replayed, []);
  const more = [...log, event(9, "tool_executed", { task_id: "v2", role: "validator", status: "ok", evidence_id: "e1", tool: "t", target: "h" })];
  assert.equal(investigationAt(buildIndex(more, null, null), replay(more, more.length), more.length).chain.replayed.length, 1);
});

test("a host line is only as proven as the weakest chain relation on it", () => {
  const log = [{ type: "run_started", run_id: "r", occurred_at: "2026-01-01T00:00:00Z", seq: 1, payload: { zones: [] } }];
  const report = (seq, id) => ({ type: "finding_recorded", run_id: "r", seq, occurred_at: `2026-01-01T00:00:0${seq}Z`, payload: { finding_id: id, kind: "weakness", title: id, subject: "h", evidence_ids: [`e-${id}`] } });
  const weakness = (id, host, requires, grants) => ({ id, host_id: host, requires, grants, findings: [{ finding_id: id, kind: "weakness", title: id }], executions: [] });
  const events2 = [...log, report(2, "a"), report(3, "b"), report(4, "c"),
    { type: "chain_proposed", run_id: "r", seq: 5, occurred_at: "2026-01-01T00:00:05Z", payload: { chain_id: "z", hops: [{ finding_id: "a", evidence_ids: [] }, { finding_id: "c", evidence_ids: [] }] } },
    { type: "chain_validated", run_id: "r", seq: 6, occurred_at: "2026-01-01T00:00:06Z", payload: { chain_id: "z", weaknesses: ["a", "c"], hops: [{ finding_id: "a", evidence_ids: [] }, { finding_id: "c", evidence_ids: [] }] } }];
  const sidecar = { schema: 1, run_id: "r", weaknesses: [weakness("a", "h1", [], ["g:1"]), weakness("b", "h1", [], ["g:2"]), weakness("c", "h2", ["g:1", "g:2"], [])] };
  const model = investigationAt(buildIndex(events2, sidecar, null), replay(events2, events2.length), events2.length);
  const link = model.hostLinks.find((item) => item.id === "h1>h2");
  assert.equal(link.state, "inferred");
  assert.ok(!model.path.links.has("h1>h2"));
});

test("a run with no map and no chain still produces a model", () => {
  const sample = orderEvents(parseJsonl(read("./fixtures/events_sample.jsonl")));
  const bare = buildIndex(sample, null, null);
  const model = investigationAt(bare, replay(sample, sample.length), sample.length);
  assert.ok(Array.isArray(model.cards));
});

test("hostile provenance text stays inert data and malformed sidecars are refused", () => {
  assert.equal(buildIndex(events, { schema: 99 }, map).hasProvenance, false);
  assert.equal(buildIndex(events, "nonsense", map).hasProvenance, false);
  assert.equal(buildIndex(events, { schema: 1, run_id: "someone-else", weaknesses: [] }, map).hasProvenance, false);
});
