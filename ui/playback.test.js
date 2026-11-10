import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import { parseScenarioMap } from "./board.js";
import { buildIndex } from "./investigation_index.js";
import { investigationAt } from "./investigation.js";
import { layoutEvidence, layoutNetwork, placeAgents } from "./layouts.js";
import { captionAt, clockAt, directedPace, isSafeSource } from "./playback.js";
import { orderEvents, parseJsonl, reduce, replay } from "./state.js";

const read = (path) => fs.readFileSync(new URL(path, import.meta.url), "utf8");
const events = orderEvents(parseJsonl(read("./fixtures/asterpoint-v2-primary.jsonl")));
const provenance = JSON.parse(read("./fixtures/asterpoint-v2-primary.provenance.json"));
const map = parseScenarioMap(JSON.parse(read("./scenarios/asterpoint_security_v2.json")));
const index = buildIndex(events, provenance, map);

const pace = directedPace(events, index);
const paceAtClock = (clock) => pace.modes[events.findIndex((event, i) => clockAt(events, i + 1) >= clock)];

test("the directed replay fits a narrated demo and keeps every event in order", () => {
  assert.equal(pace.delays.length, events.length);
  assert.equal(pace.modes.length, events.length);
  assert.ok(pace.delays.every((delay) => delay > 0));
  const seconds = pace.delays.reduce((a, b) => a + b, 0) / 1000;
  assert.ok(seconds > 70 && seconds < 150, `takes ${seconds}s`);
});

test("the moments worth watching are slow and the routine work is fast", () => {
  ["00:06", "00:30", "00:43", "02:00", "03:55", "04:00", "07:50", "08:10"].forEach((clock) => assert.equal(paceAtClock(clock), "observe", clock));
  ["05:30", "06:00", "07:00"].forEach((clock) => assert.equal(paceAtClock(clock), "work", clock));
});

test("routine work runs at four times the observed rate", () => {
  const raw = (i) => Math.max(0, (Date.parse(events[i + 1].occurred_at) - Date.parse(events[i].occurred_at)) / 1000);
  const quiet = events.findIndex((event, i) => i > 1000 && pace.modes[i] === "work" && raw(i) > 1 && raw(i) < 1.5);
  assert.ok(quiet > 0);
  assert.ok(Math.abs(pace.delays[quiet] - Math.min(120, raw(quiet) * 60) / 4) < 1);
});

test("the replay never stalls: no wait is long, and only the verdict comes close", () => {
  const verdict = index.chain.validatedPos;
  pace.delays.forEach((delay, pos) => {
    if (pos !== verdict) assert.ok(delay <= 1450, `${delay}ms at ${pos}`);
  });
  assert.ok(pace.delays[verdict] <= 1700);
});

test("the speed changes only a few times in a whole run", () => {
  const changes = pace.modes.filter((mode, pos) => pos > 0 && mode !== pace.modes[pos - 1]).length;
  assert.ok(changes <= 3, `${changes} changes`);
});

test("the long stretch after the swarm is done exploring is mostly skimmed", () => {
  const from = events.findIndex((event, i) => clockAt(events, i + 1) >= "05:30");
  const to = index.chain.proposedPos;
  const seconds = pace.delays.slice(from, to).reduce((a, b) => a + b, 0) / 1000;
  assert.ok(seconds < 20, `05:30 to the proposal takes ${seconds}s`);
});

test("every validator step, the proposal and the verdict are held long enough to explain", () => {
  [...index.chain.replay.values()].forEach((pos) => assert.ok(pace.delays[pos] >= 1300, `step at ${pos}: ${pace.delays[pos]}`));
  assert.ok(pace.delays[index.chain.proposedPos] >= 900);
  assert.ok(pace.delays[index.chain.validatedPos] >= 1500);
});

test("the out-of-scope block is held, and each finding gets time to land", () => {
  const block = index.blocks.find((item) => item.host === "mdr-vendor");
  assert.ok(pace.delays[block.pos] >= 700);
  index.cards.forEach((card) => assert.ok(pace.delays[card.pos] >= 250, card.code));
});

test("the validator's walk is told step by step, in plain terms", () => {
  const stepPositions = [...index.chain.replay.entries()].sort((a, b) => a[1] - b[1]);
  stepPositions.forEach(([id, position], step) => {
    const text = captionAt(events, replay(events, position + 1), map, index, position + 1).text;
    assert.match(text, new RegExp(`^Step ${step + 1} of 9:`), id);
  });
  const side = index.chain.replay.get("support-token-disclosure") + 1;
  assert.match(captionAt(events, replay(events, side), map, index, side).text, /later steps don't need/);
  const first = index.chain.replay.get("partner-key-disclosure") + 1;
  assert.match(captionAt(events, replay(events, first), map, index, first).text, /Partner API key/);
  const last = index.chain.replay.get("evidence-vault-read") + 1;
  assert.match(captionAt(events, replay(events, last), map, index, last).text, /This is the objective/);
  const start = events.findIndex((event) => event.type === "task_claimed" && event.payload.task_type === "validate") + 1;
  assert.match(captionAt(events, replay(events, start), map, index, start).text, /starts over/);
});

test("milestones are in order and include each of the demo's moments", () => {
  const ids = index.milestones.map((item) => item.id);
  assert.deepEqual(ids, ["dispatch", "first-finding", "scope-block", "first-link", "convergence", "dual-control", "objective", "network-sweep", "proposed", "replay-start", "validated"]);
  const ats = index.milestones.map((item) => item.at);
  assert.deepEqual(ats, [...ats].sort((a, b) => a - b));
});

test("the clock is the recorded one", () => {
  assert.equal(clockAt(events, 0), "00:00");
  assert.equal(clockAt(events, events.length), "08:17");
});

test("seeking and stepping reach the same state", () => {
  const stepped = events.slice(0, 700).reduce(reduce, replay([], 0));
  const sought = replay(events, 700);
  const strip = (model) => JSON.stringify([model.cards, model.edges, model.hosts, model.agents]);
  assert.equal(strip(investigationAt(index, stepped, 700)), strip(investigationAt(index, sought, 700)));
});

test("captions describe real events and do not claim validation early", () => {
  const validated = index.milestones.find((item) => item.id === "validated").at;
  assert.equal(captionAt(events, replay(events, 0), map, index, 0), null);
  const before = captionAt(events, replay(events, validated - 1), map, index, validated - 1);
  assert.doesNotMatch(before.text, /confirmed/);
  assert.match(captionAt(events, replay(events, validated), map, index, validated).text, /confirmed all 9 steps/);
  const blockPos = index.blocks.find((block) => block.host === "mdr-vendor").pos + 1;
  assert.match(captionAt(events, replay(events, blockPos), map, index, blockPos).text, /blocked/i);
});

test("a caption about another candidate never contradicts the chain on screen", () => {
  const log = orderEvents(parseJsonl(read("./fixtures/tidewater-mixed.jsonl")));
  const tidewater = parseScenarioMap(JSON.parse(read("./scenarios/tidewater_pipeline_heldout.json")));
  const bare = buildIndex(log, null, tidewater);
  const text = captionAt(log, replay(log, log.length), tidewater, bare, log.length).text;
  assert.doesNotMatch(text, /rejected the chain/);
});

test("captions tell the scout story in the recorded order", () => {
  const textAt = (pos) => captionAt(events, replay(events, pos), map, index, pos).text;
  const position = (match) => events.findIndex(match) + 1;
  const claim = position((event) => event.type === "task_claimed");
  assert.match(textAt(claim), /assigns R1 to Public Edge/);
  const scan = position((event) => event.type === "tool_executed");
  assert.match(textAt(scan), /R1 is sweeping the Public Edge zone/);
  const done = position((event) => event.type === "task_completed");
  assert.match(textAt(done), /R1 reported 4 hosts in Public Edge/);
});

test("a zone sweep is held long enough to see, without reordering anything", () => {
  const scan = events.findIndex((event) => event.type === "tool_executed");
  assert.equal(events[scan].payload.target, "public-edge");
  assert.ok(pace.delays[scan] >= 800, `${pace.delays[scan]}ms`);
});

test("the network layout is stable, inside its bounds, and has no overlapping hosts", () => {
  const layout = layoutNetwork(map, { width: 860, height: 780 });
  assert.deepEqual(layout, layoutNetwork(map, { width: 860, height: 780 }));
  const hosts = Object.values(layout.hosts);
  assert.equal(hosts.length, map.hosts.length);
  hosts.forEach((host) => {
    assert.ok(host.x >= 0 && host.x + host.w <= layout.width, `${host.id} x`);
    assert.ok(host.y + host.h <= layout.height, `${host.id} y`);
  });
  for (let i = 0; i < hosts.length; i += 1) {
    for (let j = i + 1; j < hosts.length; j += 1) {
      const [a, b] = [hosts[i], hosts[j]];
      const apart = a.x + a.w <= b.x || b.x + b.w <= a.x || a.y + a.h <= b.y || b.y + b.h <= a.y;
      assert.ok(apart, `${a.id} overlaps ${b.id}`);
    }
  }
  const zoneOf = Object.fromEntries(layout.zones.map((zone) => [zone.name, zone]));
  hosts.forEach((host) => {
    const zone = zoneOf[host.zone];
    assert.ok(host.y >= zone.y && host.y + host.h <= zone.y + zone.h, `${host.id} leaves its zone`);
  });
});

test("agents stay in their slots as others come and go", () => {
  const layout = layoutNetwork(map, { width: 860, height: 780 });
  const agent = (id, code) => ({ id, code, location: { kind: "host", id: "partner-console" } });
  const one = placeAgents([agent("a", "S1")], layout).get("a");
  const two = placeAgents([agent("a", "S1"), agent("b", "S9")], layout).get("a");
  assert.deepEqual(one, two);
});

test("the evidence layout reserves places from the whole run and reads as a directed graph", () => {
  const { positions, height } = layoutEvidence(index.cards, index.edges, { width: 560, height: 720 });
  const y = (id) => positions[id].y;
  index.edges.forEach((edge) => assert.ok(y(edge.from) < y(edge.to), `${edge.id} points upward`));
  assert.ok(height <= 720, `graph is ${height} tall`);
  const x = (id) => positions[id].x + positions[id].w / 2;
  assert.equal(y("partner-key-disclosure"), y("support-token-disclosure"));
  assert.ok(Math.abs(x("tenant-session-mint") - 280) < 2, "routes converge on the centre");
  assert.ok(Math.abs(x("export-dual-control") - 280) < 2, "threads converge on the centre");
  assert.ok(x("analyst-approver") !== x("investigation-receipt"));
  Object.values(positions).forEach((box) => {
    assert.ok(box.x >= 0 && box.x + box.w <= 560);
  });
});

test("only a local fixture path can be loaded as a run", () => {
  ["fixtures/run.jsonl", "fixtures/a-b_c.jsonl", "run.jsonl"].forEach((path) => assert.ok(isSafeSource(path), path));
  ["//evil.example/run.jsonl", "https://evil.example/run.jsonl", "/etc/run.jsonl", "../run.jsonl", "fixtures/../../run.jsonl", "fixtures/run.txt"].forEach((path) => assert.ok(!isSafeSource(path), path));
});
