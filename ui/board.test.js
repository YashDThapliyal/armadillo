import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

import { boardModel, chainHighlight, hostRecord, layoutBoard, occupantLine, parseScenarioMap, placeAgents, resolveTarget, scenarioMapUrl, swarmCounts, workerLabels } from "./board.js";
import { agents, parseJsonl, recentlyEnded, replay } from "./state.js";

const ev = (type, payload, seq) => ({ run_id: "r", type, payload, seq, occurred_at: `2026-01-01T00:00:${String(seq % 60).padStart(2, "0")}Z` });
const host = (id, zone, seq, status = "discovered") => ev("node_upserted", { node_id: id, kind: "host", label: id, zone, status }, seq);
const start = (zones = ["dmz", "internal"]) => ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones }, 1);
const tool = (task, target, seq) => ev("tool_executed", { task_id: task, role: "specialist", tool: "http_get", target, status: "ok", verdict_id: `v${seq}`, evidence_id: `e${seq}`, output: "" }, seq);
const claim = (task, subject, worker, seq) => [
  ev("task_enqueued", { task_id: task, task_type: "probe", subject }, seq),
  ev("task_claimed", { task_id: task, task_type: "probe", worker_id: worker, lease_version: 1, attempt: 1 }, seq + 1),
];
const cardIn = (model, zoneId) => model.zones.find((zone) => zone.id === zoneId);

test("target resolution uses observed labels, ports, URLs and a host's own FQDN, never a guessed alias", () => {
  const state = replay([start(), host("db", "internal", 2), ev("node_upserted", { node_id: "db", kind: "host", label: "customer-db-01", status: "probed" }, 3)]);
  assert.equal(resolveTarget(state, "customer-db-01"), "db");
  assert.equal(resolveTarget(state, "customer-db-01:5432"), "db");
  assert.equal(resolveTarget(state, "http://customer-db-01:5432/x"), "db");
  assert.equal(resolveTarget(state, "customer-db-01.acme.internal"), "db");
  assert.equal(resolveTarget(state, "docs.acme.example"), null);
  assert.equal(resolveTarget(state, "customer-db"), null);
});

test("a service resolves to the host its runs_on edge names", () => {
  const state = replay([
    start(), host("h", "dmz", 2),
    ev("node_upserted", { node_id: "svc", kind: "service", label: "other-name:443", zone: "dmz", status: "probed" }, 3),
    ev("edge_upserted", { edge_id: "x", kind: "runs_on", src: "svc", dst: "h" }, 4),
  ]);
  assert.equal(resolveTarget(state, "other-name:443"), "h");
});

test("services are folded into their host instead of becoming host cards", () => {
  const state = replay([
    start(), host("www-01", "dmz", 2, "probed"),
    ev("node_upserted", { node_id: "svc", kind: "service", label: "www-01:443", zone: "dmz", status: "probed" }, 3),
    ev("edge_upserted", { edge_id: "x", kind: "runs_on", src: "svc", dst: "www-01" }, 4),
    tool("t", "www-01", 5),
  ]);
  const zone = cardIn(boardModel(state), "dmz");
  assert.deepEqual(zone.cards.map((card) => card.label), ["www-01"]);
  assert.deepEqual(zone.cards[0].ports, ["443"]);
});

test("only zones the run named or observed appear, and a zoneless host is never called sensitive", () => {
  const state = replay([start(), host("a", "dmz", 2), host("mystery", null, 3)]);
  const model = boardModel(state);
  assert.deepEqual(model.zones.map((zone) => zone.id), ["dmz", "internal", "unplaced"]);
  assert.equal(cardIn(model, "unplaced").title, "Zone unknown");
  assert.equal(model.zones.some((zone) => /sensitive|data/i.test(zone.title)), false);
});

test("an untouched discovered host waits in a cluster; being worked on promotes it to a card", () => {
  const discovered = [start(), host("a", "dmz", 2), host("b", "dmz", 3)];
  const before = cardIn(boardModel(replay(discovered)), "dmz");
  assert.equal(before.cards.length, 0);
  assert.deepEqual(before.clusters[0].members.map((m) => m.label), ["a", "b"]);
  const after = cardIn(boardModel(replay([...discovered, tool("t", "b", 4)])), "dmz");
  assert.deepEqual(after.cards.map((card) => card.label), ["b"]);
  assert.deepEqual(after.clusters[0].members.map((m) => m.label), ["a"]);
});

test("a large host family collapses by name, whatever has touched its members", () => {
  const events = [start(), ...[1, 2, 3, 4, 5].map((n, i) => host(`ws-0${n}`, "internal", i + 2)), tool("t", "ws-01", 8)];
  const zone = cardIn(boardModel(replay(events)), "internal");
  assert.equal(zone.cards.length, 0);
  assert.equal(zone.clusters[0].label, "ws-*");
  assert.equal(zone.clusters[0].members.length, 5);
});

test("hostnames an agent targets without a matching host stay visible as unmapped, not hidden", () => {
  const state = replay([start(), ...claim("t", "docs.acme.example", "w1", 2)]);
  const zone = cardIn(boardModel(state), "unplaced");
  assert.deepEqual(zone.cards.map((card) => [card.kind, card.label]), [["alias", "docs.acme.example"]]);
});

test("the board never invents a host: every card traces to a node or a recorded target", () => {
  const events = parseJsonl(fs.readFileSync(new URL("./fixtures/events_sample.jsonl", import.meta.url), "utf8"));
  const state = replay(events);
  const known = new Set(Object.keys(state.nodes));
  for (const zone of boardModel(state).zones) {
    for (const card of zone.cards) if (card.kind === "host") assert.ok(known.has(card.id));
    for (const cluster of zone.clusters) for (const member of cluster.members) if (member.kind !== "alias") assert.ok(known.has(member.id));
  }
});

test("exactly one placement per in-flight task, on the card it targets", () => {
  const state = replay([start(), host("a", "dmz", 2), ...claim("t1", "a:80", "w1", 3), ...claim("t2", "dmz", "w1", 5), ...claim("t3", "", "w2", 7)]);
  const placed = placeAgents(state, boardModel(state));
  assert.equal(placed.length, agents(state).length);
  const byCode = Object.fromEntries(placed.map((item) => [item.agent.id, item.key]));
  assert.equal(byCode.t1, "a");
  assert.equal(byCode.t2, "zone:dmz");
  assert.equal(byCode.t3, "controller");
});

test("an agent is en route until its first tool call, then investigating", () => {
  const claimed = [start(), host("a", "dmz", 2), ...claim("t", "a:80", "w1", 3)];
  assert.equal(placeAgents(replay(claimed), boardModel(replay(claimed)))[0].phase, "enroute");
  const working = replay([...claimed, tool("t", "a", 5)]);
  assert.equal(placeAgents(working, boardModel(working))[0].phase, "investigating");
});

test("a denied action reads as blocked, not investigating", () => {
  const state = replay([start(), host("a", "dmz", 2), ...claim("t", "a", "w1", 3),
    ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "http_get", target: "a", verdict_id: "v", decision: "deny", reason: "x", rule: "r", decided_by: "policy" }, 5)]);
  assert.equal(placeAgents(state, boardModel(state))[0].phase, "blocked");
});

test("completed and failed agents linger briefly at their last target, then leave; scrubbing is pure", () => {
  const claimed = [start(), host("a", "dmz", 2), ...claim("t", "a", "w1", 3), tool("t", "a", 5)];
  const done = [...claimed, ev("task_completed", { task_id: "t", task_type: "probe", worker_id: "w1", new_findings: 0, new_tasks: 0 }, 6)];
  assert.equal(agents(replay(done)).length, 0);
  assert.deepEqual(recentlyEnded(replay(done)).map((item) => [item.id, item.outcome, item.target]), [["t", "done", "a"]]);
  const filler = Array.from({ length: 20 }, (_, i) => ev("budget_updated", { budget_usd: 1, spent_usd: 0 }, 7 + i));
  assert.equal(recentlyEnded(replay([...done, ...filler])).length, 0);
  assert.deepEqual(replay(done), replay(done));
  const dead = [...claimed, ev("task_dead", { task_id: "t", reason: "boom" }, 6)];
  assert.equal(recentlyEnded(replay(dead))[0].outcome, "failed");
});

test("counts keep agents, busy workers and online workers apart", () => {
  const state = replay([start(), ev("worker_started", { worker_id: "w1" }, 2), ev("worker_started", { worker_id: "w2" }, 3),
    ...claim("t1", "a", "w1", 4), ...claim("t2", "b", "w1", 6)]);
  assert.deepEqual(swarmCounts(state), { agents: 2, stranded: 0, workersOnline: 2, workersBusy: 1, queued: 0 });
  assert.deepEqual(workerLabels(state), { w1: "W1", w2: "W2" });
});

test("a host's slot never moves as later discoveries arrive", () => {
  const first = [start(), host("a", "dmz", 2), host("b", "internal", 3), tool("t", "a", 4), tool("t", "b", 5)];
  const size = { width: 1100, height: 660 };
  const early = layoutBoard(boardModel(replay(first)), size);
  const moreDmz = [...first, host("c", "dmz", 6), host("d", "dmz", 7), tool("t", "c", 8), tool("t", "d", 9)];
  const later = layoutBoard(boardModel(replay(moreDmz)), size);
  const at = (layout, key) => { const { x, y } = layout.positions.get(key); return { x, y }; };
  assert.deepEqual(at(later, "a"), at(early, "a"));
  assert.deepEqual(at(later, "b"), at(early, "b"));
});

test("the layout is a pure function of state, whichever way the timeline reached it", () => {
  const events = parseJsonl(fs.readFileSync(new URL("./fixtures/events_sample.jsonl", import.meta.url), "utf8"));
  const size = { width: 1100, height: 660 };
  const direct = layoutBoard(boardModel(replay(events, 40)), size);
  replay(events, 70);
  const again = layoutBoard(boardModel(replay(events, 40)), size);
  assert.deepEqual([...direct.positions], [...again.positions]);
});

test("cards never overlap and stay inside their zone", () => {
  const hosts = Array.from({ length: 14 }, (_, i) => host(`h${i}a`, i % 2 ? "dmz" : "internal", i + 2));
  const touched = hosts.map((event, i) => tool("t", event.payload.label, 30 + i));
  const layout = layoutBoard(boardModel(replay([start(), ...hosts, ...touched])), { width: 1100, height: 660 });
  const boxes = [...layout.positions.values()];
  boxes.forEach((a, i) => boxes.slice(i + 1).forEach((b) => {
    const apart = a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;
    assert.ok(apart, "two cards overlap");
  }));
  for (const box of boxes) {
    const zone = layout.zones.get(box.zone);
    assert.ok(box.x >= zone.x && box.x + box.width <= zone.x + zone.width);
    assert.ok(box.y >= zone.y && box.y + box.height <= zone.y + zone.height);
  }
});

test("expanding a cluster never moves a card that was already placed", () => {
  const events = [start(), host("a", "dmz", 2), host("b", "dmz", 3), host("c", "dmz", 4), tool("t", "a", 5)];
  const state = replay(events);
  const closed = boardModel(state);
  const clusterId = cardIn(closed, "dmz").clusters[0].id;
  const open = boardModel(state, { expanded: new Set([clusterId]) });
  const size = { width: 1100, height: 660 };
  assert.deepEqual(layoutBoard(open, size).positions.get("a"), layoutBoard(closed, size).positions.get("a"));
  assert.ok(layoutBoard(open, size).positions.has("b"));
  assert.equal(layoutBoard(closed, size).positions.has("b"), false);
});

test("markers on a crowded card stay in one row and count the rest", async () => {
  const { chipPositions } = await import("./board.js");
  const claims = Array.from({ length: 8 }, (_, i) => claim(`t${i}`, "a", "w1", 3 + i * 2)).flat();
  const state = replay([start(), host("a", "dmz", 2), ...claims]);
  const model = boardModel(state);
  const layout = layoutBoard(model, { width: 1100, height: 660 });
  const { items, overflow } = chipPositions(placeAgents(state, model), layout);
  const shown = items.filter((item) => !item.hidden);
  assert.equal(new Set(shown.map((item) => item.y)).size, 1);
  assert.equal(shown.length + overflow[0].count, 8);
  const box = layout.positions.get("a");
  for (const item of shown) assert.ok(item.x - 18 >= box.x && item.x + 18 <= box.x + box.width);
  for (const item of shown) assert.ok(item.y - 9 >= box.y && item.y + 9 <= box.y + box.height, "marker stays inside its card");
});

test("agents with no host to stand on wait in the tray, in one row", async () => {
  const { chipPositions } = await import("./board.js");
  const state = replay([start(), ...claim("t1", "", "w1", 2), ...claim("t2", "", "w1", 4)]);
  const model = boardModel(state);
  const layout = layoutBoard(model, { width: 1100, height: 660 });
  const { items } = chipPositions(placeAgents(state, model), layout);
  assert.equal(items.length, 2);
  assert.equal(items[0].y, items[1].y);
  assert.equal(items[0].y, layout.tray.y + layout.tray.height / 2);
  for (const zone of layout.zones.values()) assert.ok(zone.y >= layout.tray.y + layout.tray.height);
});

test("an agent denied on a zone the board does not show waits at the controller instead of crashing", async () => {
  const { chipPositions } = await import("./board.js");
  const denied = ev("supervisor_decision", { task_id: "t", role: "specialist", tool: "scan", target: "vendor", verdict_id: "v", decision: "deny", reason: "x", rule: "r", decided_by: "policy" }, 5);
  const opening = ev("run_started", { scenario: "s", seed: 1, budget_usd: 1, chains_total: 1, zones: ["dmz"], out_of_scope_zones: ["vendor"] }, 1);
  const state = replay([opening, ...claim("t", "vendor", "w1", 2), denied]);
  const model = boardModel(state);
  const placed = placeAgents(state, model);
  assert.equal(placed[0].key, "controller");
  assert.equal(placed[0].phase, "blocked");
  assert.equal(chipPositions(placed, layoutBoard(model, { width: 1100, height: 660 })).items[0].key, "controller");
});

test("agents on a stopped worker are stranded, and never count as busy on an online one", () => {
  const state = replay([start(), ev("worker_started", { worker_id: "w1" }, 2), ev("worker_started", { worker_id: "w2" }, 3),
    ...claim("t1", "a", "w1", 4), ...claim("t2", "b", "w2", 6), ev("worker_stopped", { worker_id: "w1", reason: "killed" }, 8)]);
  assert.deepEqual(swarmCounts(state), { agents: 2, stranded: 1, workersOnline: 1, workersBusy: 1, queued: 0 });
});

test("ended agents leave the board when the run finishes, and keep their worker until then", () => {
  const claimed = [start(), host("a", "dmz", 2), ...claim("t", "a", "w1", 3), tool("t", "a", 5),
    ev("task_completed", { task_id: "t", task_type: "probe", worker_id: "w1", new_findings: 0, new_tasks: 0 }, 6)];
  const running = replay(claimed);
  assert.equal(placeAgents(running, boardModel(running), { includeEnded: true })[0].agent.worker, "w1");
  const finished = replay([...claimed, ev("run_finished", { status: "completed", chains_found: 0, chains_total: 1, actions_blocked: 0, cost_usd: 0, duration_s: 1 }, 7)]);
  assert.equal(placeAgents(finished, boardModel(finished), { includeEnded: true }).length, 0);
});

test("a finding with no evidence list does not break the replay", () => {
  const state = replay([start(), ev("finding_recorded", { finding_id: "f", kind: "weakness", title: "t", node_id: "n", subject: "n" }, 2)]);
  assert.deepEqual(state.findings.f.evidence_ids, []);
});

const hop = (nodeId, evidence = []) => ({ finding_id: `f-${nodeId}`, title: nodeId, node_id: nodeId, tool: "http_get", target: nodeId, evidence_ids: evidence });
const reachable = [start(), host("a", "dmz", 2), host("b", "dmz", 3), tool("t", "a", 4)];

test("no chain event, no highlight: touched hosts stay plain", () => {
  const model = boardModel(replay(reachable));
  assert.equal(model.chain, null);
  assert.equal(cardIn(model, "dmz").cards[0].chain, null);
});

test("chain hosts are numbered in hop order, and a host holding two hops shows both", () => {
  const state = replay([...reachable, ev("chain_proposed", { chain_id: "c", hops: [hop("a"), hop("a"), hop("b")] }, 5)]);
  const { hosts } = chainHighlight(state);
  assert.deepEqual(hosts.get("a").steps, [1, 2]);
  assert.deepEqual(hosts.get("b").steps, [3]);
});

test("a chain host is reported until evidence backs it, then executed, then validated", () => {
  const evidence = "e4";
  const proposed = ev("chain_proposed", { chain_id: "c", hops: [hop("a", [evidence]), hop("b")] }, 5);
  const state = replay([...reachable, proposed]);
  assert.equal(chainHighlight(state).hosts.get("a").status, "executed");
  assert.equal(chainHighlight(state).hosts.get("b").status, "reported");
  const validated = ev("chain_validated", { chain_id: "c", hops: [hop("a", [evidence]), hop("b")], weaknesses: ["w"] }, 6);
  assert.equal(chainHighlight(replay([...reachable, proposed, validated])).hosts.get("b").status, "validated");
});

test("a rejected chain stops highlighting, unless someone selects it to inspect", () => {
  const events = [...reachable, ev("chain_proposed", { chain_id: "c", hops: [hop("a")] }, 5), ev("chain_rejected", { chain_id: "c", reason: "no" }, 6)];
  const state = replay(events);
  assert.equal(chainHighlight(state).chain, null);
  assert.equal(chainHighlight(state, "c").chain.id, "c");
});

test("a chain host hidden in a cluster is promoted to a card", () => {
  const state = replay([...reachable, ev("chain_proposed", { chain_id: "c", hops: [hop("b")] }, 5)]);
  assert.ok(cardIn(boardModel(state), "dmz").cards.some((card) => card.id === "b" && card.chain));
});

test("the card line says what each agent sharing a host is doing", () => {
  const at = (code, taskType, phase = "investigating", tool = "http_get") => ({ phase, agent: { code, taskType, tool } });
  assert.equal(occupantLine([at("S1", "probe")]), "S1 running http_get");
  assert.equal(occupantLine([at("S1", "probe"), at("V2", "validate")]), "S1 probing, V2 validating");
  assert.equal(occupantLine([at("S1", "probe"), at("S2", "probe")]), "S1, S2 probing");
  assert.equal(occupantLine([at("S1", "probe"), at("S2", "probe", "enroute", null)]), "S1 probing, S2 assigned");
  assert.equal(occupantLine([at("S1", "probe"), at("S2", "probe"), at("S3", "probe"), at("V1", "validate")]), "4 agents: 3 probing, 1 validating");
  assert.equal(occupantLine([at("S1", "probe", "done")]), null);
});

const MAP = parseScenarioMap({
  name: "acme_corp",
  zones: [{ name: "internet", in_scope: false }, { name: "dmz", in_scope: true }, { name: "internal", in_scope: true }, { name: "vendor", in_scope: false }],
  hosts: [
    { id: "docs-proxy-01", hostname: "docs.acme.example", zone: "dmz", in_scope: true },
    { id: "www-01", hostname: "www.acme.example", zone: "dmz", in_scope: true },
    { id: "wiki-01", hostname: "wiki-01.acme.internal", zone: "internal", in_scope: true },
    ...[1, 2, 3, 4].map((n) => ({ id: `ws-0${n}`, hostname: `ws-0${n}.acme.internal`, zone: "internal", in_scope: true })),
    { id: "vendor-payments-01", hostname: "vendor-payments.partner.example", zone: "vendor", in_scope: false },
  ],
});
const mapped = (events = []) => ({ ...replay(events), map: MAP });
const named = (id, label, zone, seq, status = "discovered") => ev("node_upserted", { node_id: id, kind: "host", label, zone, status }, seq);

test("before any event the map draws its zones and hosts as not yet seen", () => {
  const model = boardModel(mapped());
  assert.deepEqual(model.zones.map((zone) => zone.id), ["dmz", "internal", "unplaced", "vendor"]);
  assert.equal(cardIn(model, "unplaced").title, "Not on the map");
  assert.deepEqual(cardIn(model, "dmz").cards.map((card) => [card.label, card.status, card.observed]), [["docs-proxy-01", "mapped", false], ["www-01", "mapped", false]]);
  assert.equal(cardIn(model, "dmz").observedCount, 0);
});

test("the map never marks chain, finding or agent state by itself", () => {
  for (const zone of boardModel(mapped()).zones) {
    for (const card of zone.cards) {
      assert.equal(card.chain, null);
      assert.equal(card.findingCount, 0);
      assert.equal(card.relevant, false);
    }
  }
  assert.deepEqual(placeAgents(mapped(), boardModel(mapped())), []);
});

test("an observed host fills its mapped card, reached by id or declared hostname", () => {
  const state = mapped([start(), named("n1", "docs.acme.example", null, 2, "probed"), named("n2", "docs-proxy-01", "dmz", 3)]);
  const cards = cardIn(boardModel(state), "dmz").cards;
  assert.equal(cards.filter((card) => card.label === "docs-proxy-01").length, 1);
  const docs = cards.find((card) => card.label === "docs-proxy-01");
  assert.equal(docs.status, "probed");
  assert.equal(docs.observed, true);
  assert.deepEqual(new Set(docs.nodeIds), new Set(["n1", "n2"]));
  assert.deepEqual(cardIn(boardModel(state), "unplaced").cards, []);
});

test("an agent targeting a declared hostname lands on the mapped host, seen or not", () => {
  const state = mapped([start(), ...claim("t", "docs.acme.example:443", "w1", 2)]);
  const [placed] = placeAgents(state, boardModel(state));
  assert.equal(placed.key, "map:docs-proxy-01");
  assert.equal(resolveTarget(state, "wiki-01.acme.internal"), "map:wiki-01");
});

test("a target the map does not know stays unmapped rather than guessed", () => {
  const state = mapped([start(), ...claim("t", "sso.acme.example", "w1", 2)]);
  assert.equal(resolveTarget(state, "sso.acme.example"), null);
  assert.equal(placeAgents(state, boardModel(state))[0].key, "alias:sso.acme.example");
});

test("mapped hosts never move, whatever the run does around them", () => {
  const size = { width: 1100, height: 660 };
  const before = layoutBoard(boardModel(mapped()), size);
  const busy = mapped([start(), named("n", "www-01", "dmz", 2, "probed"), tool("t", "www-01", 3), tool("t", "wiki-01", 4), ...claim("u", "docs.acme.example", "w1", 5)]);
  const after = layoutBoard(boardModel(busy), size);
  for (const key of ["map:docs-proxy-01", "map:www-01", "map:wiki-01"]) {
    assert.deepEqual(after.positions.get(key), before.positions.get(key));
  }
});

test("a large family stays clustered on the map and counts who has been seen", () => {
  const state = mapped([start(), named("n", "ws-01", "internal", 2)]);
  const cluster = cardIn(boardModel(state), "internal").clusters.find((item) => item.kind === "family");
  assert.equal(cluster.label, "ws-*");
  assert.equal(cluster.members.filter((member) => member.observed).length, 1);
});

test("out-of-scope hosts stay folded until an agent actually touches one", () => {
  const quiet = cardIn(boardModel(mapped()), "vendor");
  assert.equal(quiet.outOfScope, true);
  assert.equal(quiet.cards.length, 0);
  assert.equal(quiet.clusters[0].kind, "outside");
  const touched = cardIn(boardModel(mapped([start(), tool("t", "vendor-payments.partner.example", 2)])), "vendor");
  assert.deepEqual(touched.cards.map((card) => card.label), ["vendor-payments-01"]);
});

test("a chain on mapped hosts highlights their cards", () => {
  const state = mapped([start(), named("n", "docs.acme.example", null, 2), ev("chain_proposed", { chain_id: "c", hops: [hop("n")] }, 3)]);
  const docs = cardIn(boardModel(state), "dmz").cards.find((card) => card.label === "docs-proxy-01");
  assert.deepEqual(docs.chain.steps, [1]);
});

test("hostRecord describes an unseen mapped host without inventing observations", () => {
  const record = hostRecord(mapped(), "map:wiki-01");
  assert.deepEqual([record.label, record.status, record.observed, record.nodeIds, record.hostname], ["wiki-01", "mapped", false, [], "wiki-01.acme.internal"]);
});

test("malformed map files are refused, and only safe scenario names are fetched", () => {
  assert.equal(parseScenarioMap(null), null);
  assert.equal(parseScenarioMap({ name: "x", zones: "no", hosts: [] }), null);
  assert.equal(parseScenarioMap({ name: "x", zones: [], hosts: [{ id: 3, zone: "dmz" }] }), null);
  assert.equal(scenarioMapUrl("acme_corp"), "scenarios/acme_corp.json");
  assert.equal(scenarioMapUrl("../../etc/passwd"), null);
  assert.equal(scenarioMapUrl(null), null);
});

test("hosts outside the map and touched vendors never move a mapped host", () => {
  const size = { width: 1100, height: 660 };
  const before = layoutBoard(boardModel(mapped()), size);
  const busy = mapped([start(), named("x", "sso.acme.example", null, 2, "probed"), tool("t", "sso.acme.example", 3), tool("t", "hr-app", 4),
    tool("t", "vendor-payments.partner.example", 5), ...claim("u", "other.example", "w1", 6)]);
  const model = boardModel(busy);
  assert.deepEqual(cardIn(model, "unplaced").cards.map((card) => card.label).sort(), ["other.example", "sso.acme.example"]);
  assert.equal(cardIn(model, "unplaced").clusters.find((cluster) => cluster.kind === "unmapped").members[0].label, "hr-app");
  assert.equal(cardIn(model, "vendor").cards.length, 1);
  const after = layoutBoard(model, size);
  for (const key of before.positions.keys()) assert.deepEqual(after.positions.get(key), before.positions.get(key), key);
  assert.deepEqual(after.zones.get("dmz"), before.zones.get("dmz"));
});

test("the right rail's zones do not overlap and hold their own cards", () => {
  const busy = mapped([start(), tool("t", "vendor-payments.partner.example", 2), tool("t", "one.example", 3), tool("t", "two.example", 4)]);
  const layout = layoutBoard(boardModel(busy), { width: 1100, height: 660 });
  const vendor = layout.zones.get("vendor");
  const open = layout.zones.get("unplaced");
  assert.equal(vendor.x, open.x);
  assert.ok(vendor.y + vendor.height <= open.y);
  for (const box of layout.positions.values()) {
    const zone = layout.zones.get(box.zone);
    assert.ok(box.y >= zone.y && box.y + box.height <= zone.y + zone.height, `${box.zone} card escapes its zone`);
  }
});

test("an out-of-scope zone holding both a touched host and a cluster keeps them apart", () => {
  const both = { ...MAP, hosts: [...MAP.hosts, { id: "vendor-02", hostname: null, zone: "vendor", inScope: false }] };
  const model = boardModel({ ...replay([start(), tool("t", "vendor-02", 2)]), map: both });
  const layout = layoutBoard(model, { width: 1100, height: 660 });
  const card = layout.positions.get("map:vendor-02");
  const cluster = layout.clusters.get("outside:vendor");
  assert.ok(card.y + card.height <= cluster.y, "card ends before the cluster starts");
  const zone = layout.zones.get("vendor");
  assert.ok(cluster.y + cluster.height <= zone.y + zone.height);
  assert.ok(zone.y + zone.height <= layout.zones.get("unplaced").y);
});

test("rail cards stay inside the rail even with a busy out-of-scope zone above them", () => {
  const vendors = [1, 2, 3].map((n) => ({ id: `v-${n}x`, hostname: null, zone: "vendor", inScope: false }));
  const map = { ...MAP, hosts: [...MAP.hosts, ...vendors] };
  const unknown = Array.from({ length: 8 }, (_, i) => named(`u${i}`, `other${i}x.example`, null, 20 + i, "probed"));
  const touches = [...vendors.map((v, i) => tool("t", v.id, 10 + i)), ...unknown.map((u, i) => tool("t", u.payload.label, 40 + i))];
  const model = boardModel({ ...replay([start(), ...unknown, ...touches]), map });
  const layout = layoutBoard(model, { width: 1100, height: 700 });
  assert.equal(cardIn(model, "unplaced").cards.length, 8);
  for (const box of layout.positions.values()) {
    const zone = layout.zones.get(box.zone);
    assert.ok(box.x + box.width <= zone.x + zone.width + 0.01, `${box.zone} card runs past its zone`);
    assert.ok(box.x + box.width <= layout.world.width);
  }
});

test("an opened out-of-scope cluster grows its zone instead of spilling out of it", () => {
  const vendors = Array.from({ length: 6 }, (_, i) => ({ id: `v-${i}x`, hostname: null, zone: "vendor", inScope: false }));
  const map = { ...MAP, hosts: [...MAP.hosts.filter((h) => h.zone !== "vendor"), ...vendors] };
  const state = { ...replay([start()]), map };
  const model = boardModel(state, { expanded: new Set(["outside:vendor"]) });
  const layout = layoutBoard(model, { width: 1100, height: 700 });
  const zone = layout.zones.get("vendor");
  for (const key of vendors.map((v) => `map:${v.id}`)) {
    const box = layout.positions.get(key);
    assert.ok(box.y + box.height <= zone.y + zone.height, "member escapes the zone");
  }
  assert.ok(zone.y + zone.height <= layout.zones.get("unplaced").y);
});

test("hostile zone, kind and task names read as plain strings, not object internals", () => {
  const state = replay([start(), host("x", "constructor", 2), tool("t", "x", 3)]);
  const zone = boardModel(state).zones.find((item) => item.id === "constructor");
  assert.equal(typeof zone.title, "string");
  assert.doesNotMatch(zone.title, /native code/);
  assert.equal(occupantLine([{ phase: "investigating", agent: { code: "S1", taskType: "__proto__" } }, { phase: "investigating", agent: { code: "S2", taskType: "toString" } }]), "S1, S2 working");
});
