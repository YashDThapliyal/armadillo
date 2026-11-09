// What the swarm canvas should show, derived purely from event-sourced state. Which hosts get a
// card depends only on what agents did and reported, never on a scenario's planted chain, and the
// layout is a function of state, so a replay position always draws the same picture.
import { agents, recentlyEnded } from "./state.js";

export const UNPLACED_ZONE = "unplaced";
const ZONE_ORDER = Object.assign(Object.create(null), { internet: 0, external: 0, dmz: 1, internal: 2, assets: 3, data: 3, [UNPLACED_ZONE]: 8, vendor: 9 });
const ZONE_TITLES = Object.assign(Object.create(null), {
  internet: "External", external: "External", dmz: "DMZ", internal: "Internal",
  assets: "Data / Sensitive", data: "Data / Sensitive", [UNPLACED_ZONE]: "Zone unknown",
});
const FAMILY_MIN = 4;
const RELEVANT_FINDINGS = new Set(["weakness", "credential"]);
const TARGET_FREE_TASKS = new Set(["chain_search", "validate"]);

const MARGIN = 14;
const TRAY_H = 30;
const ZONE_HEAD = 58;
const ZONE_PAD = 12;
const ZONE_GAP = 12;
const CARD_H = 64;
const CARD_MIN_W = 150;
const CARD_MAX_W = 300;
const MAX_ROWS = 8;
const EMPTY_ZONE_W = 136;
const RAIL_OUTSIDE_H = 132;
const ROW_GAP = 12;
const COLUMN_GAP = 10;
const CLUSTER_H = 50;
const CLUSTER_GAP = 8;
const MEMBER_H = 26;
const MEMBER_GAP = 4;
const COMPACT_ZONE_COLUMNS = 1;
const SCOPED_ZONE_COLUMNS = 2;
const MIN_ROWS = 2;
const CHIP_W = 36;
const CHIP_GAP = 4;
const CHIP_INSET = 8;
const TRAY_LABEL_W = 96;

export const zoneTitle = (zone) => ZONE_TITLES[zone] ?? String(zone ?? "").replaceAll(/[_-]/g, " ").replace(/\b\w/g, (letter) => letter.toUpperCase());

function bareName(target) {
  return String(target ?? "").trim()
    .replace(/^[a-z][a-z0-9+.-]*:\/\//i, "")
    .replace(/[/?#].*$/, "")
    .replace(/:\d+$/, "");
}

const MAP_PREFIX = "map:";
const SAFE_SCENARIO_NAME = /^[A-Za-z0-9_-]+$/;
const STATUS_RANK = Object.assign(Object.create(null), { mapped: -1, discovered: 0, probed: 1, compromised: 2 });

// A scenario's network map, checked at the door: it comes from a file, and a bad one must leave the
// board working from events alone rather than half-drawn.
export function parseScenarioMap(raw) {
  const isText = (value) => typeof value === "string" && value.length > 0;
  if (!raw || !isText(raw.name) || !Array.isArray(raw.zones) || !Array.isArray(raw.hosts)) return null;
  if (!raw.zones.every((zone) => isText(zone?.name))) return null;
  if (!raw.hosts.every((host) => isText(host?.id) && isText(host?.zone))) return null;
  const objective = raw.objective && isText(raw.objective.host) && isText(raw.objective.capability)
    ? { host: raw.objective.host, capability: raw.objective.capability }
    : null;
  return {
    name: raw.name,
    objective,
    zones: raw.zones.map((zone) => ({ name: zone.name, display: typeof zone.display === "string" ? zone.display : null, inScope: zone.in_scope !== false })),
    hosts: raw.hosts.map((host) => ({ id: host.id, display: typeof host.display === "string" ? host.display : null, hostname: host.hostname ?? null, zone: host.zone, inScope: host.in_scope !== false })),
  };
}

export function scenarioMapUrl(name) {
  return typeof name === "string" && SAFE_SCENARIO_NAME.test(name) ? `scenarios/${name}.json` : null;
}

function mapNames(map) {
  const names = new Map();
  for (const host of map?.hosts ?? []) {
    names.set(host.id, host);
    if (host.hostname) names.set(host.hostname, host);
  }
  return names;
}

const indexes = new WeakMap();

function indexOf(state) {
  const cached = indexes.get(state);
  if (cached) return cached;
  const nodes = Object.values(state.nodes);
  const hostByLabel = new Map(nodes.filter((node) => node.kind === "host").map((node) => [node.label, node.id]));
  const mapped = mapNames(state.map);
  const serviceHost = new Map();
  for (const node of nodes.filter((item) => item.kind === "service")) {
    const name = bareName(node.label);
    const host = hostByLabel.get(name) ?? (mapped.has(name) ? `${MAP_PREFIX}${mapped.get(name).id}` : null);
    if (host) serviceHost.set(node.id, host);
  }
  for (const edge of Object.values(state.edges)) {
    if (edge.kind === "runs_on" && state.nodes[edge.src]?.kind === "service" && state.nodes[edge.dst]?.kind === "host") {
      serviceHost.set(edge.src, edge.dst);
    }
  }
  const byLabel = new Map(nodes.map((node) => [node.label, node]));
  const index = { hostByLabel, serviceHost, byLabel, mapped };
  indexes.set(state, index);
  return index;
}

// The host a node stands on: a host is itself, a service its runs_on host.
export function hostOf(state, nodeId) {
  const { serviceHost, mapped } = indexOf(state);
  const hostId = serviceHost.get(nodeId) ?? nodeId;
  const known = mapped.get(state.nodes[hostId]?.label);
  return known ? `${MAP_PREFIX}${known.id}` : hostId;
}

// One host as the board and the inspector see it: every observed node that means this host, plus
// what the map says about it. A mapped host nothing has reported has no nodes and no observations.
export function hostRecord(state, id) {
  const canonical = hostOf(state, id);
  const planned = canonical.startsWith(MAP_PREFIX) ? state.map?.hosts.find((host) => `${MAP_PREFIX}${host.id}` === canonical) : null;
  if (planned) {
    const nodeIds = Object.values(state.nodes).filter((node) => node.kind !== "service" && hostOf(state, node.id) === canonical).map((node) => node.id);
    const status = nodeIds.reduce((best, nodeId) => {
      const next = state.nodes[nodeId].status;
      return (STATUS_RANK[next] ?? 0) > (STATUS_RANK[best] ?? -1) ? next : best;
    }, "mapped");
    return { id: canonical, label: planned.id, display: planned.display ?? null, hostname: planned.hostname, kind: "host", zone: planned.zone, status, observed: nodeIds.length > 0, nodeIds, inScope: planned.inScope };
  }
  const node = state.nodes[canonical];
  if (!node) return null;
  // Unmapped node: no friendly name is invented -- the raw label is shown as-is.
  return { id: canonical, label: node.label, display: null, hostname: null, kind: node.kind, zone: node.zone ?? null, status: node.status, observed: true, nodeIds: [node.id], inScope: true };
}

// The human-readable name for a host id/hostname/label if the safe map knows it, else the raw name
// unchanged (no invented names for unknown identifiers). ``bare`` strips a :port suffix first.
export function displayName(state, name) {
  if (!name) return name;
  const bare = bareName(String(name));
  const host = mapNames(state?.map).get(bare) ?? mapNames(state?.map).get(name);
  return host?.display ?? name;
}

// Which observed host a tool target means, or null. Only names the run itself recorded are used; a
// name is not stretched to a similar host, so an unmapped target stays visibly unmapped.
export function resolveTarget(state, target) {
  const { hostByLabel, byLabel, mapped } = indexOf(state);
  const raw = String(target ?? "").trim();
  const exact = byLabel.get(raw);
  if (exact && (exact.kind === "host" || exact.kind === "service")) return hostOf(state, exact.id);
  const bare = bareName(raw);
  if (mapped.has(bare)) return `${MAP_PREFIX}${mapped.get(bare).id}`;
  if (hostByLabel.has(bare)) return hostOf(state, hostByLabel.get(bare));
  const service = byLabel.get(bare);
  if (service?.kind === "service") return hostOf(state, service.id);
  if (bare.includes(".") && hostByLabel.has(bare.split(".")[0])) return hostOf(state, hostByLabel.get(bare.split(".")[0]));
  return null;
}

const familyOf = (label) => String(label).match(/^(.*?)[-_]?\d+$/)?.[1] || null;

function isWorkTarget(state, name) {
  const mapZones = state.map?.zones.map((zone) => zone.name) ?? [];
  return Boolean(name) && ![...state.zones, ...state.outOfScopeZones, ...mapZones].includes(name);
}

function recordTouches(state) {
  const hosts = new Map();
  const unmapped = new Map();
  const touch = (target, seq) => {
    const hostId = resolveTarget(state, target);
    const name = bareName(target);
    const map = hostId ? hosts : unmapped;
    const key = hostId ?? name;
    if (!hostId && !isWorkTarget(state, name)) return;
    const when = Number.isFinite(seq) ? seq : Number.MAX_SAFE_INTEGER;
    if (!map.has(key) || map.get(key) > when) map.set(key, when);
  };
  for (const item of Object.values(state.evidence)) touch(item.target, item.seq);
  for (const task of Object.values(state.tasks)) {
    const at = task.at ?? task.lastAt;
    if (at?.target && !(TARGET_FREE_TASKS.has(task.type) && !at.tool)) touch(at.target, at.seq);
  }
  return { hosts, unmapped };
}

function findingsByHost(state) {
  const grouped = new Map();
  for (const finding of Object.values(state.findings)) {
    if (!finding.node_id) continue;
    const id = hostOf(state, finding.node_id);
    grouped.set(id, [...(grouped.get(id) ?? []), finding]);
  }
  return grouped;
}

function portsByHost(state) {
  const { serviceHost } = indexOf(state);
  const ports = new Map();
  for (const serviceId of serviceHost.keys()) {
    const hostId = hostOf(state, serviceId);
    const port = String(state.nodes[serviceId]?.label ?? "").match(/:(\d+)$/)?.[1];
    if (port) ports.set(hostId, [...new Set([...(ports.get(hostId) ?? []), port])]);
  }
  return ports;
}

function zoneList(state, entries) {
  const hasHosts = (zone) => entries.some((entry) => entry.zone === zone);
  const mapZones = (state.map?.zones ?? []).filter((zone) => zone.inScope || hasHosts(zone.name)).map((zone) => zone.name);
  const mapHidden = new Set((state.map?.zones ?? []).filter((zone) => !mapZones.includes(zone.name)).map((zone) => zone.name));
  const ids = new Set([...mapZones, ...state.zones.filter((zone) => !mapHidden.has(zone))]);
  for (const entry of entries) ids.add(entry.zone);
  if (state.map) ids.add(UNPLACED_ZONE);
  return [...ids].sort((a, b) => (ZONE_ORDER[a] ?? 7) - (ZONE_ORDER[b] ?? 7) || a.localeCompare(b));
}

function clusterFor(zone, members, expanded, focus) {
  return members.map(({ id, label, ...group }) => {
    const sorted = [...group.members].sort((a, b) => a.label.localeCompare(b.label));
    return { id, label, zone, kind: group.kind, members: sorted, open: expanded.has(id) || sorted.some((member) => member.id === focus) };
  });
}

const STEP_RANK = Object.assign(Object.create(null), { reported: 0, executed: 1, validated: 2 });

function hopStatus(state, chain, hop) {
  if (chain.status === "validated") return "validated";
  const ids = hop.evidence_ids ?? [];
  return ids.length > 0 && ids.every((id) => state.evidence[id]?.status === "ok") ? "executed" : "reported";
}

// The chain the board highlights: the one asked for, else the newest validated, else the newest
// still standing. A rejected chain is only ever shown when someone selects it to inspect.
export function chainHighlight(state, chainId = null) {
  const all = Object.values(state.chains);
  const live = all.filter((chain) => chain.status !== "rejected");
  const chain = state.chains[chainId] ?? live.filter((item) => item.status === "validated").at(-1) ?? live.at(-1);
  const hosts = new Map();
  if (!chain) return { chain: null, hosts };
  chain.hops.forEach((hop, index) => {
    const key = state.nodes[hop.node_id] ? hostOf(state, hop.node_id) : resolveTarget(state, hop.target) ?? bareName(hop.target);
    if (!key) return;
    const status = hopStatus(state, chain, hop);
    const prior = hosts.get(key);
    hosts.set(key, {
      steps: [...(prior?.steps ?? []), index + 1],
      status: prior && STEP_RANK[prior.status] > STEP_RANK[status] ? prior.status : status,
    });
  });
  return { chain, hosts };
}

const TASK_VERBS = Object.assign(Object.create(null), { recon: "scanning", probe: "probing", validate: "validating", chain_search: "searching" });
const MAX_NAMED_OCCUPANTS = 3;

// What the agents on one card are doing, in words. Several agents share a host because each is a
// separate task, so the line says what each task is rather than only how many there are.
export function occupantLine(occupants) {
  const present = occupants.filter((item) => ["investigating", "assigned", "enroute", "blocked"].includes(item.phase));
  if (!present.length) return null;
  const verb = (item) => {
    if (item.phase === "blocked") return "blocked";
    if (item.phase === "enroute") return "assigned";
    return TASK_VERBS[item.agent.taskType] ?? "working";
  };
  if (present.length === 1) {
    const [only] = present;
    return only.phase === "investigating" && only.agent.tool ? `${only.agent.code} running ${only.agent.tool}` : `${only.agent.code} ${verb(only)}`;
  }
  const groups = new Map();
  for (const item of present) groups.set(verb(item), [...(groups.get(verb(item)) ?? []), item.agent.code]);
  if (present.length > MAX_NAMED_OCCUPANTS) {
    return `${present.length} agents: ${[...groups].map(([word, codes]) => `${codes.length} ${word}`).join(", ")}`;
  }
  return [...groups].map(([word, codes]) => `${codes.join(", ")} ${word}`).join(", ");
}

export function boardModel(state, { expanded = new Set(), focus = null, chainId = null } = {}) {
  const highlight = chainHighlight(state, chainId);
  const { hosts: touched, unmapped } = recordTouches(state);
  const findings = findingsByHost(state);
  const ports = portsByHost(state);
  const { serviceHost } = indexOf(state);
  const describe = (record, order) => {
    const own = findings.get(record.id) ?? [];
    return {
      ...record, key: record.id, zone: record.zone ?? UNPLACED_ZONE, ports: ports.get(record.id) ?? [],
      findingCount: own.length, weaknessCount: own.filter((finding) => RELEVANT_FINDINGS.has(finding.kind)).length,
      chain: highlight.hosts.get(record.id) ?? null,
      relevant: record.status === "compromised" || highlight.hosts.has(record.id) || own.some((finding) => RELEVANT_FINDINGS.has(finding.kind)),
      touchedAt: touched.get(record.id) ?? null, order,
    };
  };
  // Mapped hosts keep the map's order for the whole run, ahead of anything the map did not know.
  const mappedEntries = (state.map?.hosts ?? []).map((host, index) => ({
    ...describe(hostRecord(state, `${MAP_PREFIX}${host.id}`), index - state.map.hosts.length), mapped: true,
  }));
  const unmappedNodes = Object.values(state.nodes)
    .filter((node) => !serviceHost.has(node.id) && !hostOf(state, node.id).startsWith(MAP_PREFIX))
    .map((node) => describe(hostRecord(state, node.id), touched.get(node.id) ?? node.firstSeenSeq ?? 0));
  const entries = [...mappedEntries, ...unmappedNodes];
  const aliases = [...unmapped].map(([name, seq]) => ({
    key: `alias:${name}`, id: name, kind: "alias", label: name, status: "unmapped", zone: UNPLACED_ZONE,
    ports: [], findingCount: 0, weaknessCount: 0, chain: highlight.hosts.get(name) ?? null, relevant: false, touchedAt: seq, order: seq,
    observed: true, nodeIds: [],
  }));
  const all = [...entries, ...aliases];
  const worked = new Set((state.finished ? [] : agents(state)).map((agent) => bareName(agent.target)));
  const mapOutside = new Set((state.map?.zones ?? []).filter((zone) => !zone.inScope).map((zone) => zone.name));
  const zones = zoneList(state, all).map((zone) => {
    const members = all.filter((entry) => entry.zone === zone);
    const families = new Map();
    for (const entry of members.filter((item) => item.kind === "host")) {
      const family = familyOf(entry.label);
      if (family) families.set(family, [...(families.get(family) ?? []), entry]);
    }
    const large = new Map([...families].filter(([, list]) => list.length >= FAMILY_MIN));
    const inFamily = (entry) => entry.kind === "host" && large.has(familyOf(entry.label));
    // An unmapped name earns a card only while an agent is on it; idle ones would otherwise bury the
    // hosts around them, and the run's evidence for them stays one click away in the cluster.
    const asCard = (entry) => {
      if (entry.kind === "alias") return worked.has(entry.label) || Boolean(entry.chain);
      if (entry.relevant) return true;
      if (entry.mapped) return entry.touchedAt !== null ? !inFamily(entry) : entry.inScope && !inFamily(entry);
      return entry.touchedAt !== null && !inFamily(entry);
    };
    const cards = members.filter(asCard).sort((a, b) => a.order - b.order || a.label.localeCompare(b.label));
    const rest = members.filter((entry) => !asCard(entry));
    const groups = [...large].map(([family]) => ({
      id: `family:${zone}:${family}`, label: `${family}-*`, kind: "family",
      members: rest.filter((entry) => inFamily(entry) && familyOf(entry.label) === family),
    }));
    const waiting = rest.filter((entry) => !inFamily(entry) && entry.kind !== "alias");
    const outside = waiting.filter((entry) => entry.mapped && !entry.inScope);
    const undecided = waiting.filter((entry) => !outside.includes(entry));
    if (outside.length) groups.push({ id: `outside:${zone}`, label: "Out of scope", kind: "outside", members: outside });
    if (undecided.length) groups.push({ id: `waiting:${zone}`, label: "Not yet investigated", kind: "waiting", members: undecided });
    const idle = rest.filter((entry) => entry.kind === "alias");
    if (idle.length) groups.push({ id: `unmapped:${zone}`, label: "Unmapped targets", kind: "unmapped", members: idle });
    return {
      id: zone, title: state.map && zone === UNPLACED_ZONE ? "Not on the map" : zoneTitle(zone), outOfScope: state.outOfScopeZones.includes(zone) || mapOutside.has(zone),
      hostCount: members.filter((entry) => entry.kind === "host").length,
      observedCount: members.filter((entry) => entry.kind === "host" && entry.observed).length,
      usesMap: members.some((entry) => entry.mapped),
      cards, clusters: clusterFor(zone, groups.filter((group) => group.members.length), expanded, focus),
    };
  });
  return { zones, chain: highlight.chain, usesMap: Boolean(state.map) };
}

function buildKeyIndex(model) {
  const keys = new Map();
  for (const zone of model.zones) {
    for (const card of zone.cards) keys.set(card.id, card.key);
    for (const cluster of zone.clusters) {
      for (const member of cluster.members) keys.set(member.id, cluster.open ? member.key : cluster.id);
    }
  }
  return keys;
}

// The card or cluster a host is drawn in right now, if any.
export function keyForHost(model, hostId) {
  return buildKeyIndex(model).get(hostId) ?? null;
}

function placementKey(state, keys, zones, target, taskType, acting) {
  if (TARGET_FREE_TASKS.has(taskType) && !acting) return "controller";
  const name = bareName(target);
  if (!name) return "controller";
  const hostId = resolveTarget(state, target);
  if (hostId && keys.has(hostId)) return keys.get(hostId);
  if (zones.has(name)) return `zone:${name}`;
  return keys.has(name) ? keys.get(name) : "controller";
}

const phaseOf = (agent) => {
  if (agent.verdict === "deny" || agent.status === "blocked") return "blocked";
  if (agent.status === "enroute") return "enroute";  // claimed, first tool call not made yet
  return agent.tool ? "investigating" : "assigned";
};

// One placement per in-flight task, on the card, cluster or zone it is working. `includeEnded` adds
// agents that just finished or failed, standing where they last were, so an ending can be seen.
export function placeAgents(state, model, { includeEnded = false } = {}) {
  const keys = buildKeyIndex(model);
  const zones = new Set(model.zones.map((zone) => zone.id));
  const active = state.finished ? [] : agents(state);
  const placed = active.map((agent) => ({
    agent, phase: phaseOf(agent), key: placementKey(state, keys, zones, agent.target, agent.taskType, Boolean(agent.tool)),
  }));
  if (!includeEnded || state.finished) return placed;
  const ended = recentlyEnded(state).filter((item) => item.target).map((item) => ({
    agent: { id: item.id, code: item.code, role: item.role, target: item.target, taskType: item.taskType, worker: item.worker, tool: null },
    phase: item.outcome,
    key: placementKey(state, keys, zones, item.target, item.taskType, false),
  }));
  return [...placed, ...ended.filter((item) => item.key !== "controller")];
}

function chipAnchor(layout, key) {
  if (key.startsWith("zone:")) {
    const box = layout.zones.get(key.slice(5));
    return box ? { x: box.x + box.width - CHIP_INSET, y: box.y + 22, width: box.width - 130 } : null;
  }
  const box = layout.positions.get(key) ?? layout.clusters.get(key);
  if (!box) return null;
  // Markers sit inside the card's lower right, clear of the hostname above and the card below.
  return { x: box.x + box.width - CHIP_INSET, y: box.y + box.height - 18 + (box.member ? 5 : 0), width: box.width - CHIP_INSET * 2 - (box.member ? 70 : 0) };
}

// Agents with no host to stand on wait in the tray along the top of the canvas.
function trayChips(list, layout) {
  const startX = layout.tray.x + TRAY_LABEL_W + CHIP_W / 2;
  const perRow = Math.max(1, Math.floor((layout.tray.width - TRAY_LABEL_W) / (CHIP_W + CHIP_GAP)));
  return list.map((item, index) => ({
    ...item,
    x: startX + (index % perRow) * (CHIP_W + CHIP_GAP),
    y: layout.tray.y + layout.tray.height / 2,
    hidden: index >= perRow,
  }));
}

// Where each agent's marker sits. A crowded card shows what fits and counts the rest, which opening
// the cluster or the agent list reveals; markers are never stacked on each other.
export function chipPositions(placed, layout) {
  const groups = new Map();
  for (const item of placed) groups.set(item.key, [...(groups.get(item.key) ?? []), item]);
  const items = [];
  const overflow = [];
  const held = [...(groups.get("controller") ?? [])];
  for (const [key, list] of groups) {
    if (key === "controller") continue;
    const anchor = chipAnchor(layout, key);
    if (!anchor) { held.push(...list.map((item) => ({ ...item, key: "controller" }))); continue; }
    const capacity = Math.max(1, Math.floor(anchor.width / (CHIP_W + CHIP_GAP)));
    const shown = list.length > capacity ? capacity - 1 : list.length;
    const point = (index) => ({ x: anchor.x - index * (CHIP_W + CHIP_GAP) - CHIP_W / 2, y: anchor.y });
    list.forEach((item, index) => items.push({ ...item, ...point(Math.min(index, shown)), hidden: index >= shown }));
    if (list.length > shown) overflow.push({ key, count: list.length - shown, ...point(shown) });
  }
  const tray = trayChips(held, layout);
  const trayHidden = tray.filter((item) => item.hidden).length;
  if (trayHidden) overflow.push({ key: "controller", count: trayHidden, x: layout.tray.x + layout.tray.width - CHIP_W / 2, y: tray[0].y });
  return { items: [...items, ...tray], overflow };
}

function placeCards(zone, box, rows, cardW, positions) {
  zone.cards.forEach((card, index) => {
    const column = Math.floor(index / rows);
    positions.set(card.key, {
      x: box.x + ZONE_PAD + column * (cardW + COLUMN_GAP),
      y: box.y + ZONE_HEAD + (index % rows) * (CARD_H + ROW_GAP),
      width: cardW, height: CARD_H, zone: zone.id,
    });
  });
}

function placeClusters(zone, box, cursorStart, positions, clusters) {
  const inner = box.width - ZONE_PAD * 2;
  const shut = zone.clusters.filter((cluster) => !cluster.open);
  const perRow = Math.max(1, box.columns);
  const across = Math.max(1, Math.min(perRow, shut.length));
  const width = (inner - COLUMN_GAP * (across - 1)) / across;
  let cursor = cursorStart;
  shut.forEach((cluster, index) => {
    if (index && index % across === 0) cursor += CLUSTER_H + CLUSTER_GAP;
    clusters.set(cluster.id, { x: box.x + ZONE_PAD + (index % across) * (width + COLUMN_GAP), y: cursor, width, height: CLUSTER_H, zone: zone.id });
  });
  if (shut.length) cursor += CLUSTER_H;
  for (const cluster of zone.clusters.filter((item) => item.open)) {
    if (cursor !== cursorStart) cursor += CLUSTER_GAP;
    clusters.set(cluster.id, { x: box.x + ZONE_PAD, y: cursor, width: inner, height: CLUSTER_H, zone: zone.id, open: true });
    cursor += CLUSTER_H + CLUSTER_GAP;
    const memberW = (inner - COLUMN_GAP * (perRow - 1)) / perRow;
    cluster.members.forEach((member, index) => {
      positions.set(member.key, {
        x: box.x + ZONE_PAD + (index % perRow) * (memberW + COLUMN_GAP),
        y: cursor + Math.floor(index / perRow) * (MEMBER_H + MEMBER_GAP),
        width: memberW, height: MEMBER_H, zone: zone.id, member: true,
      });
    });
    cursor += Math.ceil(cluster.members.length / perRow) * (MEMBER_H + MEMBER_GAP);
  }
  return cursor;
}

// With a map, every host's slot is fixed from the first frame. What can still change is the right
// rail, so out-of-scope zones and hosts the map does not know share one column there, and the main
// zones never have to make room for them.
function railZones(model) {
  if (!model.usesMap) return [];
  const isRail = (zone) => zone.id === UNPLACED_ZONE || zone.outOfScope;
  return model.zones.filter(isRail).sort((a, b) => Number(b.outOfScope) - Number(a.outOfScope) || a.id.localeCompare(b.id));
}

// An out-of-scope rail zone is exactly as tall as what it holds, so the zone below can rely on it.
function outsideHeight(zone) {
  const clusters = zone.clusters.reduce((sum, cluster) => sum + CLUSTER_H + CLUSTER_GAP
    + (cluster.open ? cluster.members.length * (MEMBER_H + MEMBER_GAP) : 0), 0);
  return Math.max(RAIL_OUTSIDE_H, ZONE_HEAD + zone.cards.length * (CARD_H + ROW_GAP) + clusters + ZONE_PAD);
}

function rowsThatFit(zoneHeight, clusterBand) {
  return Math.floor((zoneHeight - ZONE_HEAD - clusterBand - ZONE_PAD + ROW_GAP) / (CARD_H + ROW_GAP));
}

function placeRail(rail, x, width, top, bottom, cardW, clusterBand, railRows, positions, clusters, zones) {
  let y = top;
  let lowest = bottom;
  for (const zone of rail) {
    if (zone.outOfScope) {
      const height = outsideHeight(zone);
      const box = { id: zone.id, x, y, width, height, columns: 1, keepHeight: true };
      placeCards(zone, box, Math.max(1, zone.cards.length), cardW, positions);
      placeClusters(zone, box, y + ZONE_HEAD + zone.cards.length * (CARD_H + ROW_GAP), positions, clusters);
      lowest = Math.max(lowest, y + height);
      zones.set(zone.id, box);
      y += height + ZONE_GAP;
      continue;
    }
    const height = Math.max(CARD_H + ZONE_HEAD + clusterBand, lowest - y);
    const box = { id: zone.id, x, y, width, height, columns: Math.max(1, Math.round((width + COLUMN_GAP - ZONE_PAD * 2) / (cardW + COLUMN_GAP))) };
    placeCards(zone, box, railRows, cardW, positions);
    const cursor = placeClusters(zone, box, y + height - clusterBand, positions, clusters);
    lowest = Math.max(lowest, y + height, cursor + ZONE_PAD);
    zones.set(zone.id, box);
    y = Math.max(y + height, cursor + ZONE_PAD) + ZONE_GAP;
  }
  return lowest;
}

export function layoutBoard(model, { width, height }) {
  const zoneTop = MARGIN + TRAY_H + 6;
  const baseZoneH = Math.max(320, height - zoneTop - MARGIN);
  const clusterBand = CLUSTER_H + ZONE_PAD;
  const rows = Math.min(MAX_ROWS, Math.max(MIN_ROWS, rowsThatFit(baseZoneH, clusterBand)));
  const rail = railZones(model);
  const main = model.zones.filter((zone) => !rail.includes(zone));
  const railOpenH = baseZoneH - rail.filter((zone) => zone.outOfScope).reduce((sum, zone) => sum + outsideHeight(zone) + ZONE_GAP, 0);
  const railRows = Math.max(1, rowsThatFit(railOpenH, clusterBand));
  const railColumns = rail.length ? Math.max(COMPACT_ZONE_COLUMNS, ...rail.filter((zone) => !zone.outOfScope).map((zone) => Math.ceil(zone.cards.length / railRows))) : 0;
  const isEmpty = (zone) => !zone.cards.length && !zone.clusters.length;
  const isCompact = (zone) => zone.id === UNPLACED_ZONE || zone.outOfScope;
  const isNarrow = (zone) => isEmpty(zone) || (isCompact(zone) && !zone.cards.length);
  // A zone with hosts reserves room to grow, so new cards rarely push its neighbours. When that room
  // would not fit on screen, only what is really needed is reserved, rather than shrinking the text.
  const measure = (floor) => {
    const columns = main.map((zone) => (isNarrow(zone) ? 0 : Math.max(isCompact(zone) ? COMPACT_ZONE_COLUMNS : floor, Math.ceil(zone.cards.length / rows))));
    const narrowW = main.filter(isNarrow).length * EMPTY_ZONE_W;
    const railW = railColumns ? ZONE_PAD * 2 + (railColumns - 1) * COLUMN_GAP : 0;
    const gaps = narrowW + railW + (main.length + (railColumns ? 1 : 0) - 1) * ZONE_GAP
      + columns.reduce((sum, value) => sum + (value ? ZONE_PAD * 2 + (value - 1) * COLUMN_GAP : 0), 0);
    return { columns, gaps, total: columns.reduce((sum, value) => sum + value, railColumns) };
  };
  const roomy = measure(SCOPED_ZONE_COLUMNS);
  const fits = roomy.total * CARD_MIN_W + roomy.gaps + MARGIN * 2 <= width;
  const { columns, gaps, total: totalColumns } = fits ? roomy : measure(COMPACT_ZONE_COLUMNS);
  const available = (width - MARGIN * 2 - gaps) / Math.max(1, totalColumns);
  const cardW = Math.min(CARD_MAX_W, Math.max(CARD_MIN_W, available));
  const contentW = totalColumns * cardW + gaps;
  const worldW = Math.max(width, contentW + MARGIN * 2);
  let x = (worldW - contentW) / 2;
  const zones = new Map();
  const positions = new Map();
  const clusters = new Map();
  let bottom = zoneTop + baseZoneH;
  main.forEach((zone, index) => {
    const zoneW = columns[index] ? columns[index] * cardW + (columns[index] - 1) * COLUMN_GAP + ZONE_PAD * 2 : EMPTY_ZONE_W;
    const box = { id: zone.id, x, y: zoneTop, width: zoneW, height: baseZoneH, columns: columns[index] };
    placeCards(zone, box, rows, cardW, positions);
    const cursor = placeClusters(zone, box, zoneTop + baseZoneH - clusterBand, positions, clusters);
    bottom = Math.max(bottom, cursor + ZONE_PAD);
    zones.set(zone.id, box);
    x += zoneW + ZONE_GAP;
  });
  if (rail.length) {
    const railW = railColumns * cardW + (railColumns - 1) * COLUMN_GAP + ZONE_PAD * 2;
    bottom = placeRail(rail, x, railW, zoneTop, bottom, cardW, clusterBand, railRows, positions, clusters, zones);
  }
  const sized = new Map([...zones].map(([id, box]) => [id, box.keepHeight ? box : { ...box, height: bottom - box.y }]));
  return {
    zones: sized, positions, clusters,
    tray: { x: MARGIN, y: MARGIN, width: worldW - MARGIN * 2, height: TRAY_H },
    world: { width: worldW, height: Math.max(height, bottom + MARGIN) },
  };
}

// Agents are in-flight tasks; a worker is a process that can host several of them at once. Keeping
// the three numbers apart is what makes "24 agents on 4 workers" read as true rather than a bug.
export function swarmCounts(state) {
  const active = state.finished ? [] : agents(state);
  const online = new Set(Object.values(state.workers).filter((worker) => worker.running).map((worker) => worker.id));
  // A worker the run never announced is still taken at its word: only a recorded stop strands a task.
  const stopped = (agent) => state.workers[agent.worker]?.running === false;
  return {
    agents: active.length,
    stranded: active.filter(stopped).length,
    workersOnline: online.size,
    workersBusy: new Set(active.filter((agent) => agent.worker && !stopped(agent)).map((agent) => agent.worker)).size,
    queued: Object.values(state.tasks).filter((task) => task.status === "queued").length,
  };
}

export function workerLabels(state) {
  const ids = [...Object.keys(state.workers)];
  for (const task of Object.values(state.tasks)) if (task.worker && !ids.includes(task.worker)) ids.push(task.worker);
  return Object.fromEntries(ids.map((id, index) => [id, `W${index + 1}`]));
}
