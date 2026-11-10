// Deterministic layouts for both panels. Positions depend only on the scenario (or the run's whole
// graph) and the panel size, never on what has been discovered so far, so nothing moves during replay.

const PANEL_PAD = 16;
const CONTROLLER_H = 42;
const CONTROLLER_W = 196;
const CONTROLLER_GAP = 26;
const ZONE_GAP = 14;
const ZONE_HEAD = 30;
const ZONE_PAD = 12;
const CHIP_H = 46;
const CHIP_MIN_W = 128;
const CHIP_MAX_W = 176;
const CHIP_GAP_X = 10;
const CHIP_GAP_Y = 22;
const OUT_OF_SCOPE_WEIGHT = 1;
const MIN_ZONE_WEIGHT = 2;

function zoneRows(zones) {
  const inScope = zones.filter((zone) => zone.inScope);
  const outOfScope = zones.filter((zone) => !zone.inScope);
  if (!inScope.length) return outOfScope.length ? [outOfScope] : [];
  const [first, ...rest] = inScope;
  const rows = [[first, ...outOfScope]];
  for (let index = 0; index < rest.length; index += 2) rows.push(rest.slice(index, index + 2));
  return rows;
}

function hostColumns(count, innerWidth) {
  const fit = Math.max(1, Math.floor((innerWidth + CHIP_GAP_X) / (CHIP_MIN_W + CHIP_GAP_X)));
  return Math.max(1, Math.min(count || 1, fit));
}

const zoneHeightFor = (rowsOfHosts) => ZONE_HEAD + ZONE_PAD
  + rowsOfHosts * CHIP_H + Math.max(0, rowsOfHosts - 1) * CHIP_GAP_Y;

function placeRow(row, hostsByZone, totalWidth) {
  const weights = row.map((zone) => (zone.inScope ? Math.max(MIN_ZONE_WEIGHT, hostsByZone.get(zone.name)?.length ?? 0) : OUT_OF_SCOPE_WEIGHT));
  const sum = weights.reduce((a, b) => a + b, 0);
  const usable = totalWidth - ZONE_GAP * (row.length - 1);
  let x = PANEL_PAD;
  return row.map((zone, index) => {
    const width = (usable * weights[index]) / sum;
    const count = hostsByZone.get(zone.name)?.length ?? 0;
    const inner = width - ZONE_PAD * 2;
    const columns = hostColumns(count, inner);
    const placed = { zone, x, width, columns, rows: Math.max(1, Math.ceil(count / columns)) };
    x += width + ZONE_GAP;
    return placed;
  });
}

function placeHosts(placedZone, y, height, hostsByZone) {
  const { zone, x, width, columns } = placedZone;
  const hosts = hostsByZone.get(zone.name) ?? [];
  const inner = width - ZONE_PAD * 2;
  const chipW = Math.min(CHIP_MAX_W, (inner - CHIP_GAP_X * (columns - 1)) / columns);
  const rowsUsed = Math.max(1, Math.ceil(hosts.length / columns));
  const extra = Math.max(0, height - zoneHeightFor(rowsUsed));
  const gapY = CHIP_GAP_Y + extra / Math.max(rowsUsed, 1);
  const spreadX = columns > 1 ? (inner - chipW * columns) / (columns - 1) : 0;
  return hosts.map((host, index) => {
    const col = index % columns;
    const line = Math.floor(index / columns);
    const chipX = x + ZONE_PAD + col * (chipW + spreadX);
    const chipY = y + ZONE_HEAD + extra / (2 * Math.max(rowsUsed, 1)) + line * (CHIP_H + gapY);
    return { id: host.id, zone: zone.name, x: chipX, y: chipY, w: chipW, h: CHIP_H, cx: chipX + chipW / 2, cy: chipY + CHIP_H / 2 };
  });
}

/**
 * Stable positions of the controller, zones and hosts for a panel size.
 * @param {{zones:object[],hosts:object[]}} map
 * @param {{width:number,height:number}} size
 */
export function layoutNetwork(map, { width, height }) {
  const hostsByZone = new Map();
  map.hosts.forEach((host) => hostsByZone.set(host.zone, [...(hostsByZone.get(host.zone) ?? []), host]));
  const totalWidth = width - PANEL_PAD * 2;
  const rows = zoneRows(map.zones).map((row) => placeRow(row, hostsByZone, totalWidth));
  const needs = rows.map((row) => Math.max(...row.map((item) => zoneHeightFor(item.rows))));
  const top = PANEL_PAD + CONTROLLER_H + CONTROLLER_GAP;
  const needed = needs.reduce((a, b) => a + b, 0) + ZONE_GAP * Math.max(0, rows.length - 1);
  const spare = Math.max(0, height - PANEL_PAD - top - needed);
  const extraEach = rows.length ? spare / rows.length : 0;
  let y = top;
  const zones = [];
  const hosts = {};
  rows.forEach((row, rowIndex) => {
    const rowHeight = needs[rowIndex] + extraEach;
    row.forEach((placed) => {
      zones.push({ name: placed.zone.name, display: placed.zone.display, inScope: placed.zone.inScope, x: placed.x, y, w: placed.width, h: rowHeight });
      placeHosts(placed, y, rowHeight, hostsByZone).forEach((host) => { hosts[host.id] = host; });
    });
    y += rowHeight + ZONE_GAP;
  });
  return {
    width,
    height: Math.max(height, y - ZONE_GAP + PANEL_PAD),
    controller: { x: width / 2 - CONTROLLER_W / 2, y: PANEL_PAD, w: CONTROLLER_W, h: CONTROLLER_H, cx: width / 2, cy: PANEL_PAD + CONTROLLER_H / 2 },
    zones,
    hosts,
  };
}

const AGENT_W = 26;
const AGENT_H = 16;
const AGENT_GAP = 3;
const AGENTS_PER_LINE = 5;
const SWEEP_INSET = 8;
const SWEEP_BAND_TOP = 23; // just under the zone's label, so a sweeping agent never covers it

/** Where each agent stands. Slots follow code order, so an agent keeps its place among its peers. */
export function placeAgents(agents, layout) {
  const groups = new Map();
  [...agents].sort((a, b) => a.code.localeCompare(b.code, undefined, { numeric: true })).forEach((agent) => {
    const key = `${agent.location.kind}:${agent.location.id}`;
    groups.set(key, [...(groups.get(key) ?? []), agent]);
  });
  const placed = new Map();
  groups.forEach((group, key) => {
    const [kind, id] = [key.slice(0, key.indexOf(":")), key.slice(key.indexOf(":") + 1)];
    group.forEach((agent, index) => {
      const col = index % AGENTS_PER_LINE;
      const line = Math.floor(index / AGENTS_PER_LINE);
      const stepX = AGENT_W + AGENT_GAP;
      const stepY = AGENT_H + AGENT_GAP;
      if (kind === "host" && layout.hosts[id]) {
        const host = layout.hosts[id];
        placed.set(agent.id, { x: host.x + 6 + col * stepX, y: host.y - AGENT_H + 4 - line * stepY });
      } else if (kind === "zone" && layout.zones.some((zone) => zone.name === id)) {
        // Sweepers cross the zone from the left, just under its label; network_view animates them.
        const zone = layout.zones.find((item) => item.name === id);
        placed.set(agent.id, { x: zone.x + SWEEP_INSET, y: zone.y + SWEEP_BAND_TOP + index * stepY, sweep: Math.max(0, zone.w - SWEEP_INSET * 2 - AGENT_W), zone: zone.name });
      } else {
        // Waiting agents queue on either side of the controller, right side first.
        const c = layout.controller;
        const perSide = Math.max(1, Math.floor((layout.width - c.x - c.w - 16) / stepX));
        const side = Math.floor(index / perSide) % 2;
        const slot = index % perSide;
        const lane = Math.floor(index / (perSide * 2));
        placed.set(agent.id, {
          x: side === 0 ? c.x + c.w + 8 + slot * stepX : c.x - 8 - AGENT_W - slot * stepX,
          y: c.y + 2 + lane * stepY,
        });
      }
    });
  });
  return placed;
}

const GRAPH_PAD_X = 10;
const CARD_MAX_W = 232;
const CARD_H = 58;
const MIN_ROW_GAP = 24;
const MAX_ROW_GAP = 46;
const MAX_ROW_CARDS = 2;

function longestPathDepths(cards, edges) {
  const depth = new Map(cards.map((card) => [card.id, 0]));
  for (let pass = 0; pass < cards.length; pass += 1) {
    let moved = false;
    edges.forEach((edge) => {
      if (!depth.has(edge.from) || !depth.has(edge.to)) return;
      const wanted = depth.get(edge.from) + 1;
      if (wanted > depth.get(edge.to)) { depth.set(edge.to, wanted); moved = true; }
    });
    if (!moved) break;
  }
  return depth;
}

function fairSlots(count, usable, cardWidth) {
  if (count === 1) return [usable / 2 - cardWidth / 2];
  const gap = (usable - cardWidth * count) / (count - 1);
  return Array.from({ length: count }, (_, index) => index * (cardWidth + gap));
}

/**
 * Directed-graph layout for the evidence panel: depth is the longest dependency path, and a card sits
 * under its parents. It is computed from the run's whole graph, so cards land in reserved places.
 * @param {{id:string}[]} cards all cards of the run
 * @param {{from:string,to:string}[]} edges all edges of the run
 */
export function layoutEvidence(cards, edges, { width, height }) {
  const usable = width - GRAPH_PAD_X * 2;
  const depth = longestPathDepths(cards, edges);
  const levels = new Map();
  [...cards].forEach((card) => {
    const level = depth.get(card.id);
    levels.set(level, [...(levels.get(level) ?? []), card]);
  });
  const rows = [...levels.keys()].sort((a, b) => a - b).flatMap((level) => {
    const list = levels.get(level);
    const chunks = [];
    for (let index = 0; index < list.length; index += MAX_ROW_CARDS) chunks.push(list.slice(index, index + MAX_ROW_CARDS));
    return chunks;
  });
  const cardWidth = Math.min(CARD_MAX_W, (usable - 16) / MAX_ROW_CARDS);
  const parents = new Map();
  edges.forEach((edge) => parents.set(edge.to, [...(parents.get(edge.to) ?? []), edge.from]));
  const gap = rows.length > 1
    ? Math.max(MIN_ROW_GAP, Math.min(MAX_ROW_GAP, (height - CARD_H * rows.length) / (rows.length - 1)))
    : MIN_ROW_GAP;
  const positions = {};
  rows.forEach((row, rowIndex) => {
    const parentCentre = (card) => {
      const known = (parents.get(card.id) ?? []).map((id) => positions[id]).filter(Boolean);
      return known.length ? known.reduce((sum, item) => sum + item.x - GRAPH_PAD_X + cardWidth / 2, 0) / known.length : null;
    };
    const ordered = row.map((card, index) => ({ card, index, centre: parentCentre(card) }))
      .sort((a, b) => (a.centre ?? a.index * usable) - (b.centre ?? b.index * usable));
    const slots = fairSlots(row.length, usable, cardWidth);
    ordered.forEach((entry, slot) => {
      const free = entry.centre !== null && row.length === 1
        ? Math.max(0, Math.min(usable - cardWidth, entry.centre - cardWidth / 2))
        : slots[slot];
      positions[entry.card.id] = { x: GRAPH_PAD_X + free, y: rowIndex * (CARD_H + gap), w: cardWidth, h: CARD_H };
    });
  });
  return { positions, width, height: rows.length ? rows.length * CARD_H + (rows.length - 1) * gap : 0 };
}
