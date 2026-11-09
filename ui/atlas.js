// The network canvas. Everything drawn comes from boardModel/layoutBoard, which are pure over state;
// only the zoom and which clusters are open live here, because they are the viewer's, not the run's.
import { boardModel, chipPositions, hostOf, keyForHost, layoutBoard, occupantLine, placeAgents, resolveTarget, workerLabels } from "./board.js";
import { classToken } from "./dom.js";
import { iconPath } from "./icons.js";
import { activate, activators, Movement } from "./movement.js";
import { parentPlace, relatedAgents } from "./provenance.js";
import { objectiveNodes } from "./state.js";

const NS = "http://www.w3.org/2000/svg";
const FALLBACK_SIZE = { width: 1100, height: 660 };
const TITLE_FONT = "600 14px";
const META_FONT = "400 12.5px";
const CLUSTER_FONT = "600 13.5px";
const MAX_STEP_BADGES = 4;
const CHIP_SPACE = 40;
const ZONE_ICONS = Object.assign(Object.create(null), { dmz: "shield", internal: "nodes", vendor: "cube", unplaced: "question" });

function svg(tag, attrs = {}, text) {
  const node = document.createElementNS(NS, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = text;
  return node;
}

const label = (parent, x, y, value, className = "") => parent.append(svg("text", { x, y, class: className }, value));
const plural = (count, word) => `${count} ${word}${count === 1 ? "" : "s"}`;

let measurer = null;
function textWidth(value, font) {
  measurer ??= document.createElement("canvas").getContext("2d");
  measurer.font = `${font} ${getComputedStyle(document.body).fontFamily}`;
  return measurer.measureText(value).width;
}

function fit(value, width, font) {
  if (textWidth(value, font) <= width) return value;
  let end = value.length - 1;
  while (end > 1 && textWidth(`${value.slice(0, end)}…`, font) > width) end -= 1;
  return `${value.slice(0, end)}…`;
}

const centerOf = (box) => ({ x: box.x + box.width / 2, y: box.y + box.height / 2 });

export function relationClass(kind) {
  return kind === "runs_on" ? "network" : "unverified";
}

function restingLine(card) {
  if (card.chain) return `Chain: ${card.chain.status}`;
  if (card.status === "mapped") return "Not yet seen";
  if (card.kind === "alias") return "Target with no known host";
  if (card.ports.length) return card.ports.map((port) => `:${port}`).slice(0, 3).join(" ");
  if (card.status === "compromised") return "Compromised";
  return card.status === "probed" ? "Probed" : "Discovered";
}

function focusFor(state, selection) {
  if (!selection) return null;
  if (selection.kind === "node") return hostOf(state, selection.id);
  if (selection.kind === "finding") {
    const nodeId = state.findings[selection.id]?.node_id;
    return nodeId ? hostOf(state, nodeId) : null;
  }
  if (selection.kind === "agent") {
    const task = state.tasks[selection.id];
    const target = task?.at?.target ?? task?.lastAt?.target ?? task?.subject;
    return target ? resolveTarget(state, target) : null;
  }
  return selection.kind === "alias" ? selection.id : null;
}

// What stays bright while an agent is selected: its own target, where the agent that queued it stood,
// and the targets of agents it queued. Everything else fades so the recorded lineage reads clearly.
function agentFocus(state, selection) {
  if (selection?.kind !== "agent" || !state.tasks[selection.id]) return null;
  const related = relatedAgents(state, selection.id);
  const hosts = new Set();
  const add = (target) => { const id = target ? resolveTarget(state, target) : null; if (id) hosts.add(id); };
  const task = state.tasks[selection.id];
  add(task.at?.target ?? task.lastAt?.target ?? task.subject);
  add(parentPlace(state, selection.id));
  for (const item of related) add(state.tasks[item.id]?.at?.target ?? state.tasks[item.id]?.lastAt?.target ?? state.tasks[item.id]?.subject);
  return { hosts, agents: new Set([selection.id, ...related.map((item) => item.id)]) };
}

export class Atlas {
  constructor(root, onSelect) {
    this.root = root;
    this.onSelect = onSelect;
    this.expanded = new Set();
    this.selected = null;
    this.manualView = false;
    this.drag = null;
    this.pressed = null;
    this.last = null;
    this.root.classList.add("atlas-root");
    this.scene = svg("svg", { class: "atlas-svg", role: "application", "aria-label": "The observed network. Drag to pan, scroll to zoom.", preserveAspectRatio: "xMidYMin meet" });
    const defs = svg("defs");
    const arrow = svg("marker", { id: "lineage-arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" });
    arrow.append(svg("path", { d: "M0 0 10 5 0 10Z", class: "lineage-head" }));
    defs.append(arrow);
    this.worldLayer = svg("g", { class: "atlas-world" });
    this.boardLayer = svg("g", { class: "board-layer" });
    this.markersLayer = svg("g", { class: "markers-layer" });
    this.worldLayer.append(this.boardLayer, this.markersLayer);
    this.scene.append(defs, this.worldLayer);
    this.movement = new Movement(this.markersLayer, this.onSelect);
    this.root.replaceChildren(this.scene);
    this.bindViewport();
    this.resizeWatcher = new ResizeObserver(() => this.resize());
    this.resizeWatcher.observe(this.root);
  }

  bindViewport() {
    this.scene.addEventListener("wheel", (event) => {
      event.preventDefault();
      this.manualView = true;
      this.zoom(event.deltaY < 0 ? 0.84 : 1.19, event.offsetX, event.offsetY);
    }, { passive: false });
    this.scene.addEventListener("pointerdown", (event) => {
      if (event.button !== 0) return;
      const item = event.target.closest?.("[role='button']");
      this.pressed = item ? activators.get(item) ?? null : null;
      this.scene.setPointerCapture(event.pointerId);
      this.drag = { x: event.clientX, y: event.clientY, view: { ...this.view }, moved: false };
    });
    this.scene.addEventListener("pointermove", (event) => {
      if (!this.drag) return;
      const bounds = this.scene.getBoundingClientRect();
      const dx = (event.clientX - this.drag.x) * this.drag.view.w / Math.max(1, bounds.width);
      const dy = (event.clientY - this.drag.y) * this.drag.view.h / Math.max(1, bounds.height);
      this.drag.moved ||= Math.abs(dx) + Math.abs(dy) > 3;
      if (!this.drag.moved) return;
      this.manualView = true;
      this.view = { ...this.drag.view, x: this.drag.view.x - dx, y: this.drag.view.y - dy };
      this.applyView();
    });
    this.scene.addEventListener("pointerup", () => {
      const pressed = this.pressed;
      const clicked = this.drag && !this.drag.moved;
      this.drag = null;
      this.pressed = null;
      if (!clicked) return;
      if (pressed) pressed(); else this.onSelect?.(null);
    });
    this.scene.addEventListener("pointercancel", () => { this.drag = null; this.pressed = null; });
  }

  fit() {
    if (!this.world) return;
    this.manualView = false;
    this.view = { x: 0, y: 0, w: this.world.width, h: this.world.height };
    this.applyView();
  }

  zoom(factor, px, py) {
    if (!this.view || !this.world) return;
    const bounds = this.scene.getBoundingClientRect();
    const ax = (px ?? bounds.width / 2) / Math.max(1, bounds.width);
    const ay = (py ?? bounds.height / 2) / Math.max(1, bounds.height);
    const width = Math.min(this.world.width * 2, Math.max(380, this.view.w * factor));
    const height = Math.min(this.world.height * 2, Math.max(260, this.view.h * factor));
    const pointX = this.view.x + this.view.w * ax;
    const pointY = this.view.y + this.view.h * ay;
    this.view = { x: pointX - width * ax, y: pointY - height * ay, w: width, h: height };
    this.applyView();
  }

  applyView() {
    if (this.view) this.scene.setAttribute("viewBox", `${this.view.x} ${this.view.y} ${this.view.w} ${this.view.h}`);
  }

  resize() {
    if (this.last) this.sync(this.last.state, this.last.selected, false);
  }

  restyle() {}

  // The one staged moment: the scenario's map fades in, then the swarm starts on top of it.
  setIntro(active) {
    this.root.classList.toggle("map-intro", active);
  }

  toggleCluster(id) {
    const next = new Set(this.expanded);
    if (next.has(id)) next.delete(id); else next.add(id);
    this.expanded = next;
    this.resize();
  }

  drawZones(layer, model, layout) {
    for (const zone of model.zones) {
      const box = layout.zones.get(zone.id);
      const group = svg("g", { class: `zone zone-${classToken(zone.id)}${zone.outOfScope ? " out-of-scope" : ""}` });
      group.append(svg("rect", { x: box.x, y: box.y, width: box.width, height: box.height, rx: 12 }));
      group.append(svg("path", { d: iconPath(ZONE_ICONS[zone.id] ?? "cube"), class: "zone-icon", transform: `translate(${box.x + 13} ${box.y + 13}) scale(1.1)` }));
      label(group, box.x + 46, box.y + 27, zone.title, "zone-title");
      const seen = zone.usesMap ? `${zone.observedCount} of ${zone.hostCount} seen` : plural(zone.hostCount, "host");
      const sub = zone.outOfScope ? "Out of scope" : zone.id === "unplaced" && model.usesMap ? "Seen, but not on the map" : seen;
      label(group, box.x + 46, box.y + 45, fit(sub, box.width - 56, META_FONT), "zone-count");
      if (!zone.cards.length && !zone.clusters.length) label(group, box.x + 14, box.y + 82, zone.id === "unplaced" && model.usesMap ? "Nothing yet" : "No hosts observed", "zone-empty");
      layer.append(group);
    }
    if (!model.zones.length) label(layer, layout.world.width / 2, layout.world.height / 2, "Waiting for the run's first events", "canvas-empty");
  }

  drawTray(layer, layout, chips) {
    if (!chips.items.some((item) => item.key === "controller")) return;
    label(layer, layout.tray.x + 4, layout.tray.y + layout.tray.height / 2 + 4, "No host target", "tray-label");
  }

  // Shown only for the selected agent: the agent that queued it and where that agent stood. This is
  // task lineage, recorded in the log. It is not a claim that the two hosts can reach each other.
  drawLineage(layer, state, model, layout, selected) {
    if (selected?.kind !== "agent") return;
    const task = state.tasks[selected.id];
    const from = parentPlace(state, selected.id);
    if (!task || !from) return;
    const boxFor = (target) => {
      const id = resolveTarget(state, target);
      const key = id ? keyForHost(model, id) : null;
      return key ? layout.positions.get(key) ?? layout.clusters.get(key) : null;
    };
    const a = boxFor(from);
    const b = boxFor(task.at?.target ?? task.lastAt?.target ?? task.subject);
    if (!a || !b || a === b) return;
    const start = centerOf(a);
    const end = centerOf(b);
    const horizontal = Math.abs(end.x - start.x) > Math.abs(end.y - start.y);
    const edge = (box, other) => (horizontal
      ? { x: other.x > box.x + box.width / 2 ? box.x + box.width : box.x, y: box.y + box.height / 2 }
      : { x: box.x + box.width / 2, y: other.y > box.y + box.height / 2 ? box.y + box.height : box.y });
    const p = edge(a, end);
    const q = edge(b, start);
    const mx = (p.x + q.x) / 2;
    const my = (p.y + q.y) / 2;
    const d = horizontal ? `M ${p.x} ${p.y} C ${mx} ${p.y}, ${mx} ${q.y}, ${q.x} ${q.y}` : `M ${p.x} ${p.y} C ${p.x} ${my}, ${q.x} ${my}, ${q.x} ${q.y}`;
    const group = svg("g", { class: "lineage" });
    group.append(svg("title", {}, "Task lineage: the agent that queued this one last worked here. Not a network connection."));
    group.append(svg("path", { d, class: "lineage-line", "marker-end": "url(#lineage-arrow)" }));
    layer.append(group);
  }

  drawRelations(layer, state, layout, selected) {
    for (const edge of Object.values(state.edges)) {
      const from = layout.positions.get(hostOf(state, edge.src));
      const to = layout.positions.get(hostOf(state, edge.dst));
      if (!from || !to || from === to) continue;
      const isSelected = selected?.kind === "edge" && selected.id === edge.id;
      const group = svg("g", { class: `relation-edge ${relationClass(edge.kind)}${isSelected ? " selected" : ""}` });
      const a = centerOf(from);
      const b = centerOf(to);
      const d = `M ${a.x} ${a.y} L ${b.x} ${b.y}`;
      group.append(svg("title", {}, `${edge.kind.replaceAll("_", " ")}: ${relationClass(edge.kind) === "unverified" ? "observed, not validated" : "discovered network relation"}`));
      group.append(svg("path", { d, class: "edge-visible" }));
      const hit = svg("path", { d, class: "edge-hit", role: "button", tabindex: "0", "data-focus-key": `edge:${edge.id}`, "aria-label": `Relationship ${edge.kind.replaceAll("_", " ")}` });
      activate(hit, () => this.onSelect?.({ kind: "edge", id: edge.id }));
      group.append(hit);
      layer.append(group);
    }
  }

  drawCard(layer, card, box, occupants, { focus, objectives, spotlight }) {
    const line = occupantLine(occupants);
    const busy = occupants.some((item) => ["investigating", "assigned", "blocked"].includes(item.phase));
    const faded = spotlight && !spotlight.hosts.has(card.id);
    const className = [
      "host-card", card.kind === "alias" ? "alias" : classToken(card.status), card.weaknessCount ? "weak" : "",
      busy ? "occupied" : "", card.chain ? `in-chain chain-${classToken(card.chain.status)}` : "", focus === card.id ? "selected" : "",
      objectives.has(card.id) ? "validated-objective" : "", faded ? "faded" : "",
    ].filter(Boolean).join(" ");
    // The friendly map name is shown; the raw id stays in the tooltip for technical reference.
    const shown = card.display ?? card.label;
    const group = svg("g", { class: className, role: "button", tabindex: "0", "data-node-id": card.id, "data-focus-key": card.key, "aria-label": `${shown}, ${card.status}${line ? `, ${line}` : ""}` });
    group.append(svg("title", {}, [shown, shown !== card.label ? card.label : null, line].filter(Boolean).join("\n")));
    group.append(svg("rect", { x: box.x, y: box.y, width: box.width, height: box.height, rx: 8 }));
    if (card.weaknessCount) label(group, box.x + 15, box.y + 30, "★", "host-star");
    else group.append(svg("circle", { cx: box.x + 15, cy: box.y + 25, r: 4.5, class: "host-dot" }));
    label(group, box.x + 29, box.y + 30, fit(shown, box.width - 38, TITLE_FONT), "host-title");
    const room = box.width - 22 - occupants.length * CHIP_SPACE;
    if (room > 34) label(group, box.x + 14, box.y + 51, fit(restingLine(card), room, META_FONT), "host-meta");
    this.drawSteps(group, card, box);
    if (objectives.has(card.id)) {
      group.append(svg("circle", { cx: box.x + box.width - 15, cy: box.y + 20, r: 8, class: "validated-badge" }));
      label(group, box.x + box.width - 15, box.y + 23.5, "✓", "validation-check");
    }
    activate(group, () => this.onSelect?.(card.kind === "alias" ? { kind: "alias", id: card.id } : { kind: "node", id: card.id }));
    layer.append(group);
  }

  drawSteps(group, card, box) {
    if (!card.chain) return;
    card.chain.steps.slice(0, MAX_STEP_BADGES).forEach((step, index) => {
      const x = box.x + 14 + index * 21;
      group.append(svg("circle", { cx: x, cy: box.y, r: 9.5, class: "step-badge" }));
      label(group, x, box.y + 4, String(step), "step-number");
    });
  }

  drawMember(layer, member, box, focus, occupants) {
    const shown = member.display ?? member.label;
    const group = svg("g", { class: `host-member ${classToken(member.status)}${focus === member.id ? " selected" : ""}${occupants.length ? " occupied" : ""}`, role: "button", tabindex: "0", "data-focus-key": member.key, "aria-label": `${shown}, ${member.status}` });
    group.append(svg("rect", { x: box.x, y: box.y, width: box.width, height: box.height, rx: 5 }));
    group.append(svg("circle", { cx: box.x + 11, cy: box.y + 13, r: 3, class: "host-dot" }));
    label(group, box.x + 20, box.y + 17, fit(shown, box.width - 26 - occupants.length * CHIP_SPACE, META_FONT), "member-label");
    activate(group, () => this.onSelect?.(member.kind === "alias" ? { kind: "alias", id: member.id } : { kind: "node", id: member.id }));
    layer.append(group);
  }

  drawCluster(layer, cluster, box, occupants) {
    const count = cluster.members.length;
    const seen = cluster.members.filter((member) => member.observed).length;
    const titles = { family: cluster.label, unmapped: `${count} unmapped`, outside: plural(count, "host") };
    const metas = { family: `${plural(count, "host")}, ${seen} seen`, unmapped: "Targets with no host", outside: "Out of scope" };
    const title = titles[cluster.kind] ?? `${count} discovered`;
    const meta = metas[cluster.kind] ?? "Awaiting an agent";
    const group = svg("g", { class: `host-cluster${cluster.open ? " open" : ""}`, role: "button", tabindex: "0", "data-focus-key": cluster.id, "aria-expanded": String(cluster.open), "aria-label": `${title}, ${meta}, ${cluster.open ? "collapse" : "expand"}` });
    group.append(svg("rect", { x: box.x, y: box.y, width: box.width, height: box.height, rx: 8 }));
    label(group, box.x + 12, box.y + 20, fit(title, box.width - 36, CLUSTER_FONT), "cluster-title");
    if (!occupants.length) label(group, box.x + 12, box.y + 37, fit(meta, box.width - 36, META_FONT), "cluster-meta");
    label(group, box.x + box.width - 18, box.y + 22, cluster.open ? "−" : "+", "cluster-toggle");
    activate(group, () => this.toggleCluster(cluster.id));
    layer.append(group);
  }

  drawNodes(layer, state, model, layout, placed, selected) {
    const context = {
      focus: focusFor(state, selected),
      objectives: new Set([...objectiveNodes(state)].map((id) => hostOf(state, id))),
      spotlight: agentFocus(state, selected),
    };
    const occupantsOf = (key) => placed.filter((item) => item.key === key);
    for (const zone of model.zones) {
      for (const card of zone.cards) {
        const box = layout.positions.get(card.key);
        if (box) this.drawCard(layer, card, box, occupantsOf(card.key), context);
      }
      for (const cluster of zone.clusters) {
        const box = layout.clusters.get(cluster.id);
        if (box) this.drawCluster(layer, cluster, box, occupantsOf(cluster.id));
        if (!cluster.open) continue;
        for (const member of cluster.members) {
          const memberBox = layout.positions.get(member.key);
          if (memberBox) this.drawMember(layer, member, memberBox, context.focus, occupantsOf(member.key));
        }
      }
    }
  }

  drawOverflow(layer, overflow) {
    for (const item of overflow) {
      const group = svg("g", { class: "chip-overflow" });
      group.append(svg("rect", { x: item.x - 18, y: item.y - 9, width: 36, height: 18, rx: 9 }));
      label(group, item.x, item.y + 4, `+${item.count}`);
      layer.append(group);
    }
  }

  sync(state, selected, continuous = false) {
    this.selected = selected;
    this.last = { state, selected };
    const width = this.root.clientWidth || FALLBACK_SIZE.width;
    const height = this.root.clientHeight || FALLBACK_SIZE.height;
    const model = boardModel(state, {
      expanded: this.expanded, focus: focusFor(state, selected), chainId: selected?.kind === "chain" ? selected.id : null,
    });
    const layout = layoutBoard(model, { width, height });
    const changed = !this.world || this.world.width !== layout.world.width || this.world.height !== layout.world.height;
    this.world = layout.world;
    if (!this.view || (!this.manualView && changed)) this.fit();

    const placed = placeAgents(state, model, { includeEnded: true });
    const chips = chipPositions(placed, layout);
    const zones = svg("g", { class: "zones-layer" });
    const relations = svg("g", { class: "edges-layer" });
    const nodes = svg("g", { class: "nodes-layer" });
    const lineage = svg("g", { class: "lineage-layer" });
    const overflow = svg("g", { class: "overflow-layer" });
    this.drawZones(zones, model, layout);
    this.drawTray(zones, layout, chips);
    this.drawRelations(relations, state, layout, selected);
    this.drawNodes(nodes, state, model, layout, placed, selected);
    this.drawLineage(lineage, state, model, layout, selected);
    this.drawOverflow(overflow, chips.overflow);
    this.boardLayer.classList.toggle("has-chain", Boolean(model.chain));
    const focused = document.activeElement?.getAttribute?.("data-focus-key");
    this.boardLayer.replaceChildren(zones, relations, nodes, lineage, overflow);
    if (focused) {
      [...this.boardLayer.querySelectorAll("[data-focus-key]")]
        .find((node) => node.getAttribute("data-focus-key") === focused)?.focus({ preventScroll: true });
    }
    // Agents launch from the Orchestrator, shown above the board, so they enter from the top-centre
    // and travel down into the zone they were dispatched to. A reassigned agent routes back through
    // here first (see Movement.route).
    const origin = { x: layout.world.width / 2, y: -28 };
    const names = workerLabels(state);
    const spotlight = agentFocus(state, selected);
    const focusHost = selected?.kind === "node" ? focusFor(state, selected) : null;
    const hostKey = focusHost ? keyForHost(model, focusHost) : null;
    const visible = chips.items.filter((item) => !item.hidden).map((item) => ({
      ...item.agent, x: item.x, y: item.y, phase: item.phase, workerName: names[item.agent.worker] ?? null,
      selected: selected?.kind === "agent" && selected.id === item.agent.id,
      faded: spotlight ? !spotlight.agents.has(item.agent.id) : Boolean(hostKey && item.key !== hostKey),
    }));
    this.movement.update(visible, origin, !continuous);
  }
}
