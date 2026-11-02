// Attack graph view: Cytoscape.js driven entirely by state. sync(state) is idempotent, so
// scrubbing the timeline just calls it with a different state.
import { chainPath, validatedChains } from "./state.js";

const ZONE_W = 250;
const ZONE_H = 400;
const ZONE_GAP = 40;
const VENDOR_GAP = 90;
const ROW_H = 92;
const ROW_TOP = 90;
const CAP_STRIP_GAP = 50;
const FIT_PADDING = 24;

const cssVar = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

function stylesheet() {
  const v = {
    ink: cssVar("--ink"), muted: cssVar("--muted"), line: cssVar("--line"), panel: cssVar("--panel"),
    discovered: cssVar("--st-discovered"), probed: cssVar("--st-probed"),
    compromised: cssVar("--st-compromised"), chain: cssVar("--chain"), zone: cssVar("--zone-fill"),
    vendor: cssVar("--vendor"),
  };
  return [
    { selector: "node", style: {
      label: "data(label)", color: v.ink, "font-size": 13, "font-family": "ui-monospace, Menlo, monospace",
      "text-valign": "bottom", "text-margin-y": 6, width: 46, height: 46, "border-width": 2,
      "background-color": v.discovered, "border-color": v.line, "text-wrap": "wrap", "text-max-width": 140,
      "z-index-compare": "manual", "z-index": 10,
    } },
    { selector: "node[kind = 'host']", style: { shape: "round-rectangle" } },
    { selector: "node[kind = 'capability']", style: { shape: "diamond", width: 40, height: 40 } },
    { selector: "node.probed", style: { "background-color": v.probed } },
    { selector: "node.compromised", style: { "background-color": v.compromised, "border-color": v.compromised } },
    { selector: "node.inchain", style: { "background-color": v.chain, "border-color": v.chain, "border-width": 5, width: 54, height: 54 } },
    { selector: "node:selected", style: { "border-color": v.ink, "border-width": 4 } },
    { selector: "node.zone", style: {
      shape: "round-rectangle", width: ZONE_W, height: ZONE_H, "background-color": v.zone, "background-opacity": 1,
      "border-width": 1.5, "border-color": v.line, label: "data(label)", "text-valign": "top", "text-halign": "center",
      "text-margin-y": 22, "font-size": 14, "font-weight": 700, color: v.muted, "text-wrap": "none", "text-transform": "uppercase",
      events: "no", "z-index": 0,
    } },
    { selector: "node.zone.vendor", style: { "border-style": "dashed", "border-color": v.vendor, "border-width": 2.5, color: v.vendor } },
    { selector: "node.strip", style: { shape: "round-rectangle", width: "data(w)", height: 110, "background-color": v.zone, "border-style": "dotted", events: "no" } },
    { selector: "edge", style: {
      width: 2, "line-color": v.line, "target-arrow-color": v.line, "target-arrow-shape": "triangle",
      "curve-style": "bezier", "z-index-compare": "manual", "z-index": 5, label: "data(kind)", "font-size": 10, color: v.muted, "text-rotation": "autorotate",
      "text-background-color": v.panel, "text-background-opacity": 0.9, "text-background-padding": 2,
    } },
    { selector: "edge.inchain", style: { width: 5, "line-color": v.chain, "target-arrow-color": v.chain, "line-style": "solid", color: v.chain, "z-index": 9 } },
    { selector: "edge.synthetic", style: { "line-style": "dashed", label: "" } },
    { selector: "edge[kind = 'runs_on']", style: { label: "" } }, // too short a line to hold its label
  ];
}

function zoneColumns(state) {
  const names = [...new Set([...state.zones, ...state.outOfScopeZones])];
  let x = 0;
  const cols = {};
  for (const name of names) {
    const outside = state.outOfScopeZones.includes(name);
    if (outside) x += VENDOR_GAP - ZONE_GAP;
    cols[name] = { x: x + ZONE_W / 2, outside };
    x += ZONE_W + ZONE_GAP;
  }
  return { cols, width: Math.max(0, x - ZONE_GAP) };
}

function nodePositions(state, cols, width) {
  const used = {};
  const pos = {};
  let caps = 0;
  const stripY = ZONE_H + CAP_STRIP_GAP;
  for (const n of Object.values(state.nodes)) {
    const col = n.zone ? cols[n.zone] : null;
    if (col) {
      const row = (used[n.zone] = (used[n.zone] ?? -1) + 1);
      pos[n.id] = { x: col.x, y: ROW_TOP + row * ROW_H };
    } else {
      pos[n.id] = { x: 120 + (caps % 6) * 170 + Math.floor(caps / 6) * 40, y: stripY + 60 + Math.floor(caps / 6) * 60 };
      caps += 1;
    }
  }
  return { pos, stripY, stripW: width };
}

export class GraphView {
  constructor(container, onSelectNode) {
    this.cy = window.cytoscape({
      container, elements: [], style: stylesheet(), minZoom: 0.3, maxZoom: 2.2,
    });
    this.nodeCount = 0;
    this.cy.on("tap", "node", (evt) => {
      const id = evt.target.id();
      if (!id.startsWith("zone:") && id !== "strip") onSelectNode(id);
    });
    this.cy.on("tap", (evt) => { if (evt.target === this.cy) onSelectNode(null); });
  }

  restyle() {
    this.cy.style(stylesheet());
  }

  resize() {
    this.cy.resize();
    this.cy.fit(undefined, FIT_PADDING);
  }

  sync(state, selectedId) {
    const { cols, width } = zoneColumns(state);
    const { pos, stripY, stripW } = nodePositions(state, cols, width);
    const chains = validatedChains(state);
    const lit = this.litSets(state, chains);
    const wanted = this.desiredElements(state, cols, pos, { stripY, stripW, lit });
    this.cy.batch(() => {
      this.removeStale(wanted);
      for (const w of wanted) this.upsert(w);
      this.cy.nodes().unselect();
      if (selectedId) this.cy.getElementById(selectedId).select();
    });
    const count = Object.keys(state.nodes).length;
    if (count !== this.nodeCount || this.cy.nodes().length !== this.lastTotal) this.cy.fit(undefined, FIT_PADDING);
    this.nodeCount = count;
    this.lastTotal = this.cy.nodes().length;
  }

  litSets(state, chains) {
    const nodes = new Set();
    const edges = new Set();
    const synthetic = [];
    for (const c of chains) {
      const p = chainPath(state, c);
      p.nodes.forEach((n) => nodes.add(n));
      p.edges.forEach((e) => edges.add(e));
      synthetic.push(...p.synthetic);
    }
    return { nodes, edges, synthetic };
  }

  desiredElements(state, cols, pos, { stripY, stripW, lit }) {
    const out = [];
    for (const [name, c] of Object.entries(cols)) {
      const label = c.outside ? `${name} - out of scope` : name;
      out.push({ id: `zone:${name}`, group: "nodes", data: { label }, classes: `zone${c.outside ? " vendor" : ""}`,
        position: { x: c.x, y: ZONE_H / 2 }, locked: true });
    }
    if (Object.values(state.nodes).some((n) => !n.zone)) {
      out.push({ id: "strip", group: "nodes", data: { label: "capabilities", w: stripW }, classes: "zone strip",
        position: { x: stripW / 2, y: stripY + 60 }, locked: true });
    }
    for (const n of Object.values(state.nodes)) {
      const classes = [n.status, lit.nodes.has(n.id) ? "inchain" : ""].filter(Boolean).join(" ");
      out.push({ id: n.id, group: "nodes", data: { label: n.label, kind: n.kind }, classes, position: pos[n.id] });
    }
    for (const e of Object.values(state.edges)) {
      if (!state.nodes[e.src] || !state.nodes[e.dst]) continue;
      out.push({ id: e.id, group: "edges", data: { source: e.src, target: e.dst, kind: e.kind },
        classes: lit.edges.has(e.id) ? "inchain" : "" });
    }
    for (const s of lit.synthetic) {
      out.push({ id: s.id, group: "edges", data: { source: s.src, target: s.dst, kind: "" }, classes: "inchain synthetic" });
    }
    return out;
  }

  removeStale(wanted) {
    const keep = new Set(wanted.map((w) => w.id));
    this.cy.elements().filter((ele) => !keep.has(ele.id())).remove();
  }

  upsert(w) {
    const existing = this.cy.getElementById(w.id);
    if (existing.empty()) {
      this.cy.add({ group: w.group, data: { id: w.id, ...w.data }, classes: w.classes, position: w.position, locked: w.locked });
      return;
    }
    existing.data(w.data);
    existing.classes(w.classes);
    if (w.position) existing.position(w.position);
  }
}
