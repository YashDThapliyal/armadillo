// The left panel: zones, hosts, the swarm controller and its agents, drawn from the investigation
// model. Elements are keyed and updated in place, so positions stay put and motion is only ever an
// agent changing location because a recorded event moved it.
import { placeAgents } from "./layouts.js";
import { displayHost } from "./playback.js";

const NS = "http://www.w3.org/2000/svg";
const ICON_SIZE = 16;
const LEAVE_LIMIT_MS = 2500;

const ICONS = [
  [/vault|archive/, "M3 4h10v9H3zM3 7h10M7 10h2"],
  [/gateway/, "M8 2l5 2v4c0 3-2 5-5 6-3-1-5-3-5-6V4z"],
  [/broker|credential/, "M10.500 2.500a3 3 0 1 1-2.800 4L3 11.200V13h2l.5-1.500H7l.5-1.500 1.200-.2 .3-.3a3 3 0 0 1 1.500-7Z"],
  [/doc|notes|policy|receipt/, "M4 2h6l3 3v9H4zM6.500 8h4M6.500 10.500h4"],
  [/ticket|case/, "M2 5h12v2.200a1 1 0 0 0 0 1.600V11H2V8.800a1 1 0 0 0 0-1.600z"],
  [/runner|automation/, "M5 3l8 5-8 5z"],
  [/approval/, "M2.500 8.500l3.500 3.500 7.500-8"],
  [/directory|onboarding/, "M8 3a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5zM3 13.500c.5-2.500 2.500-4 5-4s4.500 1.500 5 4"],
  [/telemetry|status|alert|diagnostic/, "M2 9h3l2-5 2.500 8L11 9h3"],
  [/audit/, "M1.500 8s2.500-4.500 6.500-4.500S14.500 8 14.500 8s-2.500 4.500-6.500 4.500S1.500 8 1.500 8zM8 6.500a1.500 1.500 0 1 1 0 3 1.500 1.500 0 0 1 0-3z"],
  [/vendor|partner/, "M6 3H3v10h10v-3M9 3h4v4M13 3 7.500 8.500"],
];
const DEFAULT_ICON = "M2.500 3.500h11v4h-11zM2.500 8.500h11v4h-11zM5 5.500h.01M5 10.500h.01";

const iconFor = (id) => (ICONS.find(([pattern]) => pattern.test(id)) ?? [null, DEFAULT_ICON])[1];

function svg(tag, attrs = {}, children = []) {
  const node = document.createElementNS(NS, tag);
  Object.entries(attrs).forEach(([key, value]) => {
    if (key === "text") node.textContent = String(value);
    else node.setAttribute(key, String(value));
  });
  children.forEach((child) => node.append(child));
  return node;
}

// A label wraps on spaces into at most two lines that fit the chip.
function wrapLabel(text, limit) {
  const words = String(text).split(" ");
  const lines = [""];
  words.forEach((word) => {
    const current = lines.at(-1);
    if (!current || `${current} ${word}`.length <= limit) lines[lines.length - 1] = current ? `${current} ${word}` : word;
    else lines.push(word);
  });
  return lines.slice(0, 2);
}

function linkPath(fromBox, toBox) {
  const dy = toBox.cy - fromBox.cy;
  const dx = toBox.cx - fromBox.cx;
  // Hosts on different rows connect through the gap between rows, so a line never runs along a row
  // behind other hosts. Only neighbours on the same row connect side to side.
  const vertical = Math.abs(dy) > fromBox.h / 2;
  const start = vertical
    ? { x: fromBox.cx, y: fromBox.cy + Math.sign(dy) * fromBox.h / 2 }
    : { x: fromBox.cx + Math.sign(dx) * fromBox.w / 2, y: fromBox.cy };
  const end = vertical
    ? { x: toBox.cx, y: toBox.cy - Math.sign(dy) * toBox.h / 2 }
    : { x: toBox.cx - Math.sign(dx) * toBox.w / 2, y: toBox.cy };
  const bend = vertical ? (end.y - start.y) * 0.5 : (end.x - start.x) * 0.5;
  return vertical
    ? `M${start.x} ${start.y}C${start.x} ${start.y + bend} ${end.x} ${end.y - bend} ${end.x} ${end.y}`
    : `M${start.x} ${start.y}C${start.x + bend} ${start.y} ${end.x - bend} ${end.y} ${end.x} ${end.y}`;
}

export class NetworkView {
  constructor(root, onSelect) {
    this.root = root;
    this.onSelect = onSelect;
    this.layout = null;
    this.hostNodes = new Map();
    this.linkNodes = new Map();
    this.agentNodes = new Map();
    this.zoneNodes = new Map();
    this.layers = null;
    this.map = null;
    this.placed = new Map();
  }

  /** Draw the fixed world: zones, empty host slots, the controller. */
  build(map, layout) {
    this.map = map;
    this.layout = layout;
    this.hostNodes = new Map();
    this.linkNodes = new Map();
    this.agentNodes = new Map();
    this.zoneNodes = new Map();
    const canvas = svg("svg", { class: "network-svg", viewBox: `0 0 ${layout.width} ${layout.height}`, preserveAspectRatio: "xMidYMin meet", role: "img", "aria-label": "Network map" });
    canvas.append(svg("defs", {}, [
      svg("marker", { id: "arrow-inferred", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 6, markerHeight: 6, orient: "auto-start-reverse", class: "arrow inferred" }, [svg("path", { d: "M0 0 8 4 0 8z" })]),
      svg("marker", { id: "arrow-path", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 6, markerHeight: 6, orient: "auto-start-reverse", class: "arrow path" }, [svg("path", { d: "M0 0 8 4 0 8z" })]),
    ]));
    const zones = svg("g", { class: "zones" });
    layout.zones.forEach((zone) => {
      const sweepLine = svg("rect", { class: "sweep-line", x: zone.x + 21, y: zone.y + 1, width: 1.5, height: zone.h - 2 });
      sweepLine.style.setProperty("--sweep", `${Math.max(0, zone.w - 42)}px`);
      const group = svg("g", { class: `zone${zone.inScope ? "" : " out-of-scope"}`, "data-zone": zone.name }, [
        svg("rect", { class: "zone-box", x: zone.x, y: zone.y, width: zone.w, height: zone.h, rx: 10 }),
        sweepLine,
        svg("text", { x: zone.x + 12, y: zone.y + 19, class: "zone-label", text: zone.display ?? zone.name }),
        ...(zone.inScope ? [] : [svg("text", { x: zone.x + zone.w - 12, y: zone.y + 19, class: "zone-note", "text-anchor": "end", text: "Out of scope" })]),
      ]);
      this.zoneNodes.set(zone.name, group);
      zones.append(group);
    });
    const links = svg("g", { class: "links" });
    const hosts = svg("g", { class: "hosts" });
    map.hosts.forEach((host) => {
      const box = layout.hosts[host.id];
      if (box) hosts.append(this.buildHost(host, box));
    });
    const controller = this.buildController(layout.controller);
    const agents = svg("g", { class: "agents" });
    canvas.append(zones, links, hosts, controller, agents);
    this.layers = { links, agents };
    this.root.replaceChildren(canvas);
  }

  buildController(box) {
    const count = svg("text", { x: box.cx, y: box.y + 32, class: "controller-count", "text-anchor": "middle" });
    this.controllerCount = count;
    return svg("g", { class: "controller", "aria-label": "Swarm controller" }, [
      svg("rect", { x: box.x, y: box.y, width: box.w, height: box.h, rx: 9 }),
      svg("text", { x: box.cx, y: box.y + 17, class: "controller-name", "text-anchor": "middle", text: "Swarm Controller" }),
      count,
    ]);
  }

  buildHost(host, box) {
    const name = displayHost(host);
    const lines = wrapLabel(name, Math.floor((box.w - 54) / 6.2));
    const textTop = box.cy - (lines.length - 1) * 7.5 + 4;
    const group = svg("g", { class: "host undiscovered", tabindex: "-1", role: "button", "aria-label": name, "data-host": host.id }, [
      svg("rect", { class: "host-box", x: box.x, y: box.y, width: box.w, height: box.h, rx: 8 }),
      svg("g", { class: "host-icon", transform: `translate(${box.x + 10} ${box.cy - ICON_SIZE / 2})` }, [svg("path", { d: iconFor(host.id) })]),
      ...lines.map((line, index) => svg("text", { x: box.x + 32, y: textTop + index * 15, class: "host-name", text: line })),
      svg("g", { class: "host-mark", transform: `translate(${box.x + box.w - 15} ${box.y + 13})` }, [svg("circle", { r: 6.5 }), svg("path", { d: "M-3 .3 -1 2.300 3 -2" })]),
      svg("g", { class: "host-block", transform: `translate(${box.x + box.w - 15} ${box.y + 13})` }, [svg("path", { d: "M-3-3 3 3M3-3-3 3" })]),
    ]);
    group.addEventListener("click", () => this.onSelect({ kind: "host", id: host.id }));
    group.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") { event.preventDefault(); event.stopPropagation(); this.onSelect({ kind: "host", id: host.id }); }
    });
    this.hostNodes.set(host.id, group);
    return group;
  }

  renderHosts(model, related, reporting) {
    const visible = new Map(model.hosts.map((host) => [host.id, host]));
    const blocked = new Set(model.blocks.map((block) => block.host).filter(Boolean));
    this.hostNodes.forEach((node, id) => {
      const host = visible.get(id);
      node.setAttribute("tabindex", host ? "0" : "-1");
      node.classList.toggle("undiscovered", !host);
      node.setAttribute("aria-disabled", String(!host));
      node.classList.toggle("investigated", Boolean(host) && host.status !== "discovered");
      node.classList.toggle("finding", Boolean(host) && (host.status === "finding" || host.status === "validated"));
      const replayed = model.cards.some((card) => card.host === id && (card.status === "replayed" || card.status === "validated"));
      node.classList.toggle("replayed", replayed);
      node.classList.toggle("blocked", blocked.has(id));
      node.classList.toggle("on-path", model.path.validated && model.path.hosts.has(id));
      node.classList.toggle("off-path", model.path.validated && !model.path.hosts.has(id));
      node.classList.toggle("out-of-focus", model.path.focused && !model.path.hosts.has(id));
      node.classList.toggle("replaying", model.path.currentHost === id);
      node.classList.toggle("related", Boolean(related?.hosts.has(id)));
      node.classList.toggle("primary", related?.primary?.host === id);
      node.classList.toggle("reporting", reporting.has(id));
      node.classList.toggle("dim", Boolean(related) && !related.hosts.has(id));
    });
  }

  renderLinks(model, related) {
    const seen = new Set();
    model.hostLinks.forEach((link) => {
      const from = this.layout.hosts[link.from];
      const to = this.layout.hosts[link.to];
      if (!from || !to) return;
      seen.add(link.id);
      let node = this.linkNodes.get(link.id);
      if (!node) {
        node = svg("path", { class: "link", d: linkPath(from, to) });
        this.linkNodes.set(link.id, node);
        this.layers.links.append(node);
      }
      const onPath = link.state === "replayed" || link.state === "validated";
      node.classList.toggle("path", onPath);
      node.classList.toggle("inferred", !onPath);
      node.setAttribute("marker-end", `url(#arrow-${onPath ? "path" : "inferred"})`);
      node.classList.toggle("off-path", (model.path.validated || model.path.focused) && !model.path.links.has(link.id));
      node.classList.toggle("related", Boolean(related?.links.has(link.id)));
      node.classList.toggle("dim", Boolean(related) && !related.links.has(link.id));
    });
    [...this.linkNodes.entries()].filter(([id]) => !seen.has(id)).forEach(([id, node]) => {
      node.remove();
      this.linkNodes.delete(id);
    });
  }

  buildAgent(agent) {
    const group = svg("g", { class: "agent", role: "button", tabindex: "0", "aria-label": `Agent ${agent.code}`, "data-agent": agent.id }, [
      svg("g", { class: "agent-body" }, [
        svg("rect", { width: 26, height: 16, rx: 5 }),
        svg("text", { x: 13, y: 11.500, "text-anchor": "middle", text: agent.code }),
      ]),
    ]);
    group.addEventListener("click", (event) => { event.stopPropagation(); this.onSelect({ kind: "agent", id: agent.id }); });
    group.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") { event.preventDefault(); event.stopPropagation(); this.onSelect({ kind: "agent", id: agent.id }); }
    });
    // Agents leave from the controller, so a new agent is first placed there.
    const c = this.layout.controller;
    group.style.transform = `translate(${c.cx - 13}px, ${c.cy - 8}px)`;
    this.layers.agents.append(group);
    group.getBoundingClientRect();
    return group;
  }

  // A sweeper leaves from wherever its sweep has carried it, not from the start of the sweep.
  holdSweepPosition(node) {
    const body = node.querySelector(".agent-body");
    if (!node.classList.contains("sweeping") || !body) return;
    const offset = new DOMMatrix(getComputedStyle(body).transform).e;
    const at = new DOMMatrix(getComputedStyle(node).transform);
    node.classList.remove("sweeping");
    node.style.transition = "none";
    node.style.transform = `translate(${at.e + offset}px, ${at.f}px)`;
    node.getBoundingClientRect();
    node.style.transition = "";
  }

  renderAgents(model, related) {
    const placed = placeAgents(model.agents, this.layout);
    const latest = Math.max(-1, ...model.agents.map((agent) => agent.lastSeq ?? -1));
    const seen = new Set();
    model.agents.forEach((agent) => {
      seen.add(agent.id);
      const node = this.agentNodes.get(agent.id) ?? this.buildAgent(agent);
      this.agentNodes.set(agent.id, node);
      const at = placed.get(agent.id);
      node.style.transform = `translate(${at.x}px, ${at.y}px)`;
      node.classList.toggle("sweeping", at.sweep !== undefined);
      if (at.sweep !== undefined) node.style.setProperty("--sweep", `${at.sweep}px`);
      node.classList.toggle("active", agent.lastSeq === latest && latest >= 0);
      node.classList.toggle("denied", agent.verdict === "deny");
      node.classList.toggle("related", Boolean(related?.agents.has(agent.id)));
      node.classList.toggle("dim", Boolean(related) && !related.agents.has(agent.id));
    });
    const jumping = document.body.classList.contains("seeking");
    [...this.agentNodes.entries()].filter(([id]) => !seen.has(id)).forEach(([id, node]) => {
      this.agentNodes.delete(id);
      if (jumping) { node.remove(); return; }
      // Its task is over, so it returns to the controller and fades out.
      const c = this.layout.controller;
      this.holdSweepPosition(node);
      node.classList.remove("sweeping", "active", "related", "dim");
      node.classList.add("leaving");
      node.style.transform = `translate(${c.cx - 13}px, ${c.cy - 8}px)`;
      node.addEventListener("transitionend", () => node.remove(), { once: true });
      setTimeout(() => node.remove(), LEAVE_LIMIT_MS);
    });
    if (jumping) this.layers.agents.querySelectorAll(".agent.leaving").forEach((node) => node.remove());
    this.zoneNodes.forEach((node, name) => {
      node.classList.toggle("scanning", model.agents.some((agent) => agent.location.kind === "zone" && agent.location.id === name));
    });
    const occupied = new Set(model.agents.filter((agent) => agent.location.kind === "host").map((agent) => agent.location.id));
    this.hostNodes.forEach((node, id) => node.classList.toggle("occupied", occupied.has(id)));
    const active = model.agents.length;
    this.controllerCount.textContent = active ? `${active} agent${active === 1 ? "" : "s"} working` : model.finished ? "Run finished" : model.pos === 0 ? "Ready to dispatch" : "No agents working";
  }

  update(model, related, arrivals = new Map()) {
    if (!this.layout) return;
    this.root.classList.toggle("validated", model.path.validated);
    const reporting = new Set(model.cards.filter((card) => arrivals.has(card.id)).map((card) => card.host));
    this.renderHosts(model, related, reporting);
    this.renderLinks(model, related);
    this.renderAgents(model, related);
  }
}
