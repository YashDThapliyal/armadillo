// Event-bound agent markers. A new agent leaves the controller and travels to its target, a
// reassigned one goes back through the controller first, and motion stops on arrival: nothing loops.
// The phase comes from events, so a marker is only ever where the log says its task is.
import { classToken } from "./dom.js";

const NS = "http://www.w3.org/2000/svg";
const CHIP_W = 36;
const CHIP_H = 18;
const MIN_LEG_MS = 380;
const MAX_LEG_MS = 900;
const MS_PER_PX = 1.5;
const ENDING = { done: " ✓", failed: " ×", returned: " ↩" };
const PHASE_WORDS = {
  enroute: "assigned to, no action yet at", investigating: "investigating", assigned: "assigned to", blocked: "blocked at",
  done: "finished at", failed: "failed at", returned: "returned from",
};

function svg(tag, attrs = {}, text) {
  const node = document.createElementNS(NS, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = text;
  return node;
}

// What pressing a canvas item does. The canvas redraws while a run plays, so the element under a
// press can be gone by the release and the browser then never fires a click on it. The canvas acts
// on press-then-release itself; click only serves the keyboard and assistive tech (detail 0).
export const activators = new WeakMap();

export function activate(node, handler) {
  activators.set(node, handler);
  node.addEventListener("click", (event) => {
    event.stopPropagation();
    if (event.detail === 0) handler();
  });
  node.addEventListener("keydown", (event) => {
    if (event.key === "Enter" || event.key === " ") { event.preventDefault(); handler(); }
  });
}

export function tweenPoint(from, to, progress) {
  const t = Math.min(1, Math.max(0, progress));
  const eased = t * t * (3 - 2 * t);
  return { x: from.x + (to.x - from.x) * eased, y: from.y + (to.y - from.y) * eased };
}

export const shouldAnimate = (snap, reducedMotion) => !snap && !reducedMotion;

const describe = (assignment) => {
  const where = assignment.target ?? "no recorded target";
  const worker = assignment.workerName ? `, hosted on ${assignment.workerName}` : "";
  return `${assignment.code}, ${assignment.role}, ${PHASE_WORDS[assignment.phase] ?? "at"} ${where}${worker}`;
};

export class Movement {
  constructor(layer, onSelect, reducedMotion = matchMedia("(prefers-reduced-motion: reduce)")) {
    this.layer = layer;
    this.onSelect = onSelect;
    this.reducedMotion = reducedMotion;
    this.items = new Map();
    this.frame = 0;
  }

  make(assignment, origin) {
    const group = svg("g", { class: "agent-marker", role: "button", tabindex: "0" });
    const title = svg("title");
    const pill = svg("rect", { x: -CHIP_W / 2, y: -CHIP_H / 2, width: CHIP_W, height: CHIP_H, rx: CHIP_H / 2 });
    const text = svg("text", { y: 0.5, "text-anchor": "middle", "dominant-baseline": "middle" }, assignment.code);
    group.append(title, pill, text);
    activate(group, () => this.onSelect?.({ kind: "agent", id: assignment.id }));
    this.layer.append(group);
    return { group, title, text, point: { ...origin }, route: [], key: null, worker: null };
  }

  route(item, assignment, origin, now) {
    this.advance(item, now);
    const destination = { x: assignment.x, y: assignment.y };
    const stops = item.key && item.worker !== assignment.worker ? [{ ...origin }, destination] : [destination];
    let start = item.point;
    let at = now;
    item.route = stops.map((stop) => {
      const duration = Math.max(MIN_LEG_MS, Math.min(MAX_LEG_MS, Math.hypot(stop.x - start.x, stop.y - start.y) * MS_PER_PX));
      const leg = { from: start, to: stop, at, duration };
      start = stop;
      at += duration;
      return leg;
    });
  }

  update(assignments, origin, snap = false) {
    const now = performance.now();
    const keep = new Set();
    for (const assignment of assignments) {
      keep.add(assignment.id);
      let item = this.items.get(assignment.id);
      if (!item) {
        item = this.make(assignment, origin);
        this.items.set(assignment.id, item);
      }
      const key = `${assignment.x}:${assignment.y}`;
      const description = describe(assignment);
      item.title.textContent = description;
      item.group.setAttribute("aria-label", description);
      item.group.setAttribute("class", `agent-marker role-${classToken(assignment.role ?? "agent")} phase-${assignment.phase}${assignment.selected ? " selected" : ""}${assignment.faded ? " faded" : ""}`);
      item.text.textContent = `${assignment.code}${ENDING[assignment.phase] ?? ""}`;
      if (!shouldAnimate(snap, this.reducedMotion.matches)) {
        item.point = { x: assignment.x, y: assignment.y };
        item.route = [];
      } else if (key !== item.key) {
        this.route(item, assignment, origin, now);
      }
      item.key = key;
      item.worker = assignment.worker ?? item.worker;
      this.advance(item, now);
    }
    for (const [id, item] of this.items) {
      if (keep.has(id)) continue;
      item.group.remove();
      this.items.delete(id);
    }
    if (!this.frame && [...this.items.values()].some((item) => item.route.length)) {
      this.frame = requestAnimationFrame((time) => this.tick(time));
    }
  }

  advance(item, now) {
    while (item.route.length) {
      const leg = item.route[0];
      const progress = (now - leg.at) / leg.duration;
      item.point = tweenPoint(leg.from, leg.to, progress);
      if (progress < 1) break;
      item.point = { ...leg.to };
      item.route.shift();
    }
    item.group.setAttribute("transform", `translate(${item.point.x} ${item.point.y})`);
  }

  tick(time) {
    this.frame = 0;
    for (const item of this.items.values()) this.advance(item, time);
    if ([...this.items.values()].some((item) => item.route.length)) {
      this.frame = requestAnimationFrame((next) => this.tick(next));
    }
  }
}
