// The right panel's graph: findings as cards in reserved places, relationships as directed lines
// between them, each carrying what actually passed along it. Updated in place, keyed by id.
import { el } from "./dom.js";
import { capabilityLabel } from "./investigation_index.js";
import { displayHost } from "./playback.js";

const NS = "http://www.w3.org/2000/svg";
const STATUS_TEXT = Object.freeze({ observed: "Observed", replayed: "Replayed", validated: "Validated" });

// Where the label sits along an edge. Edges sharing an end are closest together there, so a label
// moves toward the end that is its own, which keeps two labels on one junction from colliding.
const LABEL_NEAR_SOURCE = 0.3;
const LABEL_NEAR_TARGET = 0.7;
const LABEL_MIDDLE = 0.5;

function edgePath(from, to, labelAt) {
  const x1 = from.x + from.w / 2;
  const y1 = from.y + from.h;
  const x2 = to.x + to.w / 2;
  const y2 = to.y;
  const bend = (y2 - y1) * 0.5;
  const ease = 3 * labelAt ** 2 - 2 * labelAt ** 3;
  return { d: `M${x1} ${y1}C${x1} ${y1 + bend} ${x2} ${y2 - bend} ${x2} ${y2}`, mid: { x: x1 + (x2 - x1) * ease, y: y1 + (y2 - y1) * ease } };
}

const edgeText = (edge) => [...new Set(edge.capabilities)].map(capabilityLabel).join(", ");

export class EvidenceView {
  constructor(root, onSelect) {
    this.root = root;
    this.onSelect = onSelect;
    this.layout = null;
    this.cards = new Map();
    this.edges = new Map();
    this.map = null;
  }

  build(map, layout, width, allEdges = []) {
    this.allEdges = allEdges;
    this.map = map;
    this.layout = layout;
    this.cards = new Map();
    this.edges = new Map();
    this.svg = document.createElementNS(NS, "svg");
    this.svg.setAttribute("class", "evidence-svg");
    this.svg.setAttribute("width", String(width));
    this.svg.setAttribute("height", String(layout.height));
    const marker = (name) => {
      const node = document.createElementNS(NS, "marker");
      Object.entries({ id: `edge-${name}`, viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 6, markerHeight: 6, orient: "auto", class: `arrow ${name}` }).forEach(([key, value]) => node.setAttribute(key, String(value)));
      const tip = document.createElementNS(NS, "path");
      tip.setAttribute("d", "M0 0 8 4 0 8z");
      node.append(tip);
      return node;
    };
    const defs = document.createElementNS(NS, "defs");
    defs.append(marker("inferred"), marker("replayed"), marker("validated"));
    this.svg.append(defs);
    this.deck = el("div", { class: "cards" });
    this.labels = el("div", { class: "edge-labels" });
    const graph = el("div", { class: "graph" }, [this.svg, this.labels, this.deck]);
    graph.style.height = `${layout.height}px`;
    this.root.replaceChildren(graph);
  }

  hostName(id) {
    const host = this.map?.hosts.find((item) => item.id === id);
    return host ? displayHost(host) : id ?? "Unmapped";
  }

  buildCard(card) {
    const box = this.layout.positions[card.id];
    const status = el("span", { class: "card-status" });
    const agent = el("span", { class: "card-agent" });
    const node = el("button", {
      class: "card",
      attrs: { type: "button", "data-card": card.id },
      onclick: () => this.onSelect({ kind: "card", id: card.id }),
    }, [
      el("span", { class: "card-top" }, [
        el("span", { class: "card-code", text: card.code }),
        el("span", { class: "card-label", text: card.label }),
      ]),
      el("span", { class: "card-sub" }, [el("span", { class: "card-host", text: this.hostName(card.host) }), agent, status]),
    ]);
    node.style.left = `${box?.x ?? 0}px`;
    node.style.top = `${box?.y ?? 0}px`;
    node.style.width = `${box?.w ?? 200}px`;
    node.style.height = `${box?.h ?? 58}px`;
    this.deck.append(node);
    return { node, status, agent };
  }

  labelPosition(edge, allEdges) {
    if (allEdges.filter((other) => other.to === edge.to).length > 1) return LABEL_NEAR_SOURCE;
    if (allEdges.filter((other) => other.from === edge.from).length > 1) return LABEL_NEAR_TARGET;
    return LABEL_MIDDLE;
  }

  buildEdge(edge, allEdges) {
    const from = this.layout.positions[edge.from];
    const to = this.layout.positions[edge.to];
    if (!from || !to) return null;
    const { d, mid } = edgePath(from, to, this.labelPosition(edge, allEdges));
    const line = document.createElementNS(NS, "path");
    line.setAttribute("d", d);
    line.setAttribute("class", "edge");
    this.svg.append(line);
    const text = edgeText(edge);
    const label = text ? el("button", {
      class: "edge-label",
      text,
      attrs: { type: "button", title: `${text} passes from one finding to the next` },
      onclick: () => this.onSelect({ kind: "card", id: edge.to }),
    }) : null;
    if (label) {
      label.style.left = `${mid.x}px`;
      label.style.top = `${mid.y}px`;
      this.labels.append(label);
    }
    return { line, label };
  }

  renderCards(model, related, arrivals) {
    const seen = new Set();
    model.cards.forEach((card) => {
      seen.add(card.id);
      let parts = this.cards.get(card.id);
      if (!parts) {
        parts = this.buildCard(card);
        this.cards.set(card.id, parts);
      }
      const { node, status, agent } = parts;
      status.textContent = card.replayingNow ? `Step ${model.chain.currentStep} of ${model.chain.hops.length}` : STATUS_TEXT[card.status] ?? "";
      node.classList.toggle("replaying-now", card.replayingNow);
      node.classList.toggle("out-of-focus", model.path.focused && !card.inChain);
      agent.textContent = card.agent?.code ?? "";
      node.dataset.status = card.status;
      node.classList.toggle("arrived", arrivals.has(card.id));
      node.classList.toggle("side-step", card.sideStep);
      node.classList.toggle("outside", model.chain.status === "validated" && !card.inChain);
      node.classList.toggle("objective", card.isObjective);
      node.classList.toggle("selected", related?.primary?.card === card.id);
      node.classList.toggle("related", Boolean(related?.cards.has(card.id)));
      node.classList.toggle("dim", Boolean(related) && !related.cards.has(card.id));
    });
    [...this.cards.entries()].filter(([id]) => !seen.has(id)).forEach(([id, parts]) => {
      parts.node.remove();
      this.cards.delete(id);
    });
  }

  renderEdges(model, related, arrivals) {
    const seen = new Set();
    model.edges.forEach((edge) => {
      seen.add(edge.id);
      let parts = this.edges.get(edge.id);
      if (!parts) {
        parts = this.buildEdge(edge, this.allEdges);
        if (!parts) return;
        this.edges.set(edge.id, parts);
      }
      const { line, label } = parts;
      line.setAttribute("class", `edge ${edge.state}${arrivals.has(edge.id) ? " arrived" : ""}`);
      line.setAttribute("marker-end", `url(#edge-${edge.state})`);
      line.classList.toggle("related", Boolean(related?.edges.has(edge.id)));
      line.classList.toggle("dim", Boolean(related) && !related.edges.has(edge.id));
      if (label) {
        label.dataset.state = edge.state;
        label.classList.toggle("arrived", arrivals.has(edge.id));
        label.classList.toggle("dim", Boolean(related) && !related.edges.has(edge.id));
      }
    });
    [...this.edges.entries()].filter(([id]) => !seen.has(id)).forEach(([id, parts]) => {
      parts.line.remove();
      parts.label?.remove();
      this.edges.delete(id);
    });
  }

  update(model, related, arrivals) {
    if (!this.layout) return;
    this.renderEdges(model, related, arrivals);
    this.renderCards(model, related, arrivals);
  }

  boxOf(id) {
    return this.layout?.positions[id] ?? null;
  }
}
