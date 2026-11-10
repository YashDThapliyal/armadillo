// The small contextual panels: what is known about one finding, host or agent at this moment. All
// recorded text, model-written or tool output, goes in through textContent.
import { el } from "./dom.js";
import { capabilityLabel } from "./investigation_index.js";
import { displayHost } from "./playback.js";
import { redactEvidence } from "./state.js";

const MAX_EVIDENCE_CHARS = 420;
const ROLE_NAMES = Object.freeze({
  recon: "Recon: maps a zone and lists its hosts",
  specialist: "Specialist: probes one service for weaknesses",
  chainer: "Chainer: looks for a path through the shared evidence",
  validator: "Validator: independently replays a proposed chain",
});
const NETWORK_PREFIX = "network:";

const row = (label, value) => el("div", { class: "fact" }, [el("dt", { text: label }), el("dd", { text: redactEvidence(value) })]);
const rowNode = (label, node) => el("div", { class: "fact" }, [el("dt", { text: label }), el("dd", {}, [node])]);

function shell(onClose, title, subtitle, body) {
  return [
    el("div", { class: "inspector-head" }, [
      el("div", {}, [el("h3", { text: title }), subtitle ? el("p", { class: "inspector-sub", text: subtitle }) : el("span")]),
      el("button", { class: "inspector-close", text: "Close", attrs: { type: "button" }, onclick: onClose }),
    ]),
    el("dl", { class: "facts" }, body),
  ];
}

export function hostName(map, id) {
  const host = map?.hosts.find((item) => item.id === id);
  return host ? displayHost(host) : id ?? "Unmapped";
}

const zoneName = (map, zoneId) => map?.zones.find((zone) => zone.name === zoneId)?.display ?? zoneId ?? "Unknown";

const chips = (items, onPick) => el("span", { class: "chips" }, items.map((item) => (onPick
  ? el("button", { class: "chip", text: item.text, attrs: { type: "button" }, onclick: () => onPick(item.value) })
  : el("span", { class: "chip plain", text: item.text }))));

/** An excerpt of a tool's real output, credential values removed. */
export function evidenceExcerpt(state, evidenceId) {
  const output = evidenceId ? state.evidence[evidenceId]?.output : null;
  if (!output) return null;
  const text = redactEvidence(output).trim();
  return text.length > MAX_EVIDENCE_CHARS ? `${text.slice(0, MAX_EVIDENCE_CHARS)}…` : text;
}

function statusLine(card, chain) {
  if (card.status === "validated") {
    return card.sideStep ? "Validated in the replay, but nothing later in this chain needed what it earned." : "Validated: the independent replay confirmed this step.";
  }
  if (card.status === "replayed") return "Replayed by the validator. The chain's verdict is still pending.";
  if (chain.status === "validated" && !card.inChain) return "Observed: an agent really ran this, but the validated chain took a different route, so it was not replayed.";
  return "Observed: an agent ran this and the run recorded the result. Not independently replayed.";
}

function findingBody(card, model, state, map, select) {
  const needs = card.requires.filter((need) => !need.startsWith(NETWORK_PREFIX));
  const earns = card.grants.filter((grant) => !grant.startsWith(NETWORK_PREFIX));
  const parents = model.edges.filter((edge) => edge.to === card.id).map((edge) => edge.from);
  const children = model.edges.filter((edge) => edge.from === card.id).map((edge) => edge.to);
  const codeOf = (id) => model.cards.find((item) => item.id === id);
  const pick = (id) => select({ kind: "card", id });
  const toItems = (ids) => ids.map((id) => ({ text: `${codeOf(id)?.code} ${codeOf(id)?.label}`, value: id }));
  const excerpt = evidenceExcerpt(state, card.evidenceId);
  return [
    row("Status", statusLine(card, model.chain)),
    ...(card.description ? [row("What it is", card.description)] : []),
    ...(card.title ? [row("Agent reported", card.title)] : []),
    row("First found by", card.agent ? card.agent.code : "Not attributed in this run"),
    ...(card.reproducedBy.length ? [row("Also reproduced by", card.reproducedBy.map((agent) => agent.code).join(", "))] : []),
    ...(needs.length ? [row("Needed", needs.map(capabilityLabel).join(", "))] : []),
    ...(earns.length ? [row("Earned", earns.map(capabilityLabel).join(", "))] : []),
    ...(parents.length ? [rowNode("Depends on", chips(toItems(parents), pick))] : []),
    ...(children.length ? [rowNode("Enables", chips(toItems(children), pick))] : []),
    ...(excerpt ? [el("details", { class: "output" }, [el("summary", { text: "Show tool output" }), el("pre", { class: "excerpt", text: excerpt })])] : []),
  ];
}

export function renderCardInspector(root, card, ctx) {
  const { model, state, map, select } = ctx;
  root.replaceChildren(...shell(() => select(null), `${card.code} ${card.label}`, hostName(map, card.host), findingBody(card, model, state, map, select)));
}

function discoveryLine(host, map) {
  const source = host.firstSeen.source;
  const by = host.discoveredBy ? `${host.discoveredBy.code}: ` : "";
  if (source.kind === "finding") return `${by}${source.label}`;
  if (source.kind === "tool") return `${by}${source.label}`;
  if (source.kind === "reference") return `${by}named in tool output: "${source.label}"`;
  return `Recorded in the run's graph as ${hostName(map, source.label)}`;
}

export function renderHostInspector(root, host, ctx) {
  const { model, map, select } = ctx;
  const planned = map?.hosts.find((item) => item.id === host.id);
  const cards = model.cards.filter((card) => card.host === host.id);
  const links = model.hostLinks.filter((link) => link.from === host.id || link.to === host.id);
  const blocks = model.blocks.filter((block) => block.host === host.id);
  const body = [
    row("Zone", zoneName(map, planned?.zone)),
    row("Discovered", discoveryLine(host, map)),
    row("Investigated by", host.investigators.length ? host.investigators.map((agent) => agent.code).join(", ") : "No agent yet"),
    ...(cards.length ? [rowNode("Findings", chips(cards.map((card) => ({ text: `${card.code} ${card.label}`, value: card.id })), (id) => select({ kind: "card", id })))] : []),
    ...(links.length ? [row("Connections", links.map((link) => {
      const other = link.from === host.id ? `to ${hostName(map, link.to)}` : `from ${hostName(map, link.from)}`;
      return `${other} (${link.state})`;
    }).join("; "))] : []),
    ...(blocks.length ? [row("Blocked", blocks[0].reason)] : []),
  ];
  root.replaceChildren(...shell(() => select(null), hostName(map, host.id), planned?.hostname ?? null, body));
}

export function renderAgentInspector(root, agent, ctx) {
  const { model, map, select } = ctx;
  const cards = model.cards.filter((card) => card.agent?.taskId === agent.id);
  const where = agent.location.kind === "host" ? hostName(map, agent.location.id)
    : agent.location.kind === "zone" ? `Scanning the whole ${zoneName(map, agent.location.id)} zone` : "Waiting at the controller";
  const body = [
    row("Role", ROLE_NAMES[agent.role] ?? agent.role),
    row("Working on", where),
    ...(agent.lastAction ? [row("Last action", redactEvidence(agent.lastAction).slice(0, 180))] : []),
    ...(cards.length ? [rowNode("First to find", chips(cards.map((card) => ({ text: `${card.code} ${card.label}`, value: card.id })), (id) => select({ kind: "card", id })))] : []),
  ];
  root.replaceChildren(...shell(() => select(null), `Agent ${agent.code}`, null, body));
}
