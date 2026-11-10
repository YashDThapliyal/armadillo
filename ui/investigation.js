// The investigation at one playhead position. Pure over (index, reducer state, position): seeking
// just asks again, so a scrubbed view can never disagree with a played one.
import { agents as inflightAgents } from "./state.js";

const OBSERVED = "observed";
const REPLAYED = "replayed";
const VALIDATED = "validated";
const INFERRED = "inferred";
const PROOF_RANK = Object.freeze({ [INFERRED]: 0, [REPLAYED]: 1, [VALIDATED]: 2 });

const agentRef = (state, taskId) => {
  const task = taskId ? state.tasks[taskId] : null;
  return task?.agentCode ? { taskId, code: task.agentCode, role: task.role ?? null } : null;
};

function chainAt(index, pos) {
  const chain = index.chain;
  if (!chain || pos <= chain.proposedPos) return { status: "none", replayed: [], hops: [], id: null };
  const replayed = chain.hopIds.filter((id) => id && (chain.replay.get(id) ?? Number.MAX_SAFE_INTEGER) < pos);
  const inOrder = [...replayed].sort((a, b) => chain.replay.get(a) - chain.replay.get(b));
  const base = {
    id: chain.id, source: chain.source, hops: chain.hops, hopIds: chain.hopIds, replayed, weaknesses: chain.weaknesses,
    currentId: inOrder.at(-1) ?? null, currentStep: inOrder.length,
  };
  if (pos > chain.validatedPos) return { ...base, status: "validated" };
  if (pos > chain.rejectedPos) return { ...base, status: "rejected", reason: chain.rejectionReason };
  return { ...base, status: replayed.length ? "replaying" : "proposed" };
}

function cardStatus(card, chain) {
  const inChain = chain.hopIds?.includes(card.id);
  if (!inChain) return OBSERVED;
  if (chain.status === "validated") return VALIDATED;
  if (chain.status === "rejected") return OBSERVED;
  return chain.replayed.includes(card.id) ? REPLAYED : OBSERVED;
}

function cardsAt(index, state, pos, chain) {
  return index.cards.filter((card) => card.pos < pos).map((card) => {
    const agent = agentRef(state, card.firstTask);
    const reproducedBy = [...new Set(card.runs.filter((run) => run.pos < pos && run.task_id !== card.firstTask).map((run) => run.task_id))]
      .map((taskId) => agentRef(state, taskId)).filter(Boolean);
    return {
      ...card,
      agent,
      reproducedBy,
      status: cardStatus(card, chain),
      inChain: Boolean(index.chain?.hopIds.includes(card.id)) && chain.status !== "none",
      sideStep: index.sideSteps.has(card.id) && chain.status !== "none",
      replayingNow: chain.status === "replaying" && chain.currentId === card.id,
      isObjective: Boolean(index.objective && card.grants.includes(index.objective)),
    };
  });
}

function edgeState(edge, chain) {
  const replayed = chain.replayed ?? [];
  const inChain = chain.hopIds?.includes(edge.from) && chain.hopIds?.includes(edge.to);
  if (!inChain || chain.status === "rejected") return INFERRED;
  if (chain.status === "validated") return VALIDATED;
  return replayed.includes(edge.from) && replayed.includes(edge.to) ? REPLAYED : INFERRED;
}

function edgesAt(index, cards, chain, pos) {
  const visible = new Set(cards.map((card) => card.id));
  const chainOrderReady = !index.chain || pos > index.chain.proposedPos;
  return index.edges
    .filter((edge) => visible.has(edge.from) && visible.has(edge.to))
    .filter((edge) => edge.source !== "chain-order" || chainOrderReady)
    .map((edge) => ({ ...edge, state: edgeState(edge, chain) }));
}

// What the left panel shows between hosts: agent-reported connections and the capability links
// between hosts, merged per host pair so one pair is never two lines.
function hostLinksAt(index, cards, edges, pos) {
  const hostOf = new Map(cards.map((card) => [card.id, card.host]));
  const links = new Map();
  index.links.filter((link) => link.pos < pos).forEach((link) => links.set(link.id, {
    id: link.id, from: link.from, to: link.to, state: INFERRED, quote: link.quote, evidenceId: link.evidenceId, capabilities: [], cardEdges: [],
  }));
  edges.forEach((edge) => {
    const from = hostOf.get(edge.from);
    const to = hostOf.get(edge.to);
    if (!from || !to || from === to) return;
    const id = `${from}>${to}`;
    const prior = links.get(id);
    // One line stands for every relation between two hosts, so it is only as proven as the weakest.
    const weakest = prior?.cardEdges?.length && PROOF_RANK[prior.state] < PROOF_RANK[edge.state] ? prior.state : edge.state;
    links.set(id, {
      id, from, to, state: weakest, quote: prior?.quote ?? null, evidenceId: prior?.evidenceId ?? null,
      capabilities: [...(prior?.capabilities ?? []), ...edge.capabilities], cardEdges: [...(prior?.cardEdges ?? []), edge.id],
    });
  });
  return [...links.values()];
}

function hostsAt(index, state, cards, pos) {
  return [...index.hosts.entries()].filter(([, seen]) => seen.pos < pos).map(([id, seen]) => {
    const touches = (index.touches.get(id) ?? []).filter((touch) => touch.pos < pos);
    const hostCards = cards.filter((card) => card.host === id);
    return {
      id,
      firstSeen: seen,
      discoveredBy: agentRef(state, seen.source.taskId),
      investigators: [...new Set(touches.map((touch) => touch.taskId))].map((taskId) => agentRef(state, taskId)).filter(Boolean),
      cards: hostCards.map((card) => card.id),
      status: hostCards.some((card) => card.status === VALIDATED) ? VALIDATED
        : hostCards.length ? "finding" : touches.length ? "investigated" : "discovered",
    };
  });
}

function agentsAt(index, state) {
  return inflightAgents(state).map((agent) => {
    // A zone is only a place to stand once a tool call names it. An agent merely assigned to a zone
    // has no recorded target yet, so it waits at the controller. A named host is a real assignment.
    const named = agent.target ? index.locate(agent.target) : null;
    const location = named?.kind === "zone" && !agent.tool ? null : named;
    return {
      id: agent.id,
      code: agent.code,
      role: agent.role,
      taskType: agent.taskType,
      tool: agent.tool,
      target: agent.target,
      verdict: agent.verdict,
      lastSeq: agent.seq,
      lastAction: agent.lastAction,
      location: location ?? { kind: "controller", id: "controller" },
    };
  });
}

function pathAt(index, chain, cards, hostLinks) {
  if (chain.status === "none") return { hosts: new Set(), links: new Set(), validated: false, focused: false, currentHost: null };
  const hostOf = new Map(cards.map((card) => [card.id, card.host]));
  const hosts = new Set((chain.hopIds ?? []).map((id) => hostOf.get(id)).filter(Boolean));
  const links = new Set(hostLinks.filter((link) => link.cardEdges?.length && link.cardEdges.every((edgeId) => {
    const [from, to] = edgeId.split(">");
    return chain.hopIds.includes(from) && chain.hopIds.includes(to);
  })).map((link) => link.id));
  const replaying = chain.status === "replaying";
  return {
    hosts, links, validated: chain.status === "validated", focused: replaying,
    currentHost: replaying ? hostOf.get(chain.currentId) ?? null : null,
  };
}

function headline(index, cards, edges, chain) {
  const count = cards.length;
  const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;
  if (chain.status === "validated") return { tone: VALIDATED, text: `All ${chain.hops.length} steps replayed by the independent validator.` };
  if (chain.status === "rejected") return { tone: "rejected", text: `The validator rejected this chain: ${chain.reason ?? "no reason recorded"}.` };
  if (chain.status === "replaying") return { tone: REPLAYED, text: `The validator has re-run ${chain.replayed.length} of ${chain.hops.length} steps. Verdict pending.` };
  if (chain.status === "proposed") return { tone: INFERRED, text: `Candidate chain of ${chain.hops.length} steps proposed. Not yet validated.` };
  if (!count) return { tone: "idle", text: "Findings appear here as agents report them." };
  if (cards.some((card) => card.isObjective)) return { tone: INFERRED, text: `Objective reached across ${plural(edges.length, "inferred link")}. Nothing replayed yet.` };
  if (!edges.length) return { tone: "idle", text: `${plural(count, "finding")}, not connected yet.` };
  return { tone: INFERRED, text: `${plural(count, "finding")} and ${plural(edges.length, "inferred link")}. Nothing replayed yet.` };
}

/**
 * @param {object} index from buildIndex
 * @param {object} state reducer state at this position
 * @param {number} pos number of events applied
 */
export function investigationAt(index, state, pos) {
  const chain = chainAt(index, pos);
  const cards = cardsAt(index, state, pos, chain);
  const edges = edgesAt(index, cards, chain, pos);
  const hostLinks = hostLinksAt(index, cards, edges, pos);
  return {
    pos,
    chain,
    cards,
    edges,
    hostLinks,
    hosts: hostsAt(index, state, cards, pos),
    agents: agentsAt(index, state),
    blocks: index.blocks.filter((block) => block.pos < pos),
    path: pathAt(index, chain, cards, hostLinks),
    headline: headline(index, cards, edges, chain),
    finished: Boolean(state.finished),
  };
}

function relatedToCard(id, model) {
  const card = model.cards.find((item) => item.id === id);
  if (!card) return null;
  const edges = model.edges.filter((edge) => edge.from === id || edge.to === id);
  const cards = new Set([id, ...edges.flatMap((edge) => [edge.from, edge.to])]);
  const hostOf = new Map(model.cards.map((item) => [item.id, item.host]));
  const hosts = new Set([...cards].map((cardId) => hostOf.get(cardId)).filter(Boolean));
  const links = model.hostLinks.filter((link) => link.cardEdges?.some((edgeId) => edges.some((edge) => edge.id === edgeId)));
  return {
    cards, hosts,
    edges: new Set(edges.map((edge) => edge.id)),
    links: new Set(links.map((link) => link.id)),
    agents: new Set([card.agent?.taskId, ...card.reproducedBy.map((agent) => agent.taskId)].filter(Boolean)),
    primary: { host: card.host, card: id },
  };
}

function relatedToHost(id, model) {
  const host = model.hosts.find((item) => item.id === id);
  const cards = new Set(model.cards.filter((card) => card.host === id).map((card) => card.id));
  const edges = model.edges.filter((edge) => cards.has(edge.from) || cards.has(edge.to));
  const links = model.hostLinks.filter((link) => link.from === id || link.to === id);
  return {
    cards,
    hosts: new Set([id, ...links.flatMap((link) => [link.from, link.to])]),
    edges: new Set(edges.map((edge) => edge.id)),
    links: new Set(links.map((link) => link.id)),
    agents: new Set((host?.investigators ?? []).map((agent) => agent.taskId)),
    primary: { host: id, card: null },
  };
}

function relatedToAgent(id, model) {
  const cards = model.cards.filter((card) => card.agent?.taskId === id || card.reproducedBy.some((agent) => agent.taskId === id));
  const agent = model.agents.find((item) => item.id === id);
  const investigated = model.hosts.filter((host) => host.investigators.some((item) => item.taskId === id)).map((host) => host.id);
  const here = agent?.location.kind === "host" ? [agent.location.id] : [];
  return {
    cards: new Set(cards.map((card) => card.id)),
    hosts: new Set([...investigated, ...here, ...cards.map((card) => card.host)]),
    edges: new Set(),
    links: new Set(),
    agents: new Set([id]),
    primary: { host: here[0] ?? null, card: null },
  };
}

/** What a selection lights up on both panels, or null when nothing is selected. */
export function relatedTo(selection, model) {
  if (!selection) return null;
  if (selection.kind === "card") return relatedToCard(selection.id, model);
  if (selection.kind === "host") return relatedToHost(selection.id, model);
  if (selection.kind === "agent") return relatedToAgent(selection.id, model);
  return null;
}
