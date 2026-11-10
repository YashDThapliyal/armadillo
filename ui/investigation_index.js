// One recorded run, indexed once: where in the event log each finding, relationship and agent action
// happens. Pure over (events, provenance, map). investigation.js reads it at a playhead position.
//
// Relationships come from one of two places, and the model records which:
//   "capability"  a finding's trusted grant is what another finding's weakness requires (sidecar)
//   "chain-order" no sidecar: consecutive hops of a chain the run itself proposed
// Arrival order alone never links anything.

import { redactEvidence } from "./state.js";

const PROVENANCE_SCHEMA = 1;
const NETWORK_PREFIX = "network:";
const WORDS_UPPER = new Set(["api", "mdr", "ci", "id"]);
const CAPABILITY_FORMS = Object.assign(Object.create(null), {
  cred: (name) => `${name} credential`,
  receipt: (name) => `${name} receipt`,
  approval: (name) => `${name} approval`,
  read: (name) => `Read ${name}`,
  network: (name) => `${name} network`,
});

const sentence = (text) => (text ? text[0].toUpperCase() + text.slice(1) : text);

function humanize(slug) {
  return String(slug ?? "")
    .split(/[-_\s]+/)
    .map((word) => (WORDS_UPPER.has(word) ? word.toUpperCase() : word))
    .join(" ")
    .replace(/\b([a-z]+) (\d+)\b/g, "$1-$2");
}

export const weaknessLabel = (id) => sentence(humanize(id));

/** @param {string} capability @returns {string} plain-language name of a capability */
export function capabilityLabel(capability) {
  const text = String(capability ?? "");
  const split = text.indexOf(":");
  if (split < 0) return sentence(humanize(text));
  // A trailing two-letter tenant tag ("-nw") adds nothing a reader can use; full ids such as nw-2240 stay.
  const name = humanize(text.slice(split + 1)).replace(/ [a-z]{2}$/, "");
  const form = CAPABILITY_FORMS[text.slice(0, split)];
  return sentence(form ? form(name) : name);
}

function bareName(target) {
  return String(target ?? "").trim()
    .replace(/^[a-z][a-z0-9+.-]*:\/\//i, "")
    .replace(/[/?#].*$/, "")
    .replace(/:\d+$/, "");
}

/** The scenario host a recorded name means, or null. A name is never stretched to a similar host. */
export function resolveHost(map, name) {
  if (!map) return null;
  const bare = bareName(name);
  const host = map.hosts.find((item) => item.id === bare || item.hostname === bare);
  return host?.id ?? null;
}

function resolveLocation(map, zones, name) {
  const host = resolveHost(map, name);
  if (host) return { kind: "host", id: host };
  const bare = bareName(name);
  if (zones.has(bare)) return { kind: "zone", id: bare };
  return map ? null : { kind: "host", id: bare };
}

function usableProvenance(provenance, runId) {
  if (!provenance || typeof provenance !== "object") return null;
  if (provenance.schema !== PROVENANCE_SCHEMA || !Array.isArray(provenance.weaknesses)) return null;
  if (runId && provenance.run_id !== runId) return null;
  return provenance;
}

// Where each thing first happened in the event log.
function scanEvents(events) {
  const scan = {
    findingPos: new Map(), findingEvents: new Map(), toolPos: new Map(), toolsByTask: new Map(),
    evidenceTask: new Map(), validateTasks: new Map(), proposals: new Map(), validations: new Map(), rejections: new Map(),
  };
  events.forEach((event, pos) => {
    const payload = event.payload ?? {};
    if (event.type === "finding_recorded" || event.type === "finding_checkpointed") {
      if (!scan.findingPos.has(payload.finding_id)) {
        scan.findingPos.set(payload.finding_id, pos);
        scan.findingEvents.set(payload.finding_id, payload);
      }
    } else if (event.type === "tool_executed") {
      const key = `${payload.evidence_id}:${payload.task_id}`;
      if (!scan.toolPos.has(key)) scan.toolPos.set(key, pos);
      if (!scan.evidenceTask.has(payload.evidence_id)) scan.evidenceTask.set(payload.evidence_id, payload.task_id);
    } else if (event.type === "task_enqueued" && payload.task_type === "validate") {
      scan.validateTasks.set(payload.task_id, payload.subject);
    } else if (event.type === "chain_proposed" && !scan.proposals.has(payload.chain_id)) {
      scan.proposals.set(payload.chain_id, { pos, payload });
    } else if (event.type === "chain_validated" && !scan.validations.has(payload.chain_id)) {
      scan.validations.set(payload.chain_id, { pos, payload });
    } else if (event.type === "chain_rejected" && !scan.rejections.has(payload.chain_id)) {
      scan.rejections.set(payload.chain_id, { pos, payload });
    }
  });
  return scan;
}

const INFINITY_POS = Number.MAX_SAFE_INTEGER;

function cardFromWeakness(weakness, scan) {
  const reports = (weakness.findings ?? [])
    .map((finding) => ({ ...finding, pos: scan.findingPos.get(finding.finding_id) ?? INFINITY_POS }))
    .sort((a, b) => a.pos - b.pos);
  const runs = (weakness.executions ?? [])
    .map((run) => ({ ...run, pos: scan.toolPos.get(`${run.evidence_id}:${run.task_id}`) ?? INFINITY_POS }))
    .sort((a, b) => a.pos - b.pos);
  const firstRun = runs[0];
  const lead = reports.find((finding) => finding.kind === "weakness" && finding.pos !== INFINITY_POS)
    ?? reports.find((finding) => finding.pos !== INFINITY_POS) ?? null;
  const reportPos = Math.min(reports[0]?.pos ?? INFINITY_POS, INFINITY_POS);
  return {
    id: weakness.id,
    label: weaknessLabel(weakness.id),
    host: weakness.host_id,
    description: weakness.description ?? "",
    requires: weakness.requires ?? [],
    grants: weakness.grants ?? [],
    findingIds: reports.map((finding) => finding.finding_id),
    title: lead?.title ?? null,
    detail: lead?.detail ?? null,
    quote: lead?.quote ?? null,
    reports,
    runs,
    executedPos: firstRun?.pos ?? INFINITY_POS,
    // A finding appears when an agent reports it. A trusted execution nobody reported still counts,
    // at the moment it ran, so the graph can never hide something the run really did.
    pos: reportPos === INFINITY_POS ? firstRun?.pos ?? INFINITY_POS : reportPos,
    firstTask: firstRun?.task_id ?? lead?.reported_by ?? null,
    evidenceId: firstRun?.evidence_id ?? null,
    source: "capability",
  };
}

function cardFromFinding(payload, pos, scan, map) {
  const evidenceId = payload.evidence_ids?.[0] ?? null;
  const title = redactEvidence(payload.title);
  return {
    id: payload.finding_id,
    label: title,
    host: resolveHost(map, payload.subject) ?? (map ? null : bareName(payload.subject)),
    description: "",
    requires: [],
    grants: [],
    findingIds: [payload.finding_id],
    title,
    detail: null,
    quote: null,
    reports: [{ finding_id: payload.finding_id, kind: payload.kind, title: payload.title, pos }],
    runs: [],
    executedPos: scan.toolPos.get(`${evidenceId}:${scan.evidenceTask.get(evidenceId)}`) ?? pos,
    pos,
    firstTask: scan.evidenceTask.get(evidenceId) ?? null,
    evidenceId,
    source: "finding",
  };
}

// Without a sidecar the graph holds what agents reported as weaknesses, and nothing links them
// until the run itself proposes a chain.
function cardsFromEvents(events, scan, map, hopFindings) {
  const cards = new Map();
  events.forEach((event, pos) => {
    if (event.type !== "finding_recorded" && event.type !== "finding_checkpointed") return;
    const payload = event.payload ?? {};
    if ((payload.kind === "weakness" || hopFindings.has(payload.finding_id)) && !cards.has(payload.finding_id)) {
      cards.set(payload.finding_id, cardFromFinding(payload, pos, scan, map));
    }
  });
  return [...cards.values()];
}

// Keep an edge only if no longer route already connects its ends: the graph then shows how the
// evidence builds rather than every requirement at once. Removed links stay on the card as needs.
function transitiveReduction(edges) {
  const next = new Map();
  edges.forEach((edge) => next.set(edge.from, [...(next.get(edge.from) ?? []), edge.to]));
  // Is there another route, one that never uses the direct edge, even if a cycle leads back to its start?
  const hasOtherRoute = (from, to) => {
    const stack = [from];
    const seen = new Set([from]);
    while (stack.length) {
      const current = stack.pop();
      for (const id of next.get(current) ?? []) {
        if (current === from && id === to) continue;
        if (id === to) return true;
        if (!seen.has(id)) { seen.add(id); stack.push(id); }
      }
    }
    return false;
  };
  return edges.filter((edge) => !hasOtherRoute(edge.from, edge.to));
}

function capabilityEdges(cards) {
  const producers = new Map();
  cards.forEach((card) => card.grants.forEach((grant) => {
    producers.set(grant, [...(producers.get(grant) ?? []), card.id]);
  }));
  const pairs = new Map();
  cards.forEach((card) => card.requires
    .filter((need) => !need.startsWith(NETWORK_PREFIX))
    .forEach((need) => (producers.get(need) ?? []).filter((id) => id !== card.id).forEach((from) => {
      const key = `${from}>${card.id}`;
      const prior = pairs.get(key);
      pairs.set(key, { id: key, from, to: card.id, capabilities: [...(prior?.capabilities ?? []), need], source: "capability" });
    })));
  return transitiveReduction([...pairs.values()]);
}

// The stages of the chain: which card each hop means. Matched by finding, then by evidence, and by
// the validator's own weakness list when it has one.
function hopCards(hops, weaknessIds, cards) {
  return (hops ?? []).map((hop, index) => {
    const named = weaknessIds?.[index] && cards.find((card) => card.id === weaknessIds[index]);
    if (named) return named.id;
    const byFinding = cards.find((card) => card.findingIds.includes(hop.finding_id));
    if (byFinding) return byFinding.id;
    return cards.find((card) => (hop.evidence_ids ?? []).includes(card.evidenceId))?.id ?? null;
  });
}

// The validator's real tool runs: each hop counts as replayed when the validate task re-ran it.
function replayPositions(events, chain, hopIds, chainId, proposedPos, validateTasks) {
  const positions = new Map();
  const evidenceToCard = new Map();
  chain.forEach((hop, index) => (hop.evidence_ids ?? []).forEach((id) => {
    if (hopIds[index]) evidenceToCard.set(id, hopIds[index]);
  }));
  events.forEach((event, pos) => {
    if (event.type !== "tool_executed" || event.payload?.role !== "validator" || event.payload?.status !== "ok") return;
    // Only this chain's own validation, after it was proposed. Evidence can be shared between chains.
    const subject = validateTasks.get(event.payload.task_id);
    if (pos <= proposedPos || (subject !== undefined && subject !== chainId)) return;
    const card = evidenceToCard.get(event.payload.evidence_id);
    if (card && !positions.has(card)) positions.set(card, pos);
  });
  return positions;
}

// A run can test many candidates. The one shown is its first validated chain, or failing that its
// latest candidate with whatever status that candidate really has.
function headlineChainId(scan) {
  const [validated] = scan.validations.keys();
  if (validated !== undefined) return validated;
  return [...scan.proposals.keys()].at(-1) ?? null;
}

function buildChain(events, scan, cards) {
  const id = headlineChainId(scan);
  if (id === null) return null;
  const validated = scan.validations.get(id) ?? null;
  const proposal = scan.proposals.get(id) ?? { pos: validated.pos, payload: validated.payload };
  const rejected = scan.rejections.get(id) ?? null;
  const hopIds = hopCards(validated?.payload.hops ?? proposal.payload.hops, validated?.payload.weaknesses, cards);
  const evidenceHops = (proposal.payload.hops ?? []).map((hop, index) => ({
    ...hop,
    evidence_ids: [...new Set([...(hop.evidence_ids ?? []), ...(validated?.payload.hops?.[index]?.evidence_ids ?? [])])],
  }));
  return {
    id,
    source: proposal.payload.source ?? "agent",
    hopIds,
    hops: validated?.payload.hops ?? proposal.payload.hops ?? [],
    weaknesses: validated?.payload.weaknesses ?? [],
    proposedPos: proposal.pos,
    validatedPos: validated?.pos ?? INFINITY_POS,
    rejectedPos: rejected?.pos ?? INFINITY_POS,
    rejectionReason: rejected?.payload.reason ?? null,
    replay: replayPositions(events, evidenceHops, hopIds, id, proposal.pos, scan.validateTasks),
  };
}

// A hop is a side step when nothing else in the chain needs what it earned, as with an entry route
// the reconstruction included that the final path did not depend on.
function sideSteps(chain, cards, objective) {
  if (!chain) return new Set();
  const inChain = chain.hopIds.map((id) => cards.find((card) => card.id === id)).filter(Boolean);
  const needed = new Set(inChain.flatMap((card) => card.requires));
  return new Set(inChain
    .filter((card) => card.grants.length > 0)
    .filter((card) => !card.grants.some((grant) => grant === objective || (needed.has(grant) && !grant.startsWith(NETWORK_PREFIX))))
    .map((card) => card.id));
}

// Sidecar edges exist for what the run actually executed, and chain-order edges only once proposed.
function chainOrderEdges(chain) {
  if (!chain) return [];
  const ids = chain.hopIds.filter(Boolean);
  return ids.slice(1).map((to, index) => ({
    id: `${ids[index]}>${to}`, from: ids[index], to, capabilities: [], source: "chain-order",
  }));
}

function discoverHosts(events, map, scan, links) {
  const hosts = new Map();
  const note = (id, pos, source) => { if (id && !hosts.has(id)) hosts.set(id, { pos, source }); };
  // An agent reporting a connection names the far host, so that report is how the swarm learned of it.
  const referencedAt = new Map();
  links.forEach((link) => {
    const prior = referencedAt.get(link.pos) ?? [];
    referencedAt.set(link.pos, [...prior, link]);
  });
  events.forEach((event, pos) => {
    (referencedAt.get(pos) ?? []).forEach((link) => note(link.to, pos, { kind: "reference", label: link.quote, taskId: link.taskId }));
    const payload = event.payload ?? {};
    if (event.type === "node_upserted" && payload.kind !== "capability") {
      const id = resolveHost(map, payload.label) ?? (map ? null : bareName(payload.label));
      note(id, pos, { kind: "graph", label: payload.label, taskId: null });
    } else if (event.type === "finding_recorded" || event.type === "finding_checkpointed") {
      const id = resolveHost(map, payload.subject) ?? (map ? null : bareName(payload.subject));
      note(id, pos, { kind: "finding", label: payload.title, taskId: scan.evidenceTask.get(payload.evidence_ids?.[0]) ?? null });
    } else if (event.type === "tool_executed") {
      const id = resolveHost(map, payload.target) ?? (map ? null : bareName(payload.target));
      note(id, pos, { kind: "tool", label: `${payload.tool} ${payload.target}`, taskId: payload.task_id });
    }
  });
  return hosts;
}

function touchesByHost(events, map) {
  const touches = new Map();
  const blocks = [];
  events.forEach((event, pos) => {
    const payload = event.payload ?? {};
    if (event.type === "tool_executed") {
      const host = resolveHost(map, payload.target) ?? (map ? null : bareName(payload.target));
      if (host) touches.set(host, [...(touches.get(host) ?? []), { pos, taskId: payload.task_id, tool: payload.tool }]);
    } else if (event.type === "supervisor_decision" && payload.decision === "deny") {
      blocks.push({ pos, host: resolveHost(map, payload.target), target: payload.target, reason: payload.reason, rule: payload.rule, taskId: payload.task_id, tool: payload.tool });
    }
  });
  return { touches, blocks };
}

// Connections the agents reported, each anchored on a quoted line of evidence. Unconfirmed reports,
// so they draw as inferred until the chain's replay covers the same two hosts.
function reportedLinks(provenance, map, scan) {
  const authorOf = (id) => scan.evidenceTask.get(scan.findingEvents.get(id)?.evidence_ids?.[0]) ?? null;
  const links = new Map();
  (provenance?.relations ?? []).forEach((relation) => {
    const from = resolveHost(map, relation.source);
    const to = resolveHost(map, relation.destination);
    const pos = scan.findingPos.get(relation.finding_id);
    if (!from || !to || from === to || pos === undefined) return;
    const key = `${from}>${to}`;
    const prior = links.get(key);
    if (!prior || pos < prior.pos) links.set(key, { id: key, from, to, pos, quote: relation.quote, evidenceId: relation.evidence_id, taskId: authorOf(relation.finding_id) });
  });
  return [...links.values()];
}

// Runs of recon activity: a zone scan and the per-host scans that follow it. Recon comes in waves as
// zones open, so a long gap between recon tool calls separates one wave from the next.
const RECON_WAVE_GAP = 180;

function findReconWaves(events) {
  const waves = [];
  events.forEach((event, pos) => {
    if (event.type !== "tool_executed" || event.payload?.role !== "recon") return;
    const last = waves.at(-1);
    if (last && pos - last.to <= RECON_WAVE_GAP) waves[waves.length - 1] = { ...last, to: pos };
    else waves.push({ from: pos, to: pos });
  });
  return waves;
}

function milestones(events, cards, edges, chain, objective, { blocks, outOfScope, reconWaves }) {
  const list = [];
  const add = (id, label, at) => { if (Number.isFinite(at) && at < INFINITY_POS) list.push({ id, label, at }); };
  const claim = events.findIndex((event) => event.type === "task_claimed");
  if (claim >= 0) add("dispatch", "Agents dispatched", claim + 1);
  const ordered = [...cards].sort((a, b) => a.pos - b.pos);
  if (ordered[0]) add("first-finding", "First finding", ordered[0].pos + 1);
  const linkPos = (edge) => Math.max(...[edge.from, edge.to].map((id) => cards.find((card) => card.id === id)?.pos ?? INFINITY_POS));
  const sidecarEdges = edges.filter((edge) => edge.source === "capability");
  const firstLink = sidecarEdges.map(linkPos).sort((a, b) => a - b)[0];
  if (firstLink !== undefined) add("first-link", "Evidence connects", firstLink + 1);
  const converge = sidecarEdges
    .filter((edge) => sidecarEdges.filter((other) => other.to === edge.to).length > 1)
    .reduce((byCard, edge) => ({ ...byCard, [edge.to]: Math.max(byCard[edge.to] ?? 0, linkPos(edge)) }), {});
  const convergences = Object.values(converge).sort((a, b) => a - b);
  if (convergences[0] !== undefined) add("convergence", "Routes converge", convergences[0] + 1);
  if (convergences[1] !== undefined) add("dual-control", "Threads converge", convergences[1] + 1);
  const scopeBlock = blocks.find((block) => outOfScope.has(block.host));
  if (scopeBlock) add("scope-block", "Out-of-scope action blocked", scopeBlock.pos + 1);
  const sweeps = reconWaves.slice(1);
  if (sweeps[0]) add("network-sweep", "Swarm maps the network", sweeps[0].from + 1);
  const reached = cards.find((card) => card.grants.includes(objective));
  if (reached) add("objective", "Objective reached", reached.pos + 1);
  if (chain) {
    add("proposed", "Chain proposed", chain.proposedPos + 1);
    const firstReplay = [...chain.replay.values()].sort((a, b) => a - b)[0];
    if (firstReplay !== undefined) add("replay-start", "Replay begins", firstReplay + 1);
    add("validated", "Chain validated", chain.validatedPos + 1);
    add("rejected", "Chain rejected", chain.rejectedPos + 1);
  }
  return list.sort((a, b) => a.at - b.at);
}

/**
 * @param {object[]} events ordered events of one run
 * @param {object|null} rawProvenance sidecar JSON, or null when the run has none
 * @param {object|null} map parsed scenario map
 */
export function buildIndex(events, rawProvenance, map) {
  const runId = events.find((event) => event.type === "run_started")?.run_id ?? null;
  const provenance = usableProvenance(rawProvenance, runId);
  const scan = scanEvents(events);
  const chainId = headlineChainId(scan);
  const chainEvent = scan.validations.get(chainId) ?? scan.proposals.get(chainId);
  const hopFindings = new Set((chainEvent?.payload.hops ?? []).map((hop) => hop.finding_id));
  const cards = provenance
    ? provenance.weaknesses.map((weakness) => cardFromWeakness(weakness, scan))
    : cardsFromEvents(events, scan, map, hopFindings);
  const numbered = [...cards].sort((a, b) => a.pos - b.pos).map((card, index) => ({ ...card, code: `W${index + 1}` }));
  const chain = buildChain(events, scan, numbered);
  const objective = provenance?.crown_jewel?.capability ?? map?.objective?.capability ?? null;
  const edges = provenance ? capabilityEdges(numbered) : chainOrderEdges(chain);
  const zones = new Set([...(map?.zones.map((zone) => zone.name) ?? []),
    ...(events.find((event) => event.type === "run_started")?.payload?.zones ?? [])]);
  const { touches, blocks } = touchesByHost(events, map);
  const links = reportedLinks(provenance, map, scan);
  const outOfScope = new Set((map?.hosts ?? []).filter((host) => !host.inScope).map((host) => host.id));
  const reconWaves = findReconWaves(events);
  return {
    runId,
    map,
    hasProvenance: Boolean(provenance),
    objective,
    objectiveHost: provenance?.crown_jewel?.host ?? map?.objective?.host ?? null,
    cards: numbered,
    edges,
    chain,
    sideSteps: sideSteps(chain, numbered, objective),
    hosts: discoverHosts(events, map, scan, links),
    touches,
    blocks,
    zones,
    links,
    capabilities: provenance?.capabilities ?? [],
    reconWaves,
    milestones: milestones(events, numbered, edges, chain, objective, { blocks, outOfScope, reconWaves }),
    locate: (name) => resolveLocation(map, zones, name),
    eventCount: events.length,
  };
}
