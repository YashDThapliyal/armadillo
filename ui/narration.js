// The final briefing's content. The model's text is only an explanation layer: it is shown only when
// its stored revision matches this chain's evidence, it never changes any verified state, and the
// evidence-based summary here stands in whenever it is missing or does not match. Pure.
import { capabilityLabel } from "./investigation_index.js";

const NETWORK_PREFIX = "network:";
const FNV_OFFSET = 0x811c9dc5;
const FNV_PRIME = 0x01000193;

function fnv1a(text) {
  let hash = FNV_OFFSET;
  for (const char of text) {
    hash ^= char.codePointAt(0);
    hash = Math.imul(hash, FNV_PRIME) >>> 0;
  }
  return hash.toString(16).padStart(8, "0");
}

/** Identifies the evidence a briefing was written from. scripts/generate_briefing.py computes the same. */
export function evidenceRevision(chain) {
  const lines = [chain.id, ...chain.hops.map((hop) => `${hop.finding_id}:${[...(hop.evidence_ids ?? [])].sort().join(",")}`)];
  return fnv1a(lines.join("\n"));
}

const isShape = (cached) => cached && typeof cached === "object" && typeof cached.executive === "string"
  && typeof cached.impact === "string" && Array.isArray(cached.steps) && cached.steps.length > 0
  && cached.steps.every((step) => step && typeof step.text === "string" && Array.isArray(step.hops));

/** The stored model briefing if it was written from exactly this chain's evidence, otherwise null. */
export function acceptedBriefing(cached, chain) {
  if (!isShape(cached) || !chain?.id) return null;
  if (cached.chain_id !== chain.id || cached.evidence_revision !== evidenceRevision(chain)) return null;
  const known = new Set(chain.hopIds);
  const steps = cached.steps.filter((step) => step.hops.every((id) => known.has(id)));
  if (steps.length !== cached.steps.length) return null;
  return { source: "model", model: String(cached.model ?? ""), executive: cached.executive, steps, impact: cached.impact, assurance: typeof cached.assurance === "string" ? cached.assurance : "", limitations: Array.isArray(cached.limitations) ? cached.limitations.map(String) : [] };
}

function orderedChainCards(model) {
  const inChain = model.chain.hopIds.map((id) => model.cards.find((card) => card.id === id)).filter(Boolean);
  const depth = new Map(inChain.map((card) => [card.id, 0]));
  inChain.forEach(() => model.edges.forEach((edge) => {
    if (depth.has(edge.from) && depth.has(edge.to)) depth.set(edge.to, Math.max(depth.get(edge.to), depth.get(edge.from) + 1));
  }));
  return [...inChain].sort((a, b) => depth.get(a.id) - depth.get(b.id));
}

const earned = (card) => card.grants.filter((grant) => !grant.startsWith(NETWORK_PREFIX)).map(capabilityLabel);

/** The briefing built from verified records alone, with no model involved. It claims only what they hold. */
export function evidenceBriefing(model, hostName) {
  const ordered = orderedChainCards(model);
  const objective = ordered.find((card) => card.isObjective) ?? ordered.at(-1);
  const hasCapabilities = ordered.some((card) => card.source === "capability");
  const agentCodes = new Set(ordered.map((card) => card.agent?.code).filter(Boolean));
  const steps = ordered.filter((card) => !card.sideStep).map((card) => {
    const gain = earned(card);
    const what = hasCapabilities ? card.label.toLowerCase() : card.label;
    return { hops: [card.id], text: `${card.code} at ${hostName(card.host)}: ${what}${gain.length ? `, earning ${gain.join(", ")}` : ""}.` };
  });
  const side = ordered.filter((card) => card.sideStep);
  const reached = objective ? earned(objective) : [];
  const uncounted = model.cards.filter((card) => !card.inChain);
  const refused = model.blocks.length;
  return {
    source: "evidence",
    model: "",
    executive: `The swarm reached ${hostName(objective?.host)}. An independent validator then replayed all ${model.chain.hops.length} recorded steps and confirmed the chain.`,
    steps,
    impact: hasCapabilities
      ? `Each step only worked because of what an earlier step earned. Together they let an outside attacker read ${reached.join(", ") || "the objective"}.`
      : `The validator confirmed that these ${model.chain.hops.length} steps, replayed in order, reach ${hostName(objective?.host)}.`,
    assurance: [
      "This chain counted only after an independent validator replayed it.",
      ...(uncounted.length ? [`${uncounted.length === 1 ? "A further finding was" : `${uncounted.length} further findings were`} observed but not counted, because ${uncounted.length === 1 ? "it was" : "they were"} not independently validated.`] : []),
      ...(refused ? [`The supervisor refused ${refused} attempted ${refused === 1 ? "action" : "actions"} during the run.`] : []),
    ].join(" "),
    limitations: [
      ...(side.length ? [`${side.map((card) => card.code).join(", ")} was replayed as part of the chain, but nothing later in it needed what it earned.`] : []),
      ...(agentCodes.size ? [`${agentCodes.size === 1 ? "One agent" : `${agentCodes.size} agents`} first ran the validated steps.`] : []),
      ...(hasCapabilities ? [] : ["This run has no capability record, so the links show chain order, not what each step earned."]),
    ],
  };
}

const CITED_CODES = /\b(?:W|[RSCV])\d{1,3}\b/g;

// A narration may only cite findings and agents this run has. The revision covers the chain, not
// these numbers, so this is what catches a cache written against different numbering.
function citesOnlyKnown(briefing, model) {
  const known = new Set(model.cards.flatMap((card) => [card.code, card.agent?.code, ...card.reproducedBy.map((agent) => agent.code)]));
  const text = [briefing.executive, briefing.impact, briefing.assurance, ...briefing.limitations, ...briefing.steps.map((step) => step.text)].join(" ");
  return (text.match(CITED_CODES) ?? []).every((code) => known.has(code));
}

/** Everything the briefing panel shows, or null before an authoritative validation. */
export function briefingFor(model, cached, hostName) {
  if (model.chain.status !== "validated") return null;
  const fromModel = acceptedBriefing(cached, model.chain);
  return fromModel && citesOnlyKnown(fromModel, model) ? fromModel : evidenceBriefing(model, hostName);
}
