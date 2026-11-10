// The briefing panel. Text from a model or a tool goes in through textContent and nowhere else.
import { el } from "./dom.js";
import { capabilityLabel } from "./investigation_index.js";
import { evidenceExcerpt, hostName } from "./inspectors.js";
import { redactEvidence } from "./state.js";

const NETWORK_PREFIX = "network:";
const STATUS_TEXT = Object.freeze({ validated: "Validated", replayed: "Replayed", observed: "Observed" });

function hopDetail(card, ctx) {
  const earns = card.grants.filter((grant) => !grant.startsWith(NETWORK_PREFIX)).map(capabilityLabel);
  const excerpt = evidenceExcerpt(ctx.state, card.evidenceId);
  return el("div", { class: "hop" }, [
    el("p", { class: "hop-title" }, [
      el("span", { class: "card-code", text: card.code }),
      el("span", { text: ` ${card.label}` }),
      el("span", { class: `hop-status ${card.status}`, text: STATUS_TEXT[card.status] ?? "" }),
    ]),
    el("p", { class: "hop-meta", text: [hostName(ctx.map, card.host), card.agent ? `first found by ${card.agent.code}` : null, earns.length ? `earned ${earns.join(", ")}` : null].filter(Boolean).join(". ") }),
    ...(card.title ? [el("p", { class: "hop-claim", text: `Agent reported: ${redactEvidence(card.title)}` })] : []),
    ...(excerpt ? [el("pre", { class: "excerpt", text: excerpt })] : []),
  ]);
}

function stepItem(step, index, ctx) {
  const cards = step.hops.map((id) => ctx.model.cards.find((card) => card.id === id)).filter(Boolean);
  const open = ctx.expanded.has(index);
  const toggle = el("button", {
    class: "step-toggle",
    attrs: { type: "button", "aria-expanded": String(open) },
    onclick: () => ctx.onToggle(index),
  }, [
    el("span", { class: "step-text", text: redactEvidence(step.text) }),
    el("span", { class: "step-more", text: open ? "Hide evidence" : "Show evidence" }),
  ]);
  return el("li", { class: `step${open ? " open" : ""}` }, [
    toggle,
    ...(open ? [el("div", { class: "step-evidence" }, cards.map((card) => hopDetail(card, ctx)))] : []),
  ]);
}

/**
 * @param {HTMLElement} root
 * @param {object} briefing from briefingFor
 * @param {{model:object,state:object,map:object,expanded:Set<number>,onToggle:(i:number)=>void}} ctx
 */
export function renderBriefing(root, briefing, ctx) {
  const footnote = briefing.source === "model"
    ? `Authorized assessment of a fictional, simulated network. Narration drafted with ${briefing.model} and checked against the verified record; it cannot change the chain's status.`
    : "Authorized assessment of a fictional, simulated network. Built directly from the verified record.";
  root.replaceChildren(
    el("p", { class: "briefing-lede", text: redactEvidence(briefing.executive) }),
    el("ol", { class: "steps" }, briefing.steps.map((step, index) => stepItem(step, index, ctx))),
    el("div", { class: "briefing-block" }, [
      el("h3", { text: "Why it matters" }),
      el("p", { class: "briefing-impact", text: redactEvidence(briefing.impact) }),
    ]),
    ...(briefing.assurance ? [el("div", { class: "briefing-block assurance" }, [
      el("h3", { text: "Why you can trust it" }),
      el("p", { class: "briefing-impact", text: redactEvidence(briefing.assurance) }),
    ])] : []),
    el("p", { class: "briefing-note", text: footnote }),
  );
}
