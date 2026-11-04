// DOM views derived from state. Every string from the event stream goes through textContent.
import { clear, el } from "./dom.js";
import { counters, evidenceForNode, reportStats, shortId, validatedChains } from "./state.js";

const FEED_STICK_PX = 40;
const byId = (id) => document.getElementById(id);

export function renderCounters(state) {
  const c = counters(state);
  const values = {
    "c-agents": String(c.activeAgents),
    "c-queued": String(c.queued),
    "c-inflight": String(c.inFlight),
    "c-chains": `${c.chainsFound} / ${c.chainsTotal}`,
    "c-blocked": String(c.blocked),
    "c-failclosed": `+${state.counts.failClosed} fail-closed`,
    "c-spend": `$${c.spentUsd.toFixed(2)}`,
    "c-budget": `of $${c.budgetUsd.toFixed(2)}${state.reservedUsd > 0 ? `, $${state.reservedUsd.toFixed(2)} held` : ""}`,
  };
  for (const [id, text] of Object.entries(values)) byId(id).textContent = text;
  renderBudgetMeter(state);
  byId("c-failclosed").classList.toggle("alert", state.counts.failClosed > 0);
  byId("c-blocked-tile").classList.toggle("alert", c.blocked > 0);
  byId("c-chains-tile").classList.toggle("alert", c.chainsFound > 0);
  byId("run-title").textContent = state.scenario ? `${state.scenario}` : "waiting for run";
  byId("run-status").textContent = state.finished ? state.finished.status : state.scenario ? "running" : "idle";
}

function renderBudgetMeter(state) {
  const share = (usd) => (state.budgetUsd > 0 ? `${Math.min(100, (usd / state.budgetUsd) * 100)}%` : "0%");
  byId("budget-spent").style.width = share(state.spentUsd);
  byId("budget-reserved").style.width = share(state.reservedUsd);
}

export function renderFeed(state, onEvidence) {
  const list = byId("feed-list");
  const pane = list.parentElement; // the pane scrolls, not the list
  const { scrollTop } = pane;
  const stick = pane.scrollHeight - scrollTop - pane.clientHeight < FEED_STICK_PX;
  clear(list);
  for (const f of state.feed) {
    const row = el("li", { class: `feed-item k-${f.kind}` }, [
      el("span", { class: "feed-at", text: f.at }),
      el("span", { class: "feed-tag", text: f.tag }),
      el("span", { class: "feed-text", text: f.text }),
    ]);
    if (f.detail) row.append(el("div", { class: "feed-detail", text: f.detail }));
    if (f.evidenceId && onEvidence) {
      row.classList.add("clickable");
      row.addEventListener("click", () => onEvidence(f.evidenceId));
    }
    list.append(row);
  }
  pane.scrollTop = stick ? pane.scrollHeight : scrollTop; // emptying the list reset it
}

function decisionLine(state, verdictId) {
  const d = state.decisions[verdictId];
  if (!d) return null;
  const verdict = d.decision === "allow" ? "ALLOWED" : "BLOCKED";
  return el("div", { class: `decision d-${d.decision}`, text: `Supervisor ${verdict}: ${d.reason} (rule: ${d.rule}, by ${d.decided_by})` });
}

export function evidenceCard(state, id) {
  const ev = state.evidence[id];
  const card = el("div", { class: "ev-card" });
  if (!ev) {
    card.append(el("div", { class: "muted", text: `Evidence ${shortId(id)} not yet in the stream` }));
    return card;
  }
  card.append(
    el("div", { class: "ev-head" }, [
      el("span", { class: "ev-tool", text: `${ev.tool} ${ev.target}` }),
      el("span", { class: `pill s-${ev.status}`, text: ev.status }),
    ]),
    el("div", { class: "ev-meta muted", text: `evidence ${shortId(id)} | role ${ev.role} | task ${shortId(ev.taskId)}` }),
  );
  const dec = decisionLine(state, ev.verdictId);
  if (dec) card.append(dec);
  card.append(el("pre", { class: "ev-out", text: ev.output }));
  return card;
}

export function renderEvidencePanel(state, selection) {
  const panel = clear(byId("evidence-body"));
  if (!selection) {
    panel.append(el("p", { class: "muted", text: "Click a node or a chain hop to see the raw tool output that proves it." }));
    return;
  }
  panel.append(el("h3", { text: selection.title }));
  if (selection.subtitle) panel.append(el("p", { class: "muted", text: selection.subtitle }));
  if (!selection.ids.length) panel.append(el("p", { class: "muted", text: "No evidence recorded for this item yet." }));
  for (const id of selection.ids) panel.append(evidenceCard(state, id));
}

export function nodeSelection(state, nodeId) {
  const node = state.nodes[nodeId];
  if (!node) return null;
  return { title: node.label, subtitle: `${node.kind} | ${node.zone ?? "no zone"} | ${node.status}`, ids: evidenceForNode(state, nodeId) };
}

export function renderChainStrip(state, onHop) {
  const strip = clear(byId("chain-strip"));
  const chains = Object.values(state.chains).filter((c) => c.status !== "rejected");
  strip.hidden = chains.length === 0;
  for (const chain of chains) {
    const ok = chain.status === "validated";
    strip.append(el("div", { class: `chain-title ${ok ? "ok" : ""}`, text: `Chain ${shortId(chain.id)} ${chain.status}` }));
    const hops = el("ol", { class: "hops" });
    chain.hops.forEach((h, i) => {
      hops.append(el("li", { class: "hop", text: `${i + 1}. ${h.title}`, attrs: { title: `${h.tool} ${h.target}` },
        onclick: () => onHop(h) }));
    });
    strip.append(hops);
  }
}

function hopBlock(state, hop, index) {
  const block = el("li", { class: "r-hop" }, [
    el("div", { class: "r-hop-head" }, [
      el("span", { class: "r-num", text: index + 1 }),
      el("span", { class: "r-title", text: hop.title }),
      el("span", { class: "r-tool muted", text: `${hop.tool} ${hop.target}` }),
    ]),
  ]);
  const dec = hop.verdict_id ? decisionLine(state, hop.verdict_id) : null;
  if (dec) block.append(dec);
  for (const id of hop.evidence_ids) {
    const d = el("details", { class: "r-evidence" }, [el("summary", { text: `Evidence ${shortId(id)}` }), evidenceCard(state, id)]);
    block.append(d);
  }
  return block;
}

const STAT_DECIMALS = { costUsd: 2, durationS: 1 };
const STAT_LABELS = [
  ["status", "Status"], ["durationS", "Duration (s)"], ["costUsd", "Cost (USD)"], ["chainsFound", "Chains found"],
  ["blocked", "Actions blocked"], ["failClosed", "Fail-closed denies"], ["toolCalls", "Tool calls"], ["tasksCompleted", "Tasks completed"],
  ["tasksReturned", "Leases recovered"], ["workersKilled", "Workers killed"], ["killsUnconfirmed", "Kills not confirmed"], ["findings", "Findings"],
  ["nodesCompromised", "Nodes compromised"], ["nodesDiscovered", "Nodes discovered"],
];

export function renderReport(state) {
  const body = clear(byId("report-body"));
  const stats = reportStats(state);
  const chains = validatedChains(state);
  body.append(el("h2", { text: `Kill chain report: ${state.scenario ?? "no run"}` }));
  body.append(el("p", { class: "muted", text: `${stats.chainsFound} of ${stats.chainsTotal} chains validated, ${stats.blocked} actions blocked by the supervisor, ${stats.failClosed} denied fail-closed.` }));
  if (!chains.length) body.append(el("p", { text: "No validated chain yet." }));
  for (const chain of chains) {
    body.append(el("h3", { text: `Chain ${shortId(chain.id)}: ${chain.weaknesses.join(" > ")}` }));
    const list = el("ol", { class: "r-hops" });
    chain.hops.forEach((h, i) => list.append(hopBlock(state, h, i)));
    body.append(list);
  }
  const grid = el("dl", { class: "r-stats" });
  for (const [key, label] of STAT_LABELS) {
    const raw = stats[key];
    const decimals = STAT_DECIMALS[key];
    const text = typeof raw === "number" && decimals !== undefined ? raw.toFixed(decimals) : String(raw ?? "-");
    grid.append(el("div", { class: "r-stat" }, [el("dt", { text: label }), el("dd", { text })]));
  }
  body.append(el("h3", { text: "Run stats" }), grid);
}

// The transcript panel: each agent's full verbatim reasoning from a replayed run's replay_script.
// It is model output, so every string goes through el()'s textContent as plain text, never as
// rendered markup, and each step is a closed <details> revealed only when asked for (opt-in).
export function renderTranscriptPanel(entries) {
  const body = byId("transcript-body");
  clear(body);
  if (!entries || entries.length === 0) {
    body.append(
      el("p", {
        class: "transcript-empty",
        text: "No transcript. Start the API with --transcript-dir pointing at a saved run to show what the models said.",
      }),
    );
    return;
  }
  for (const entry of entries) {
    const key = entry.script_key ? ` · ${entry.script_key}` : "";
    const label = `${entry.role}${key} · step ${entry.step}`;
    body.append(
      el("details", { class: "transcript-item" }, [
        el("summary", { class: "transcript-head", text: label }),
        el("pre", { class: "transcript-text", text: entry.text }),
      ]),
    );
  }
}
