// The Swarm and Findings views: the same state as the network, listed for reading.
import { workerLabels } from "./board.js";
import { classToken, clear, el } from "./dom.js";
import { agentStatus, chainBlocks } from "./inspector.js";
import { objectiveOf, whyDispatched } from "./provenance.js";

const ROLE_ORDER = ["recon", "specialist", "chainer", "validator", "judge", "baseline"];
const ROLE_NAMES = { recon: "Recon", specialist: "Specialist", chainer: "Chain search", validator: "Validator", judge: "Judge", baseline: "Baseline" };
const ROLE_NOTES = {
  recon: "Maps a zone and its services",
  specialist: "Probes one service",
  chainer: "Links findings into a chain",
  validator: "Replays a reported chain",
};

function pill(task) {
  return el("span", { class: `agent-code role-${classToken(task.role ?? "agent")}`, text: task.agentCode ?? "?" });
}

function agentCard(state, task, names, onSelect, selection) {
  const [status, tone] = agentStatus(task);
  const action = task.at?.tool ? `${task.at.tool} on ${task.at.target}` : "No action yet";
  return el("button", { class: `agent-card${selection?.kind === "agent" && selection.id === task.id ? " current" : ""}`, attrs: { type: "button" }, onclick: () => onSelect({ kind: "agent", id: task.id }) }, [
    el("div", { class: "agent-card-head" }, [pill(task), el("strong", { text: objectiveOf(task), attrs: { title: objectiveOf(task) } }), el("span", { class: `status-chip ${tone}`, text: status })]),
    el("p", { text: action, attrs: { title: action } }),
    el("small", { text: `${whyDispatched(state, task.id).text} Hosted on ${names[task.worker] ?? "no worker"}.` }),
  ]);
}

export function renderSwarmPage(state, selection, onSelect) {
  const root = clear(document.getElementById("page-swarm"));
  const claimed = Object.values(state.tasks).filter((task) => task.agentCode);
  const active = claimed.filter((task) => task.status === "inflight" && !state.finished);
  const ended = claimed.filter((task) => !active.includes(task));
  const names = workerLabels(state);
  root.append(el("h2", { class: "page-title", text: "Swarm" }));
  root.append(el("div", { class: "role-key" }, ROLE_ORDER.filter((role) => ROLE_NOTES[role]).map((role) => el("span", {}, [
    el("span", { class: `agent-code role-${role}`, text: role[0].toUpperCase() }),
    el("span", { text: `${ROLE_NAMES[role]}: ${ROLE_NOTES[role]}` }),
  ]))));
  root.append(el("h3", { class: "page-section", text: `Active now, ${active.length}` }));
  root.append(active.length
    ? el("div", { class: "agent-grid" }, active.map((task) => agentCard(state, task, names, onSelect, selection)))
    : el("p", { class: "empty-copy", text: "No agents active at this point in the run." }));
  if (ended.length) {
    root.append(el("details", { class: "page-fold" }, [
      el("summary", { text: `Finished or returned, ${ended.length}` }),
      el("div", { class: "agent-grid" }, [...ended].reverse().map((task) => agentCard(state, task, names, onSelect, selection))),
    ]));
  }
}

function findingLine(state, finding, onSelect, selection) {
  const code = state.tasks[finding.taskId]?.agentCode;
  return el("button", { class: `page-finding${selection?.kind === "finding" && selection.id === finding.finding_id ? " current" : ""}`, attrs: { type: "button" }, onclick: () => onSelect({ kind: "finding", id: finding.finding_id }) }, [
    el("span", { class: `finding-icon ${classToken(finding.kind)}`, text: ["weakness", "credential"].includes(finding.kind) ? "★" : "•" }),
    el("span", { class: "finding-copy" }, [el("strong", { text: finding.title }), el("small", { text: finding.subject ?? "" })]),
    el("span", { class: "stream-code", text: code ?? "" }),
  ]);
}

export function renderFindingsPage(state, selection, onSelect) {
  const root = clear(document.getElementById("page-findings"));
  const all = Object.values(state.findings).reverse();
  const major = all.filter((finding) => ["weakness", "credential"].includes(finding.kind));
  const minor = all.filter((finding) => !major.includes(finding));
  root.append(el("h2", { class: "page-title", text: "Findings" }));
  root.append(el("h3", { class: "page-section", text: "Attack chains" }), el("div", { class: "page-chains" }, chainBlocks(state, onSelect)));
  root.append(el("h3", { class: "page-section", text: `Weaknesses and credentials, ${major.length}` }));
  root.append(major.length ? el("div", { class: "page-list" }, major.map((finding) => findingLine(state, finding, onSelect, selection))) : el("p", { class: "empty-copy", text: "None reported at this point in the run." }));
  if (minor.length) {
    root.append(el("details", { class: "page-fold" }, [
      el("summary", { text: `Hosts and services, ${minor.length}` }),
      el("div", { class: "page-list" }, minor.map((finding) => findingLine(state, finding, onSelect, selection))),
    ]));
  }
  root.append(el("p", { class: "page-note", text: "Findings are what agents reported. Only a chain marked validated has been independently replayed." }));
}
