// The left sidebar: how work gets assigned. There is no central planning agent in this system. Agents
// queue follow-up tasks when they finish, workers claim tasks from the queue, and a supervisor rules
// on each action, so "decisions" here are those recorded events, kept apart from what agents execute.
import { swarmCounts, workerLabels } from "./board.js";
import { clear, el } from "./dom.js";
import { icon } from "./icons.js";
import { storyAt } from "./narrative.js";
import { agents } from "./state.js";

const DECISION_LIMIT = 60;
const MAX_PIPS = 6;
const DECISION_KINDS = new Set(["run", "dispatch", "discovery", "chain", "validated", "blocked", "failed"]);
const ICONS = { run: "flag", dispatch: "fork", discovery: "search", chain: "link", validated: "check", blocked: "block", failed: "block", done: "check" };

function isDecision(item) {
  return DECISION_KINDS.has(item.kind) || (item.kind === "done" && item.productive);
}

export function decisionRows(story, position, limit = DECISION_LIMIT) {
  return storyAt(story, position, Infinity).filter(isDecision).slice(-limit).reverse().map((item) => ({
    key: `${item.kind}:${item.index}`,
    kind: item.kind,
    at: item.at,
    title: item.parts ? item.text : item.title ?? item.text,
    detail: item.parts ? "" : item.detail ?? "",
    selection: item.selection ?? null,
  }));
}

export function controllerSummary(state) {
  const counts = swarmCounts(state);
  const workers = `${counts.workersOnline} worker${counts.workersOnline === 1 ? "" : "s"}`;
  if (state.map && !state.startedAt) return "Scenario loaded, waiting for the swarm";
  if (state.finished) return `Run ${state.finished.status ?? "ended"}`;
  if (!state.startedAt) return "Waiting for a run";
  const queued = counts.queued ? `, ${counts.queued} queued` : "";
  const stranded = counts.stranded ? `, ${counts.stranded} stranded` : "";
  if (!counts.agents) return `No agents active, ${workers} online${queued}`;
  return `${counts.agents} agent${counts.agents === 1 ? "" : "s"} on ${counts.workersBusy} of ${workers}${stranded}${queued}`;
}

function workerStrip(state) {
  const names = workerLabels(state);
  const hosted = state.finished ? [] : agents(state);
  return Object.keys(names).filter((id) => state.workers[id]).map((id) => {
    const count = hosted.filter((agent) => agent.worker === id).length;
    const running = state.workers[id].running;
    return el("span", {
      class: `worker${running ? "" : " stopped"}`,
      attrs: { title: `${names[id]}: ${count} agent${count === 1 ? "" : "s"}. ${running ? "Online" : "Stopped"}.` },
    }, [
      el("span", { text: names[id] }),
      el("span", { class: "worker-pips" }, Array.from({ length: Math.min(count, MAX_PIPS) }, () => el("i"))),
    ]);
  });
}

function decisionRow(row, onSelect) {
  const parts = [
    el("span", { class: `decision-icon ${row.kind}` }, [icon(ICONS[row.kind] ?? "fork")]),
    el("span", { class: "decision-copy" }, [
      el("strong", { text: row.title, attrs: { title: row.title } }),
      ...(row.detail ? [el("small", { text: row.detail, attrs: { title: row.detail } })] : []),
    ]),
    el("time", { text: row.at }),
  ];
  const item = row.selection
    ? el("button", { class: "decision", attrs: { type: "button" }, onclick: () => onSelect(row.selection) }, parts)
    : el("div", { class: "decision static" }, parts);
  return el("li", {}, [item]);
}

export function renderController(state, story, position, onSelect) {
  document.getElementById("controller-summary").textContent = controllerSummary(state);
  clear(document.getElementById("worker-strip")).append(...workerStrip(state));
  const rows = decisionRows(story, position);
  const list = clear(document.getElementById("decision-list"));
  if (!rows.length) list.append(el("li", { class: "stream-note", text: "No decisions at this point in the run." }));
  list.append(...rows.map((row) => decisionRow(row, onSelect)));
}
