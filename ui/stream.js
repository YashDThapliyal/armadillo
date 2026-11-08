// The event stream: the reducer's feed as readable rows. Rows hold what happened at this replay
// position and nothing else, so scrubbing the timeline rewinds the stream with it. Event strings are
// hostile, so they only ever reach the page through textContent.
import { workerLabels } from "./board.js";
import { clear, el } from "./dom.js";

const DEFAULT_ROW_LIMIT = 300;
const PRIMARY_FINDINGS = new Set(["weakness", "credential"]);
const FINDING_LABELS = Object.assign(Object.create(null), { weakness: "Weakness", credential: "Credential", host: "Host", service: "Service" });
const FILTER_KINDS = {
  findings: new Set(["finding", "chain", "block"]),
  agents: new Set(["finding", "chain", "block", "step", "tool", "recover", "chaos"]),
};
const AGENT_TASK_TAGS = new Set(["CLAIM", "DONE", "DEAD"]);
export const STREAM_FILTERS = [["all", "All"], ["agents", "Agents"], ["findings", "Findings"]];
const EMPTY_TEXT = {
  all: "No events at this point in the run.",
  agents: "No agent activity at this point in the run.",
  findings: "Nothing found at this point in the run.",
};

function belongs(entry, filter) {
  if (entry.kind === "step" && !String(entry.text ?? "").trim()) return false;
  if (filter === "all") return true;
  if (FILTER_KINDS[filter].has(entry.kind)) return true;
  return filter === "agents" && AGENT_TASK_TAGS.has(entry.tag);
}

function claimText(state, entry) {
  const task = state.tasks[entry.taskId];
  if (entry.attempt > 1) return `Reassigned, attempt ${entry.attempt}`;
  if (task?.type === "chain_search") return "Searching for a chain";
  if (task?.type === "validate") return "Validating a chain";
  return task?.subject ? `Dispatched to ${task.subject}` : "Dispatched";
}

function findingText(entry) {
  const label = FINDING_LABELS[entry.findingKind] ?? "Finding";
  return `${label}: ${entry.title ?? "untitled"}`;
}

function rowText(state, entry, workers) {
  const worker = workers[entry.workerId] ?? "A worker";
  switch (entry.tag) {
    case "FINDING": return findingText(entry);
    case "TOOL": return entry.text.replace(/ -> ([^>]*)$/, ": $1");
    case "CLAIM": return claimText(state, entry);
    case "DONE":
      if (!entry.newFindings) return "Finished";
      return `Finished with ${entry.newFindings} new finding${entry.newFindings === 1 ? "" : "s"}`;
    case "RETURNED": return `Returned to the queue: ${entry.reason ?? "no reason recorded"}`;
    case "RECOVERED": return `Recovered by ${worker}`;
    case "DEAD": return `Failed: ${entry.reason ?? "no reason recorded"}`;
    case "WORKER": return entry.stopped ? `${worker} stopped: ${entry.reason ?? "no reason recorded"}` : `${worker} joined the swarm`;
    default: return entry.text;
  }
}

function rowKind(entry) {
  if (entry.kind === "finding" && PRIMARY_FINDINGS.has(entry.findingKind)) return "weakness";
  return entry.kind;
}

function rowSelection(entry) {
  if (entry.findingId) return { kind: "finding", id: entry.findingId };
  if (entry.chainId) return { kind: "chain", id: entry.chainId };
  if (entry.taskId) return { kind: "agent", id: entry.taskId };
  return null;
}

export function streamRows(state, filter = "agents", limit = DEFAULT_ROW_LIMIT) {
  const chosen = filter === "all" || FILTER_KINDS[filter] ? filter : "agents";
  const matching = state.feed.filter((entry) => belongs(entry, chosen));
  const workers = workerLabels(state);
  const rows = matching.slice(-limit).map((entry) => ({
    seq: entry.seq,
    at: entry.at,
    kind: rowKind(entry),
    code: entry.taskId ? state.tasks[entry.taskId]?.agentCode ?? null : null,
    text: rowText(state, entry, workers),
    detail: entry.detail ?? null,
    selection: rowSelection(entry),
  }));
  return { rows, total: matching.length, hidden: Math.max(0, matching.length - rows.length), filter: chosen };
}

const sameSelection = (a, b) => Boolean(a && b) && a.kind === b.kind && a.id === b.id;

function streamRow(row, selection, onSelect) {
  const parts = [
    el("span", { class: `stream-code${row.code ? "" : " none"}`, text: row.code ?? "" }),
    el("span", { class: "stream-copy" }, [
      el("span", { class: "stream-text", text: row.text, attrs: { title: row.text } }),
      ...(row.detail ? [el("small", { text: row.detail })] : []),
    ]),
    el("time", { text: row.at }),
  ];
  const className = `stream-row ${row.kind}${sameSelection(row.selection, selection) ? " current" : ""}`;
  const item = row.selection
    ? el("button", { class: className, attrs: { type: "button" }, onclick: () => onSelect(row.selection) }, parts)
    : el("div", { class: `${className} static` }, parts);
  return el("li", {}, [item]);
}

// Newest first. A viewer who has scrolled down to read stays on the same rows as new ones arrive.
export function renderStream(list, { rows, hidden, filter }, selection, onSelect) {
  const scroller = list.parentElement;
  const before = scroller.scrollHeight;
  const { scrollTop } = scroller;
  clear(list);
  if (!rows.length) list.append(el("li", { class: "stream-note", text: EMPTY_TEXT[filter] }));
  for (const row of [...rows].reverse()) list.append(streamRow(row, selection, onSelect));
  if (hidden) list.append(el("li", { class: "stream-note", text: `${hidden} earlier in full history` }));
  scroller.scrollTop = scrollTop > 0 ? scrollTop + scroller.scrollHeight - before : 0;
}

// One agent's own record, newest first: its reasoning, tool calls, findings and how it ended.
export function taskRows(state, taskId) {
  const workers = workerLabels(state);
  return state.feed
    .filter((entry) => entry.taskId === taskId && entry.tag !== "QUEUE" && entry.tag !== "ALLOW" && belongs(entry, "all"))
    .map((entry) => ({ seq: entry.seq, at: entry.at, kind: rowKind(entry), code: null, text: rowText(state, entry, workers), detail: entry.detail ?? null, selection: entry.findingId ? { kind: "finding", id: entry.findingId } : null }))
    .reverse();
}
