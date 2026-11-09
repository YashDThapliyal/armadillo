// The page header, the final report and the transcript panel. Hostile event strings only enter
// through textContent.
import { clear, el } from "./dom.js";
import { chainBlocks } from "./inspector.js";
import { counters, reportStats } from "./state.js";

const byId = (id) => document.getElementById(id);
const titled = (name) => name.replaceAll("_", " ").replace(/\b\w/g, (letter) => letter.toUpperCase()).replace(/\bAsterpoint\b/g, "AsterPoint");

function elapsed(state) {
  if (!state.startedAt || !state.now) return "00:00";
  const seconds = Math.max(0, Math.round((Date.parse(state.now) - Date.parse(state.startedAt)) / 1000));
  return `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

export function renderHeader(state) {
  const c = counters(state);
  const scenario = state.scenario ?? state.map?.name;
  byId("run-title").textContent = scenario ? `${titled(scenario)} (simulated)` : "Waiting for a run";
  byId("run-status").textContent = state.finished ? state.finished.status : state.scenario ? "running" : "idle";
  byId("elapsed").textContent = elapsed(state);
  byId("elapsed").title = `Time since the run started. ${c.chainsFound} of ${c.chainsTotal} chains validated, $${c.spentUsd.toFixed(2)} spent.`;
  // The objective rides on the right of the Orchestrator band: the destination (from the safe map)
  // plus how many hosts the swarm has uncovered so far.
  const objective = state.map?.objective ?? null;
  const goal = byId("orch-goal");
  if (goal) {
    if (objective) {
      const discovered = Object.values(state.nodes ?? {}).filter((n) => n.kind === "host").length;
      const total = state.map?.hosts?.length ?? 0;
      const seen = total ? ` · ${discovered}/${total} hosts found` : "";
      goal.textContent = `Goal: read ${objective.capability.replace(/^read:/, "")} on ${objective.host}${seen}`;
    } else {
      goal.textContent = "";
    }
  }
}

export function renderReport(state) {
  const body = clear(byId("report-body"));
  const stats = reportStats(state);
  body.append(el("h2", { text: state.scenario ? titled(state.scenario) : "No run" }));
  body.append(el("p", { class: "report-lead", text: `${stats.chainsFound} of ${stats.chainsTotal} chains independently validated. ${stats.blocked} actions were blocked by policy.` }));
  const grid = el("dl", { class: "report-grid" });
  for (const [label, value] of [
    ["Status", stats.status], ["Duration", stats.durationS === null ? "Not recorded" : `${stats.durationS.toFixed(1)}s`],
    ["Findings", stats.findings], ["Tool calls", stats.toolCalls], ["Tasks complete", stats.tasksCompleted],
    ["Nodes observed", stats.nodesDiscovered], ["Cost", `$${stats.costUsd.toFixed(2)}`],
  ]) grid.append(el("div", {}, [el("dt", { text: label }), el("dd", { text: value })]));
  body.append(grid, ...chainBlocks(state, () => {}));
}

export function renderTranscriptPanel(entries) {
  const body = clear(byId("transcript-body"));
  if (!entries || entries.length === 0) {
    body.append(el("p", { class: "empty-copy", text: "No transcript. Start the API with --transcript-dir pointing at a saved run to show what the models said." }));
    return;
  }
  for (const entry of entries) {
    const key = entry.script_key ? ` · ${entry.script_key}` : "";
    body.append(el("details", { class: "transcript-item" }, [
      el("summary", { class: "transcript-head", text: `${entry.role}${key} · step ${entry.step}` }),
      el("pre", { class: "transcript-text", text: entry.text }),
    ]));
  }
}
