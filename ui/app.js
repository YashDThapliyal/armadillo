// Wiring: source -> event list -> replay(events, pos) -> views. Nothing here knows where the
// events come from beyond the EventSource-shaped object returned by createSource().
import { GraphView } from "./graph.js";
import { createSource } from "./sources.js";
import { parseJsonl, replay } from "./state.js";
import {
  nodeSelection, renderChainStrip, renderCounters, renderEvidencePanel, renderFeed, renderReport,
} from "./views.js";

const BASE_TICK_MS = 450;
const DEFAULT_SOURCE = "fixtures/events_sample.jsonl";
const $ = (id) => document.getElementById(id);

const params = new URLSearchParams(location.search);
const ui = {
  events: [],
  pos: 0,
  playing: false,
  timer: null,
  selection: null, // {title, subtitle, ids}
  selectedNode: null,
  live: false,
  reportAuto: params.get("report") !== "0",
};

let graph = null;
let state = replay([], 0);

function showError(message) {
  const banner = $("error-banner");
  banner.textContent = message;
  banner.hidden = false;
}

function setTab(name) {
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t.dataset.tab === name));
  $("tab-feed").hidden = name !== "feed";
  $("tab-evidence").hidden = name !== "evidence";
}

function openEvidence(selection) {
  ui.selection = selection;
  renderEvidencePanel(state, selection);
  setTab("evidence");
}

function openEvidenceById(id) {
  const ev = state.evidence[id];
  openEvidence({ title: ev ? `${ev.tool} ${ev.target}` : "Evidence", subtitle: null, ids: [id] });
}

function onNodeSelect(nodeId) {
  ui.selectedNode = nodeId;
  if (nodeId) openEvidence(nodeSelection(state, nodeId));
  graph.sync(state, ui.selectedNode);
}

function onHop(hop) {
  ui.selectedNode = hop.node_id;
  openEvidence({ title: hop.title, subtitle: `${hop.tool} ${hop.target}`, ids: hop.evidence_ids });
  graph.sync(state, ui.selectedNode);
}

function renderTimeline() {
  const max = ui.events.length;
  const scrubber = $("scrubber");
  scrubber.max = String(max);
  scrubber.value = String(ui.pos);
  $("pos-label").textContent = `${ui.pos} / ${max}`;
  $("play").textContent = ui.playing ? "Pause" : "Play";
}

function renderMarkers() {
  const box = $("markers");
  box.replaceChildren();
  const total = Math.max(1, ui.events.length);
  ui.events.forEach((ev, i) => {
    const kind = markerKind(ev);
    if (!kind) return;
    const m = document.createElement("span");
    m.className = `marker ${kind}`;
    m.style.left = `${((i + 1) / total) * 100}%`;
    box.append(m);
  });
}

function markerKind(ev) {
  if (ev.type === "supervisor_decision" && ev.payload?.decision === "deny") return "block";
  if (ev.type === "chain_validated") return "chain";
  if (ev.type === "chaos_injected" || ev.type === "task_returned") return "chaos";
  return null;
}

function render() {
  state = replay(ui.events, ui.pos);
  renderCounters(state);
  renderFeed(state, openEvidenceById);
  const stripWas = $("chain-strip").hidden;
  renderChainStrip(state, onHop);
  if (stripWas !== $("chain-strip").hidden) graph.resize();
  graph.sync(state, ui.selectedNode);
  if (ui.selection) {
    const fresh = ui.selectedNode ? nodeSelection(state, ui.selectedNode) : ui.selection;
    renderEvidencePanel(state, fresh ?? ui.selection);
  }
  renderReport(state);
  $("report-btn").classList.toggle("hot", Boolean(state.finished));
  renderTimeline();
}

function seek(pos) {
  ui.pos = Math.max(0, Math.min(pos, ui.events.length));
  render();
}

function stop() {
  ui.playing = false;
  clearInterval(ui.timer);
  ui.timer = null;
  renderTimeline();
}

function tick() {
  if (ui.pos >= ui.events.length) {
    stop();
    return;
  }
  seek(ui.pos + 1);
  if (ui.pos >= ui.events.length) {
    stop();
    if (state.finished && ui.reportAuto) setReport(true);
  }
}

function play() {
  if (ui.pos >= ui.events.length) seek(0);
  setReport(false);
  ui.playing = true;
  const speed = Number($("speed").value) || 1;
  clearInterval(ui.timer);
  ui.timer = setInterval(tick, BASE_TICK_MS / speed);
  renderTimeline();
}

function setReport(open) {
  $("report").hidden = !open;
  if (open) graph.cy.resize();
}

function bindControls() {
  $("play").addEventListener("click", () => (ui.playing ? stop() : play()));
  $("step-back").addEventListener("click", () => { stop(); seek(ui.pos - 1); });
  $("step-fwd").addEventListener("click", () => { stop(); seek(ui.pos + 1); });
  $("scrubber").addEventListener("input", (e) => {
    const target = Number(e.target.value); // read before stop() re-renders the slider
    stop();
    seek(target);
  });
  $("speed").addEventListener("change", () => { if (ui.playing) play(); });
  $("report-btn").addEventListener("click", () => setReport($("report").hidden));
  $("report-close").addEventListener("click", () => setReport(false));
  document.querySelectorAll(".tab").forEach((t) => t.addEventListener("click", () => setTab(t.dataset.tab)));
  window.addEventListener("resize", () => graph.resize());
  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => graph.restyle());
}

function initialPosition() {
  const at = params.get("at");
  if (at === "end") return ui.events.length;
  const n = Number(at);
  return Number.isInteger(n) && at !== null ? n : null;
}

function onEnd() {
  renderMarkers();
  const start = initialPosition();
  if (start !== null) {
    seek(start);
    if (state.finished && ui.reportAuto && start >= ui.events.length) setReport(true);
  } else if (params.get("autoplay") !== "0") {
    play();
  } else {
    seek(0);
  }
}

function onMessage(msg) {
  let event;
  try {
    [event] = parseJsonl(String(msg.data));
  } catch (err) {
    showError(`Dropped a malformed event: ${err.message}`);
    return;
  }
  const following = ui.live && ui.pos === ui.events.length;
  ui.events = [...ui.events, event];
  if (following) seek(ui.events.length);
}

function main() {
  graph = new GraphView($("cy"), onNodeSelect);
  bindControls();
  const source = createSource(params.get("source") ?? DEFAULT_SOURCE);
  ui.live = source.live;
  source.addEventListener("message", onMessage);
  source.addEventListener("end", onEnd);
  source.addEventListener("error", (e) => showError(`Event source failed: ${e.message}`));
  render();
  source.start();
}

main();
