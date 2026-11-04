// Wiring: source -> event list -> replay(events, pos) -> views. Nothing here knows where the
// events come from beyond the EventSource-shaped object a source hands it.
import { fetchConfig, fetchTranscript } from "./api.js";
import { GraphView } from "./graph.js";
import { RunControls } from "./runs.js";
import { createSource, HistorySource, WebSocketSource } from "./sources.js";
import { parseJsonl, reduce, replay } from "./state.js";
import {
  nodeSelection, renderChainStrip, renderCounters, renderEvidencePanel, renderFeed, renderReport,
  renderTranscriptPanel,
} from "./views.js";

const BASE_TICK_MS = 450;
const LIVE_RENDER_MS = 100; // A backlog arrives faster than anyone can see, so renders are grouped.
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
  following: false,
  source: null,
  renderTimer: null,
  stateAt: 0,
  reportAuto: params.get("report") !== "0",
};

let graph = null;
let state = replay([], 0);

function showError(message) {
  const banner = $("error-banner");
  banner.textContent = message;
  banner.hidden = false;
}

function clearError() {
  $("error-banner").hidden = true;
}

function setConnection(text) {
  $("conn").textContent = text;
  $("conn").dataset.state = text;
}

function setTab(name) {
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t.dataset.tab === name));
  $("tab-feed").hidden = name !== "feed";
  $("tab-evidence").hidden = name !== "evidence";
  $("tab-transcript").hidden = name !== "transcript";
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

// Forward needs only the new events. Replaying from zero on every live event would cost more with
// each one, while scrubbing back has no choice.
function stateAt(pos) {
  if (pos < ui.stateAt) {
    state = replay(ui.events, pos);
  } else {
    for (let i = ui.stateAt; i < pos; i += 1) state = reduce(state, ui.events[i]);
  }
  ui.stateAt = pos;
  return state;
}

function render() {
  stateAt(ui.pos);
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
  ui.following = ui.live && ui.pos === ui.events.length; // scrubbing back stops following the run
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
  if (ui.live) {
    setConnection("run over");
    flushLive();
    if (state.finished && ui.reportAuto && ui.pos === ui.events.length) setReport(true);
    return;
  }
  setConnection("replay");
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

function flushLive() {
  clearTimeout(ui.renderTimer);
  ui.renderTimer = null;
  if (ui.following) ui.pos = ui.events.length;
  renderMarkers();
  render();
}

function scheduleLiveRender() {
  if (ui.renderTimer === null) ui.renderTimer = setTimeout(flushLive, LIVE_RENDER_MS);
}

function onMessage(msg) {
  let event;
  try {
    [event] = parseJsonl(String(msg.data));
  } catch (err) {
    showError(`Dropped a malformed event: ${err.message}`);
    return;
  }
  ui.events = [...ui.events, event];
  if (ui.live) scheduleLiveRender();
}

function attach(source) {
  ui.source?.close();
  stop();
  clearTimeout(ui.renderTimer);
  clearError();
  Object.assign(ui, {
    source, events: [], pos: 0, stateAt: 0, live: source.live, following: source.live,
    selection: null, selectedNode: null, renderTimer: null,
  });
  state = replay([], 0);
  setReport(false);
  setTab("feed");
  setConnection(source.live ? "connecting" : "loading");
  source.addEventListener("open", () => { if (source.live) { setConnection("live"); clearError(); } });
  source.addEventListener("reconnecting", () => setConnection("reconnecting"));
  source.addEventListener("message", onMessage);
  source.addEventListener("end", onEnd);
  source.addEventListener("error", (e) => showError(`Event source failed: ${e.message}`));
  renderMarkers();
  render();
  source.start();
}

function selectRun(run) {
  const url = new URL(location.href);
  url.searchParams.set("run", run.id);
  history.replaceState(null, "", url);
  attach(run.status === "running" ? new WebSocketSource(run.id) : new HistorySource(run.id));
  loadTranscript(run.id);
}

async function loadTranscript(runId) {
  try {
    renderTranscriptPanel(await fetchTranscript(runId));
  } catch (err) {
    console.info(`No transcript for ${runId}: ${err.message}`);
    renderTranscriptPanel([]);
  }
}

async function apiConfig() {
  if (params.has("source")) return null; // an explicit file means no server is involved
  try {
    return await fetchConfig();
  } catch (err) {
    console.info(`No API here, showing the sample run (${err.message})`);
    return null;
  }
}

async function main() {
  graph = new GraphView($("cy"), onNodeSelect);
  bindControls();
  render();
  const config = await apiConfig();
  if (config === null) {
    attach(createSource(params.get("source") ?? DEFAULT_SOURCE));
    return;
  }
  const controls = new RunControls({
    config, wanted: params.get("run"), onSelect: selectRun, showError, clearError,
  });
  await controls.start();
}

main();
