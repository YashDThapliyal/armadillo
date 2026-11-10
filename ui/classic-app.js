// One event stream, one reducer, one visual state model for live mode and deterministic replay.
import { fetchConfig, fetchTranscript } from "./api.js";
import { Atlas } from "./atlas.js";
import { parseScenarioMap, scenarioMapUrl } from "./board.js";
import { buildBriefing } from "./briefing.js";
import { chapterAt, chapters } from "./chapters.js";
import { renderController } from "./controller.js";
import { clear, el, installPressRescue, onPress } from "./dom.js";
import { icon } from "./icons.js";
import { renderInspector } from "./inspector.js";
import { createNarrator } from "./narrative.js";
import { renderFindingsPage, renderSwarmPage } from "./pages.js";
import { RunControls } from "./runs.js";
import { createSource, HistorySource, WebSocketSource } from "./sources.js";
import { eventIntegrity, orderEvents, parseJsonl, reduce, replay, validatedChains } from "./state.js";
import { renderStream, STREAM_FILTERS, streamRows } from "./stream.js";
import { renderHeader, renderReport, renderTranscriptPanel } from "./views.js";

const BASE_TICK_MS = 520;
const LIVE_RENDER_MS = 90;
const LIVE_MARKERS_MS = 1000;
const MAP_HOLD_MS = 1600;
const MAP_FETCH_TIMEOUT_MS = 5000;
// The flagship demo opens on the genuine, live-validated AsterPoint v2 run (run
// asterpoint-v2-mixed-final-1337): its run_started names scenario asterpoint_security_v2, so the
// board loads scenarios/asterpoint_security_v2.json and the briefing is drawn from that safe map.
// ?source= overrides it (e.g. the older fixtures/events_sample.jsonl the unit tests use).
const DEFAULT_SOURCE = "fixtures/asterpoint-v2-primary.jsonl";
const $ = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);

const ui = {
  events: [], pos: 0, playing: false, timer: null, selection: null, view: "overview",
  live: false, following: false, rewinding: false, source: null, renderTimer: null, stateAt: 0,
  reportAuto: params.get("report") === "1", drawerOpen: false, drawerPanel: "events",
  streamFilter: "agents", streamKey: null, decisionKey: null,
  map: null, mapFor: null, mapLoading: Promise.resolve(), introTimer: null,
  narrator: null, narratorMap: null, narrated: 0, narratedLast: null, sourceNote: "", markersAt: 0,
  guided: params.get("guided") !== "0", chapters: [], chaptersFor: null, chapterKey: null,
};

// Short pill labels for the guided-demo chapter strip, keyed by the chapter ids chapters.js emits.
// The chapters themselves (and their event anchors) are the authority; these only shorten the names.
const CHAPTER_SHORT = {
  briefing: "Briefing", discovery: "Discovery", identity: "Identity", parallel: "Parallel",
  convergence: "Convergence", evidence: "Evidence", reconstructed: "Reconstructed", validated: "Validated",
};

let graph;
let state = replay([], 0);

function showError(message) {
  $("error-banner").textContent = message;
  $("error-banner").hidden = false;
}

function clearError() { $("error-banner").hidden = true; }

function setConnection(text) {
  $("conn").textContent = text;
  $("conn").dataset.state = text;
}

function setView(view) {
  ui.view = view;
  document.body.dataset.view = view;
  document.querySelectorAll(".nav-item").forEach((item) => {
    const active = item.dataset.view === view;
    item.classList.toggle("active", active);
    item.setAttribute("aria-current", active ? "page" : "false");
  });
  $("page-network").hidden = view === "swarm" || view === "findings";
  $("page-swarm").hidden = view !== "swarm";
  $("page-findings").hidden = view !== "findings";
  ui.pageKey = null;
  render();
}

function renderSelection() {
  const open = Boolean(ui.selection);
  $("inspector").hidden = !open;
  document.body.classList.toggle("inspector-open", open);
  renderInspector(state, ui.selection, select, renderSelection);
}

function isContinuous() {
  return ui.playing || (ui.live && ui.following);
}

function select(selection) {
  ui.selection = selection;
  renderSelection();
  renderPages(true);
  renderActivity();
  graph.sync(state, selection, isContinuous());
}

function eventLabel(event) {
  const payload = event.payload ?? {};
  const labels = {
    run_started: `Run started: ${payload.scenario ?? "scenario"}`,
    run_finished: `Run ${payload.status ?? "finished"}`,
    worker_started: "Worker joined",
    worker_stopped: `Worker stopped: ${payload.reason ?? "no reason recorded"}`,
    task_enqueued: `${payload.task_type ?? "Task"} queued${payload.subject ? `: ${payload.subject}` : ""}`,
    task_claimed: `${payload.task_type ?? "Task"} claimed by a worker`,
    task_completed: `${payload.task_type ?? "Task"} completed`,
    task_returned: `Assignment returned: ${payload.reason ?? "no reason recorded"}`,
    agent_step: payload.summary ?? "Agent step",
    supervisor_decision: `${payload.decision ?? "Decision"}: ${payload.tool ?? "tool"} ${payload.target ?? ""}`,
    tool_executed: `${payload.tool ?? "Tool"} ${payload.target ?? ""}: ${payload.status ?? ""}`,
    node_upserted: `${payload.label ?? "Node"}: ${payload.status ?? "observed"}`,
    edge_upserted: `${String(payload.kind ?? "relationship").replaceAll("_", " ")} observed`,
    finding_recorded: payload.title ?? "Finding recorded",
    chain_proposed: `Attack chain reported, ${payload.hops?.length ?? 0} steps`,
    chain_validated: "Attack chain independently validated",
    chain_rejected: "Attack chain rejected",
    chaos_injected: `${payload.kind ?? "Chaos"} injected`,
  };
  return labels[event.type] ?? event.type.replaceAll("_", " ");
}

function eventSelection(event) {
  const payload = event.payload ?? {};
  if (["task_claimed", "agent_step", "tool_executed", "supervisor_decision", "task_completed", "task_returned"].includes(event.type)) {
    return payload.task_id ? { kind: "agent", id: payload.task_id } : null;
  }
  if (event.type === "node_upserted") return { kind: "node", id: payload.node_id };
  if (event.type === "edge_upserted") return { kind: "edge", id: payload.edge_id };
  if (event.type === "finding_recorded") return { kind: "finding", id: payload.finding_id };
  if (["chain_proposed", "chain_validated", "chain_rejected"].includes(event.type)) {
    return payload.chain_id ? { kind: "chain", id: payload.chain_id } : null;
  }
  return null;
}

async function fetchScenarioMap(name) {
  const url = scenarioMapUrl(name);
  if (!url) return null;
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(MAP_FETCH_TIMEOUT_MS) });
    if (!response.ok) { console.info(`No network map for ${name}: HTTP ${response.status}`); return null; }
    const map = parseScenarioMap(await response.json());
    if (!map) console.error(`Ignored a malformed network map for ${name}`);
    return map;
  } catch (error) {
    console.info(`No network map for ${name}: ${error.message}`);
    return null;
  }
}

// The board draws the scenario's map as soon as the scenario is known. Without a map it simply
// builds up from events, so a scenario with no published map still works.
function loadScenarioMap(name) {
  if (!name || ui.mapFor === name) return ui.mapLoading;
  ui.mapFor = name;
  ui.mapLoading = fetchScenarioMap(name).then((map) => {
    if (ui.mapFor !== name) return;
    ui.map = map;
    render();
  });
  return ui.mapLoading;
}

function clearIntro() {
  clearTimeout(ui.introTimer);
  ui.introTimer = null;
  graph?.setIntro(false);
}

function showBriefing(onBegin) {
  document.querySelector(".briefing")?.remove();
  const overlay = buildBriefing(ui.map, { live: ui.live }, () => { overlay.remove(); onBegin(); });
  document.body.append(overlay);
}

function playAfterMap() {
  if (!ui.map) { play(); return; }
  seek(0);
  graph.setIntro(true);
  // The briefing holds the run at the start until the viewer chooses to begin, so they get context
  // before the swarm moves. ?brief=0 keeps the old timed intro for anyone who wants to skip it.
  if (params.get("brief") === "0") {
    ui.introTimer = setTimeout(() => { clearIntro(); play(); }, MAP_HOLD_MS);
    return;
  }
  showBriefing(() => { clearIntro(); play(); });
}

function stateAt(pos) {
  if (pos < ui.stateAt) state = replay(ui.events, pos);
  else for (let index = ui.stateAt; index < pos; index += 1) state = reduce(state, ui.events[index]);
  ui.stateAt = pos;
  if ((state.map ?? null) !== ui.map) state = { ...state, map: ui.map };
  return state;
}

function clockAt(position) {
  const start = (ui.events.find((item) => item.type === "run_started") ?? ui.events[0])?.occurred_at;
  const event = ui.events[Math.min(position, ui.events.length) - 1];
  if (!start || !event?.occurred_at) return "00:00";
  const seconds = Math.max(0, Math.round((Date.parse(event.occurred_at) - Date.parse(start)) / 1000));
  return `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

// Live events usually append, so only new ones are told. A late event that lands earlier in the log
// changes what came before it, and that retells the story from the start.
function narrative() {
  const extendsPrior = ui.narrator && ui.narratorMap === ui.map && ui.events.length >= ui.narrated
    && (ui.narrated === 0 || ui.events[ui.narrated - 1] === ui.narratedLast);
  if (!extendsPrior) {
    // Rebuild when the scenario map arrives (async) so the story retells with friendly names.
    ui.narrator = createNarrator(ui.map);
    ui.narratorMap = ui.map;
    ui.narrated = 0;
  }
  ui.events.slice(ui.narrated).forEach(ui.narrator.append);
  ui.narrated = ui.events.length;
  ui.narratedLast = ui.events.at(-1) ?? null;
  return ui.narrator.story();
}

function renderTimeline() {
  const max = ui.events.length;
  const showBar = !ui.live || ui.rewinding;
  $("replay-bar").hidden = !showBar;
  $("rewind").hidden = !ui.live || ui.rewinding;
  $("go-live").hidden = !ui.live;
  $("scrubber").max = String(max);
  $("scrubber").value = String(ui.pos);
  $("pos-label").textContent = `${clockAt(ui.pos)} / ${clockAt(max)}`;
  $("pos-label").title = `Event ${ui.pos} of ${max}`;
  $("play").classList.toggle("playing", ui.playing);
  $("play").textContent = ui.playing ? "‖" : "▶";
  $("play").setAttribute("aria-label", ui.playing ? "Pause replay" : "Play replay");
  const atEnd = !ui.live && max > 0 && ui.pos === max;
  const base = state.reconstructed ? "Rebuilt from a saved trace" : ui.sourceNote;
  $("source-note").textContent = atEnd && !state.finished ? "Log ends before the run finished" : base;
}

// Guided-demo chapters are recomputed once the (async) scenario map arrives; the event stream is
// fixed for a replay, so after that they are stable.
function syncChapters() {
  if (ui.map && ui.chaptersFor !== ui.map) {
    ui.chapters = chapters(ui.events, ui.map);
    ui.chaptersFor = ui.map;
    ui.chapterKey = null;
  }
}

// Seek to a chapter's authentic event position. Pausing first so the moment holds on screen.
function jumpToChapter(chapter) {
  if (!chapter) return;
  stop();
  ui.rewinding = ui.live;
  ui.following = false;
  seek(chapter.at);
}

function renderChapterBar() {
  syncChapters();
  const bar = $("chapter-bar");
  const list = ui.chapters;
  // The guided strip belongs on a replay (or a rewound live tail) that has real milestones to move
  // between -- never on the live-growing tail, where "chapters" would be guessing at the future.
  const available = (!ui.live || ui.rewinding) && list.length > 1;
  bar.hidden = !available;
  document.body.classList.toggle("guided", available && ui.guided);
  if (!available) return;
  $("ch-main").hidden = !ui.guided;
  $("ch-mode").textContent = ui.guided ? "Explore mode" : "Guided demo";
  $("ch-mode").setAttribute("aria-pressed", String(!ui.guided));
  const current = chapterAt(list, ui.pos);
  const key = JSON.stringify([list.map((c) => c.id), current?.id, ui.guided]);
  if (key === ui.chapterKey) return;
  ui.chapterKey = key;
  const track = clear($("ch-track"));
  list.forEach((chapter, i) => {
    const active = chapter.id === current?.id;
    track.append(el("button", {
      class: `ch-pill${active ? " active" : ""}`,
      attrs: { type: "button", role: "tab", "aria-selected": String(active), title: chapter.note },
      onclick: () => jumpToChapter(chapter),
    }, [
      el("span", { class: "ch-step", text: String(i + 1) }),
      el("span", { class: "ch-name", text: CHAPTER_SHORT[chapter.id] ?? chapter.title }),
    ]));
  });
}

function renderDecisions() {
  const key = JSON.stringify([ui.pos, ui.events.length, state.counts, Object.keys(state.workers).length, Boolean(state.map)]);
  if (key === ui.decisionKey) return;
  ui.decisionKey = key;
  const story = narrative();
  // The latest story beat that has happened by the playhead -- the plain-English "what's happening
  // now" the mission strip shows. Live follows the newest; replay follows the scrubbed position.
  const reached = ui.live ? story : story.filter((item) => (item.index ?? 0) < ui.pos);
  const now = reached.at(-1) ?? null;
  const nowEl = $("orch-now");
  if (nowEl) nowEl.textContent = now ? now.text : "launches the agents and routes them into the network";
  // Independent validation is the climax: once the playhead passes the genuine chain_validated event,
  // the band transitions to a distinct "Independently validated" state with the real chain length.
  // Before that event it stays hidden, so nothing claims validation ahead of it happening.
  const validated = validatedChains(state);
  const validChip = $("orch-validated");
  $("orchestrator-band")?.classList.toggle("validated", validated.length > 0);
  if (validChip) {
    validChip.hidden = validated.length === 0;
    if (validated.length) {
      const hops = validated[0].hops?.length ?? 0;
      validChip.textContent = `✓ Independently validated${hops ? ` · ${hops}-step chain` : ""}`;
    }
  }
  const scroller = $("decision-list").parentElement;
  const before = scroller.scrollHeight;
  const { scrollTop } = scroller;
  renderController(state, story, ui.pos, select);
  scroller.scrollTop = scrollTop > 0 ? scrollTop + scroller.scrollHeight - before : 0;
}

function renderActivity() {
  const key = JSON.stringify([ui.streamFilter, state.feed.length, state.feed.at(-1)?.seq ?? null, ui.selection]);
  if (key === ui.streamKey) return;
  ui.streamKey = key;
  renderStream($("stream-list"), streamRows(state, ui.streamFilter), ui.selection, select);
}

function renderPages(force = false) {
  const key = JSON.stringify([ui.view, ui.pos, ui.events.length]);
  if (!force && key === ui.pageKey) return;
  ui.pageKey = key;
  if (ui.view === "swarm") renderSwarmPage(state, ui.selection, select);
  if (ui.view === "findings") renderFindingsPage(state, ui.selection, select);
}

function setStreamFilter(filter) {
  ui.streamFilter = filter;
  document.querySelectorAll(".stream-filter").forEach((button) => {
    const active = button.dataset.filter === filter;
    button.classList.toggle("active", active);
    button.setAttribute("aria-pressed", String(active));
  });
  $("stream-scroll").scrollTop = 0;
  renderActivity();
}

function bindStream() {
  for (const [filter, label] of STREAM_FILTERS) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "stream-filter";
    button.dataset.filter = filter;
    button.textContent = label;
    button.addEventListener("click", () => setStreamFilter(filter));
    $("stream-filters").append(button);
  }
}

function markerKind(event) {
  if (event.type === "task_claimed") return "dispatch";
  if (event.type === "finding_recorded" && ["weakness", "credential"].includes(event.payload?.kind)) return "finding";
  if (event.type === "chain_validated") return "validated";
  if (event.type === "chain_rejected" || event.type === "chain_proposed") return "chain";
  if (event.type === "supervisor_decision" && event.payload?.decision === "deny") return "blocked";
  return null;
}

function renderMarkers() {
  const markers = $("markers");
  markers.replaceChildren();
  const total = Math.max(1, ui.events.length);
  ui.events.forEach((event, index) => {
    const kind = markerKind(event);
    if (!kind) return;
    const marker = document.createElement("span");
    marker.className = `marker ${kind}`;
    marker.style.left = `${((index + 1) / total) * 100}%`;
    markers.append(marker);
  });
}

function renderEventList() {
  if (!ui.drawerOpen) return;
  const list = $("event-list");
  list.replaceChildren();
  ui.events.forEach((event, index) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = `event-button ${index + 1 === ui.pos ? "current" : ""}`;
    const time = document.createElement("time");
    time.textContent = clockAt(index + 1);
    const type = document.createElement("span");
    type.className = "event-type";
    type.textContent = event.type.replaceAll("_", " ");
    const copy = document.createElement("span");
    copy.textContent = eventLabel(event);
    button.append(time, type, copy);
    onPress(button, () => {
      stop();
      ui.following = false;
      ui.rewinding = ui.live;
      seek(index + 1);
      const selection = eventSelection(event);
      if (selection) select(selection);
    });
    const item = document.createElement("li");
    item.append(button);
    list.append(item);
  });
  const integrity = eventIntegrity(ui.events);
  $("integrity-label").textContent = integrity.complete && integrity.hasSequence
    ? "Full history" : `Partial history, ${integrity.gaps} missing sequence ${integrity.gaps === 1 ? "entry" : "entries"}`;
}

function render() {
  stateAt(ui.pos);
  renderHeader(state);
  renderDecisions();
  renderActivity();
  renderSelection();
  renderPages();
  renderReport(state);
  if (ui.view === "overview" || ui.view === "network") graph.sync(state, ui.selection, isContinuous());
  renderTimeline();
  renderChapterBar();
  renderEventList();
}

function seek(position) {
  ui.pos = Math.max(0, Math.min(position, ui.events.length));
  ui.following = ui.live && ui.pos === ui.events.length && ui.following;
  render();
}

function stop() {
  clearIntro();
  ui.playing = false;
  clearInterval(ui.timer);
  ui.timer = null;
  renderTimeline();
}

function tick() {
  if (ui.pos >= ui.events.length) { stop(); return; }
  seek(ui.pos + 1);
  if (ui.pos >= ui.events.length) {
    stop();
    if (state.finished && ui.reportAuto) setReport(true);
  }
}

function play() {
  clearIntro();
  if (ui.live && ui.pos >= ui.events.length) {
    goLive();
    return;
  }
  if (ui.pos >= ui.events.length) seek(0);
  setReport(false);
  ui.playing = true;
  clearInterval(ui.timer);
  ui.timer = setInterval(tick, BASE_TICK_MS / (Number($("speed").value) || 1));
  renderTimeline();
}

function goLive() {
  stop();
  ui.rewinding = false;
  ui.following = true;
  ui.pos = ui.events.length;
  render();
}

function startRewind() {
  ui.rewinding = true;
  ui.following = false;
  stop();
  render();
}

function setReport(open) {
  $("report").hidden = !open;
  if (!open) graph.resize();
}

function toggleDrawer(force) {
  ui.drawerOpen = force ?? !ui.drawerOpen;
  $("timeline-drawer").hidden = !ui.drawerOpen;
  renderEventList();
}

function setDrawerPanel(panel) {
  ui.drawerPanel = panel;
  document.querySelectorAll(".drawer-tab").forEach((button) => button.classList.toggle("active", button.dataset.drawerPanel === panel));
  $("event-list").hidden = panel !== "events";
  $("transcript-body").hidden = panel !== "transcript";
}

function bindControls() {
  $("controller-icon").append(icon("stack"));
  $("play").addEventListener("click", () => (ui.playing ? stop() : play()));
  $("rewind").addEventListener("click", startRewind);
  $("go-live").addEventListener("click", goLive);
  $("step-back").addEventListener("click", () => { stop(); ui.following = false; seek(ui.pos - 1); });
  $("step-fwd").addEventListener("click", () => { stop(); ui.following = false; seek(ui.pos + 1); });
  $("scrubber").addEventListener("input", (event) => {
    const target = Number(event.target.value); // read first: stop() redraws the slider at the old spot
    stop();
    ui.following = false;
    seek(target);
  });
  $("speed").addEventListener("change", () => { if (ui.playing) play(); });
  $("report-btn").addEventListener("click", () => setReport(true));
  $("report-close").addEventListener("click", () => setReport(false));
  $("history-close").addEventListener("click", () => toggleDrawer(false));
  document.querySelectorAll("[data-history]").forEach((button) => button.addEventListener("click", () => toggleDrawer()));
  $("inspector-close").addEventListener("click", () => select(null));
  document.querySelectorAll(".drawer-tab").forEach((button) => button.addEventListener("click", () => setDrawerPanel(button.dataset.drawerPanel)));
  $("zoom-in").addEventListener("click", () => { graph.manualView = true; graph.zoom(0.82); });
  $("zoom-out").addEventListener("click", () => { graph.manualView = true; graph.zoom(1.2); });
  $("zoom-fit").addEventListener("click", () => graph.fit());
  $("ch-prev").addEventListener("click", () => {
    const before = ui.chapters.filter((chapter) => chapter.at < ui.pos);
    if (before.length) jumpToChapter(before.at(-1));
  });
  $("ch-next").addEventListener("click", () => {
    const next = ui.chapters.find((chapter) => chapter.at > ui.pos);
    if (next) jumpToChapter(next);
  });
  $("ch-mode").addEventListener("click", () => { ui.guided = !ui.guided; render(); });
  document.querySelectorAll(".nav-item").forEach((item) => item.addEventListener("click", () => setView(item.dataset.view)));
  window.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      if (ui.drawerOpen) toggleDrawer(false);
      else if (ui.selection) select(null);
    }
    if (event.code === "Space" && !event.defaultPrevented && !["INPUT", "SELECT", "BUTTON", "SUMMARY"].includes(document.activeElement?.tagName) && !$("replay-bar").hidden) {
      event.preventDefault();
      if (ui.playing) stop(); else play();
    }
    if (event.altKey && (event.key === "ArrowLeft" || event.key === "ArrowRight")) {
      stop();
      ui.rewinding = ui.live;
      ui.following = false;
      seek(ui.pos + (event.key === "ArrowLeft" ? -1 : 1));
    }
  });
}

function initialPosition() {
  const at = params.get("at");
  if (at === "end") return ui.events.length;
  const position = Number(at);
  return Number.isInteger(position) && at !== null ? position : null;
}

async function onEnd() {
  const source = ui.source;
  await ui.mapLoading;
  if (source !== ui.source) return;
  renderMarkers();
  if (ui.live) {
    setConnection("run over");
    flushLive();
    return;
  }
  setConnection("replay");
  if (ui.pos !== 0 || ui.playing) { render(); return; } // the viewer already moved while the map loaded
  const start = initialPosition();
  if (start !== null) seek(start);
  else if (params.get("autoplay") !== "0") playAfterMap();
  else seek(0);
}

function flushLive() {
  clearTimeout(ui.renderTimer);
  ui.renderTimer = null;
  if (ui.following) ui.pos = ui.events.length;
  const now = performance.now();
  if (now - ui.markersAt > LIVE_MARKERS_MS) {
    ui.markersAt = now;
    renderMarkers();
  }
  render();
}

function onMessage(message) {
  let event;
  try { [event] = parseJsonl(String(message.data)); }
  catch (error) { showError(`Dropped a malformed event: ${error.message}`); return; }
  if (!event || typeof event.type !== "string") { showError("Dropped a malformed event."); return; }
  if (event.type === "run_started") loadScenarioMap(event.payload?.scenario);
  const before = ui.events;
  const last = before.at(-1);
  // Events nearly always arrive in order, so appending avoids re-sorting the whole log every time.
  const inOrder = Number(event.seq) > Number(last?.seq) || (!last && Number.isFinite(Number(event.seq)));
  ui.events = inOrder ? [...before, event] : orderEvents([...before, event]);
  const appended = ui.events.length === before.length + 1 && ui.events.at(-1) === event;
  if (!appended) {
    ui.stateAt = 0;
    state = replay([], 0);
  }
  if (ui.live && ui.renderTimer === null) ui.renderTimer = setTimeout(flushLive, LIVE_RENDER_MS);
}

function attach(source) {
  ui.source?.close();
  stop();
  clearTimeout(ui.renderTimer);
  clearError();
  Object.assign(ui, {
    map: null, mapFor: null, mapLoading: Promise.resolve(), source, events: [], pos: 0, stateAt: 0,
    live: source.live, following: source.live, rewinding: false, selection: null, renderTimer: null,
    streamKey: null, decisionKey: null,
  });
  state = replay([], 0);
  graph.manualView = false;
  graph.expanded = new Set();
  graph.view = null;
  renderTranscriptPanel([]);
  setReport(false);
  setConnection(source.live ? "connecting" : "loading");
  const sourceName = params.get("source") ?? (params.has("run") ? "" : DEFAULT_SOURCE);
  ui.sourceNote = source.live ? "" : sourceName === DEFAULT_SOURCE ? "Demo fixture" : "Recorded run";
  source.addEventListener("open", () => { if (source.live) { setConnection("live"); clearError(); } });
  source.addEventListener("reconnecting", () => setConnection("reconnecting"));
  source.addEventListener("message", onMessage);
  source.addEventListener("end", onEnd);
  source.addEventListener("error", (event) => showError(`Event source failed: ${event.message}`));
  renderMarkers();
  render();
  source.start();
}

function selectRun(run) {
  const url = new URL(location.href);
  url.searchParams.set("run", run.id);
  history.replaceState(null, "", url);
  attach(run.status === "running" ? new WebSocketSource(run.id) : new HistorySource(run.id));
  loadScenarioMap(run.scenario);
  loadTranscript(run.id);
}

async function loadTranscript(runId) {
  try { renderTranscriptPanel(await fetchTranscript(runId)); }
  catch (error) { console.info(`No transcript for ${runId}: ${error.message}`); renderTranscriptPanel([]); }
}

async function apiConfig() {
  if (params.has("source")) return null;
  try { return await fetchConfig(); }
  catch (error) { console.info(`No API here, showing the sample run (${error.message})`); return null; }
}

async function main() {
  graph = new Atlas($("cy"), select);
  installPressRescue();
  bindControls();
  bindStream();
  setStreamFilter(ui.streamFilter);
  renderTranscriptPanel([]);
  render();
  const config = await apiConfig();
  if (config === null) {
    attach(createSource(params.get("source") ?? DEFAULT_SOURCE));
    return;
  }
  const controls = new RunControls({ config, wanted: params.get("run"), onSelect: selectRun, showError, clearError });
  await controls.start();
}

main();
