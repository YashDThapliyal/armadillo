// ArmaDillo: one event log, one reducer, one investigation model. Both panels read the model at the
// playhead, so seeking re-derives the screen from events rather than replaying animations.
import { parseScenarioMap, scenarioMapUrl } from "./board.js";
import { renderBriefing } from "./briefing_view.js";
import { EvidenceView } from "./evidence_view.js";
import { renderAgentInspector, renderCardInspector, renderHostInspector, hostName } from "./inspectors.js";
import { buildIndex, capabilityLabel } from "./investigation_index.js";
import { investigationAt, relatedTo } from "./investigation.js";
import { layoutEvidence, layoutNetwork } from "./layouts.js";
import { briefingFor } from "./narration.js";
import { NetworkView } from "./network_view.js";
import { captionAt, clockAt, directedPace, displayHost, isSafeSource } from "./playback.js";
import { createSource, HistorySource, WebSocketSource } from "./sources.js";
import { orderEvents, parseJsonl, reduce, replay } from "./state.js";

const DEFAULT_SOURCE = "fixtures/asterpoint-v2-primary.jsonl";
const FETCH_TIMEOUT_MS = 5000;
const ARRIVAL_MS = 1500;
const CLIMAX_MS = 2200;
const BRIEFING_DELAY_MS = 3600;
const BASE_TRAVEL_MS = 760;
const BASE_SWEEP_MS = 1500;
const WORK_MOTION_RATE = 4;
const LIVE_RENDER_MS = 120;
const INSPECTOR_MARGIN = 28;
const PLAY_GLYPH = "M4 2.500v11l9-5.500Z";
const PAUSE_GLYPH = "M4 2.500h3v11H4zM9 2.500h3v11H9z";

const $ = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);

const ui = {
  events: [], pos: 0, speed: Number(params.get("speed")) || 1, playing: false, timer: null, live: false, ended: false,
  provenance: null, cachedBriefing: null, rawMap: null, map: null, index: null, pace: { delays: [], modes: [] }, paceMode: "observe",
  selection: null, tab: "evidence", tabChosen: false, expanded: new Set(), briefingKey: null,
  arrivals: new Map(), seenCards: new Set(), seenEdges: new Set(), wasValidated: false,
  climaxTimer: null, briefingTimer: null, liveTimer: null, sizes: null, supportLoaded: false, liveShape: null,
};
let state = replay([], 0);
let stateAt = 0;
let model = null;
const network = new NetworkView($("network"), select);
const evidence = new EvidenceView($("evidence"), select);

function showError(message) {
  $("error").textContent = message;
  $("error").hidden = false;
}

async function fetchJson(url) {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    return response.ok ? await response.json() : null;
  } catch (error) {
    console.info(`Optional file ${url} was not loaded: ${error.message}`);
    return null;
  }
}

// A run with no published map still gets a stable board, built only from what its events recorded.
function mapFromEvents(events) {
  const started = events.find((event) => event.type === "run_started")?.payload ?? {};
  const hosts = new Map();
  events.forEach((event) => {
    if (event.type === "node_upserted" && event.payload?.kind === "host" && event.payload?.zone) {
      hosts.set(event.payload.label, { id: event.payload.label, display: null, hostname: null, zone: event.payload.zone, inScope: true });
    }
  });
  const inScope = started.zones ?? [...new Set([...hosts.values()].map((host) => host.zone))];
  return {
    name: started.scenario ?? "run",
    objective: null,
    zones: [
      ...inScope.map((name) => ({ name, display: null, inScope: true })),
      ...(started.out_of_scope_zones ?? []).map((name) => ({ name, display: null, inScope: false })),
    ],
    hosts: [...hosts.values()],
  };
}

function rebuildIndex() {
  ui.map = ui.rawMap ?? mapFromEvents(ui.events);
  ui.index = buildIndex(ui.events, ui.provenance, ui.map);
  ui.pace = directedPace(ui.events, ui.index);
  state = replay(ui.events, ui.pos);
  stateAt = ui.pos;
}

function stateFor(pos) {
  if (pos < stateAt) state = replay(ui.events, pos);
  else for (let cursor = stateAt; cursor < pos; cursor += 1) state = reduce(state, ui.events[cursor]);
  stateAt = pos;
  return state;
}

function buildPanels() {
  if (!ui.index) return;
  const left = $("network").getBoundingClientRect();
  const right = $("evidence").getBoundingClientRect();
  if (!left.width || !right.width) return;
  network.build(ui.map, layoutNetwork(ui.map, { width: left.width, height: left.height }));
  evidence.build(ui.map, layoutEvidence(ui.index.cards, ui.index.edges, { width: right.width, height: right.height - 8 }), right.width, ui.index.edges);
  ui.sizes = { left: left.width, right: right.width };
}

function select(selection) {
  ui.selection = selection;
  render();
}

function markArrivals(animate) {
  const now = performance.now();
  [...ui.arrivals.entries()].filter(([, expiry]) => expiry < now).forEach(([id]) => ui.arrivals.delete(id));
  const note = (items, seen) => items.forEach((item) => {
    if (!seen.has(item.id) && animate) ui.arrivals.set(item.id, now + ARRIVAL_MS);
  });
  note(model.cards, ui.seenCards);
  note(model.edges, ui.seenEdges);
  ui.seenCards = new Set(model.cards.map((card) => card.id));
  ui.seenEdges = new Set(model.edges.map((edge) => edge.id));
}

// The inspector takes whichever end of the panel leaves the selected card in view.
function placeCardInspector(inspector, cardId) {
  const box = evidence.boxOf(cardId);
  const canvas = $("evidence");
  if (!box) return;
  const cardBottom = box.y + box.h - canvas.scrollTop;
  inspector.classList.toggle("at-top", cardBottom + inspector.offsetHeight + INSPECTOR_MARGIN > canvas.clientHeight);
}

function renderInspectors() {
  const left = $("host-inspector");
  const right = $("evidence-inspector");
  const selection = ui.selection;
  const ctx = { model, state, map: ui.map, select };
  const card = selection?.kind === "card" ? model.cards.find((item) => item.id === selection.id) : null;
  const host = selection?.kind === "host" ? model.hosts.find((item) => item.id === selection.id) : null;
  const agent = selection?.kind === "agent" ? model.agents.find((item) => item.id === selection.id) : null;
  right.hidden = !card || ui.tab !== "evidence";
  left.hidden = !host && !agent;
  if (card) {
    const expanded = right.querySelector("details")?.open && right.dataset.card === card.id;
    right.dataset.card = card.id;
    renderCardInspector(right, card, ctx);
    if (expanded) right.querySelector("details").open = true;
    placeCardInspector(right, card.id);
  }
  if (host) renderHostInspector(left, host, ctx);
  if (agent) renderAgentInspector(left, agent, ctx);
}

function renderHeads() {
  const objective = ui.map?.objective;
  const objectiveHost = objective ? ui.map.hosts.find((host) => host.id === objective.host) : null;
  $("objective").textContent = objective
    ? `Objective: ${capabilityLabel(objective.capability).toLowerCase()} on ${objectiveHost ? displayHost(objectiveHost) : objective.host}`
    : "";
  const caption = ui.index ? captionAt(ui.events, state, ui.map, ui.index, ui.pos) : null;
  $("caption").textContent = caption?.text ?? "Ready to replay the recorded run.";
  $("caption").dataset.kind = caption?.kind ?? "idle";
  const status = model.chain.status;
  $("verdict").hidden = status !== "validated" && status !== "rejected";
  $("verdict").dataset.status = status;
  $("verdict-text").textContent = status === "validated" ? "ATTACK CHAIN VALIDATED" : "CHAIN REJECTED";
  $("headline").textContent = model.headline.text;
  $("headline").dataset.tone = model.headline.tone;
}

function renderTabs(validated) {
  $("evidence-tabs").hidden = !validated;
  const showBriefing = validated && ui.tab === "briefing";
  $("tab-evidence").setAttribute("aria-selected", String(!showBriefing));
  $("tab-briefing").setAttribute("aria-selected", String(showBriefing));
  $("evidence-view").hidden = showBriefing;
  $("briefing").hidden = !showBriefing;
  if (!showBriefing) { ui.briefingKey = null; return; }
  const key = JSON.stringify([ui.pos >= ui.index.chain.validatedPos, [...ui.expanded]]);
  if (key === ui.briefingKey) return;
  ui.briefingKey = key;
  const briefing = briefingFor(model, ui.cachedBriefing, (id) => hostName(ui.map, id));
  renderBriefing($("briefing"), briefing, {
    model, state, map: ui.map, expanded: ui.expanded,
    onToggle: (index) => {
      ui.expanded = ui.expanded.has(index) ? new Set([...ui.expanded].filter((item) => item !== index)) : new Set([...ui.expanded, index]);
      render();
    },
  });
}

function renderControls() {
  const max = ui.events.length;
  $("scrubber").max = String(max);
  $("scrubber").value = String(ui.pos);
  $("clock").textContent = `${clockAt(ui.events, ui.pos)} / ${clockAt(ui.events, max)}`;
  document.body.classList.toggle("paused", !ui.playing);
  $("play-glyph").setAttribute("d", ui.playing ? PAUSE_GLYPH : PLAY_GLYPH);
  $("play").setAttribute("aria-label", ui.playing ? "Pause" : "Play");
  document.querySelectorAll(".speed").forEach((button) => {
    button.setAttribute("aria-pressed", String(Number(button.dataset.speed) === ui.speed));
  });
  document.querySelectorAll(".tick").forEach((tick) => {
    tick.classList.toggle("passed", Number(tick.dataset.at) <= ui.pos);
  });
}

function renderMilestones() {
  const root = $("milestones");
  root.replaceChildren();
  const total = Math.max(1, ui.events.length);
  (ui.index?.milestones ?? []).forEach((item) => {
    const tick = document.createElement("button");
    tick.type = "button";
    tick.className = `tick ${item.id}`;
    tick.dataset.at = String(item.at);
    tick.dataset.label = item.label;
    tick.setAttribute("aria-label", `Jump to: ${item.label}`);
    tick.style.left = `${(item.at / total) * 100}%`;
    tick.addEventListener("click", () => { pause(); seek(item.at); });
    root.append(tick);
  });
}

function syncClimax(validated, animate) {
  if (validated && !ui.wasValidated && animate) {
    document.body.classList.add("climax");
    clearTimeout(ui.climaxTimer);
    ui.climaxTimer = setTimeout(() => document.body.classList.remove("climax"), CLIMAX_MS);
  }
  if (!validated) {
    document.body.classList.remove("climax");
    clearTimeout(ui.briefingTimer);
    ui.tab = "evidence";
    ui.tabChosen = false;
    ui.expanded = new Set();
  }
  ui.wasValidated = validated;
}

function render({ animate = false } = {}) {
  if (!ui.index) return;
  stateFor(ui.pos);
  model = investigationAt(ui.index, state, ui.pos);
  clearStaleSelection();
  markArrivals(animate);
  const related = relatedTo(ui.selection, model);
  const validated = model.chain.status === "validated";
  syncClimax(validated, animate);
  network.update(model, related, ui.arrivals);
  evidence.update(model, related, ui.arrivals);
  renderHeads();
  renderTabs(validated);
  renderInspectors();
  renderControls();
}

function clearStaleSelection() {
  if (!ui.selection) return;
  const known = { card: model?.cards, host: model?.hosts, agent: model?.agents }[ui.selection.kind];
  if (!known?.some((item) => item.id === ui.selection.id)) ui.selection = null;
}

// A jump shows where things stand; only playback shows things moving.
function seek(position) {
  document.body.classList.add("seeking");
  ui.pos = Math.max(0, Math.min(position, ui.events.length));
  ui.arrivals.clear();
  render();
  requestAnimationFrame(() => requestAnimationFrame(() => document.body.classList.remove("seeking")));
}

function maybeOpenBriefing() {
  if (ui.tabChosen || model?.chain.status !== "validated") return;
  clearTimeout(ui.briefingTimer);
  ui.briefingTimer = setTimeout(() => {
    if (!ui.tabChosen && model?.chain.status === "validated") setTab("briefing", false);
  }, BRIEFING_DELAY_MS);
}

function tick() {
  if (ui.pos >= ui.events.length) { pause(); maybeOpenBriefing(); return; }
  const delay = (ui.pace.delays[ui.pos] ?? 60) / ui.speed;
  const mode = ui.pace.modes[ui.pos] ?? "observe";
  if (mode !== ui.paceMode) { ui.paceMode = mode; applySpeed(); }
  ui.pos += 1;
  render({ animate: true });
  ui.timer = setTimeout(tick, ui.pos >= ui.events.length ? 0 : delay);
}

function play() {
  if (ui.playing || !ui.events.length) return;
  if (ui.pos >= ui.events.length) seek(0);
  ui.playing = true;
  applySpeed();
  clearTimeout(ui.timer);
  tick();
  renderControls();
}

function pause() {
  ui.playing = false;
  clearTimeout(ui.timer);
  ui.timer = null;
  renderControls();
}

function applySpeed() {
  const root = document.documentElement.style;
  // Motion keeps up with the pacing, so an agent's flight never outlasts a fast stretch.
  const rate = ui.speed * (ui.paceMode === "work" ? WORK_MOTION_RATE : 1);
  root.setProperty("--travel", `${BASE_TRAVEL_MS / rate}ms`);
  root.setProperty("--sweep-time", `${BASE_SWEEP_MS / rate}ms`);
}

function setSpeed(speed) {
  ui.speed = speed;
  applySpeed();
  renderControls();
}

function setTab(tab, chosen = true) {
  ui.tab = tab;
  ui.tabChosen = ui.tabChosen || chosen;
  render();
  // A resize while the graph was hidden could not measure it, so catch up now that it can be seen.
  const width = $("evidence").getBoundingClientRect().width;
  if (tab === "evidence" && width && width !== ui.sizes?.right) {
    buildPanels();
    render();
  }
}

function stepMilestone(direction) {
  const list = ui.index?.milestones ?? [];
  const target = direction > 0 ? list.find((item) => item.at > ui.pos) : list.filter((item) => item.at < ui.pos).at(-1);
  pause();
  seek(target?.at ?? (direction > 0 ? ui.events.length : 0));
}

function bindControls() {
  $("play").addEventListener("click", () => (ui.playing ? pause() : play()));
  $("restart").addEventListener("click", () => { pause(); ui.selection = null; seek(0); });
  $("scrubber").addEventListener("input", (event) => { const target = Number(event.target.value); pause(); seek(target); });
  document.querySelectorAll(".speed").forEach((button) => button.addEventListener("click", () => setSpeed(Number(button.dataset.speed))));
  $("tab-evidence").addEventListener("click", () => setTab("evidence"));
  $("tab-briefing").addEventListener("click", () => setTab("briefing"));
  [$("network"), $("evidence")].forEach((root) => root.addEventListener("click", (event) => {
    if (!event.target.closest(".host, .agent, .card, .edge-label") && ui.selection) select(null);
  }));
  window.addEventListener("keydown", (event) => {
    const editing = ["INPUT", "SELECT", "TEXTAREA"].includes(document.activeElement?.tagName);
    if (event.key === "Escape" && ui.selection) select(null);
    if (event.code === "Space" && !editing && document.activeElement?.tagName !== "BUTTON") {
      event.preventDefault();
      if (ui.playing) pause(); else play();
    }
    if (event.key === "]") stepMilestone(1);
    if (event.key === "[") stepMilestone(-1);
  });
  new ResizeObserver(() => {
    const width = $("network").getBoundingClientRect().width;
    const right = $("evidence").getBoundingClientRect().width;
    if (!ui.index || !width || !right || (ui.sizes?.left === width && ui.sizes?.right === right)) return;
    buildPanels();
    document.body.classList.add("seeking");
    render();
    requestAnimationFrame(() => document.body.classList.remove("seeking"));
  }).observe(document.body);
}

function initialPosition() {
  const at = params.get("at");
  if (at === null) return 0;
  if (at === "end") return ui.events.length;
  const milestone = ui.index.milestones.find((item) => item.id === at);
  if (milestone) return milestone.at;
  const position = Number(at);
  return Number.isInteger(position) ? position : 0;
}

function applyDeepLink() {
  const raw = params.get("select");
  if (raw?.includes(":")) {
    const kind = raw.slice(0, raw.indexOf(":"));
    if (["card", "host", "agent"].includes(kind)) ui.selection = { kind, id: raw.slice(raw.indexOf(":") + 1) };
  }
  if (params.get("tab") === "briefing") { ui.tab = "briefing"; ui.tabChosen = true; }
}

function sidecarUrl(source, suffix) {
  return source.replace(/\.jsonl$/, suffix);
}

async function loadSupport(sourceUrl) {
  const scenario = ui.events.find((event) => event.type === "run_started")?.payload?.scenario;
  const mapUrl = scenarioMapUrl(scenario);
  ui.supportLoaded = true;
  const [rawMap, provenance, cachedBriefing] = await Promise.all([
    mapUrl ? fetchJson(mapUrl) : null,
    sourceUrl ? fetchJson(sidecarUrl(sourceUrl, ".provenance.json")) : null,
    sourceUrl ? fetchJson(sidecarUrl(sourceUrl, ".briefing.json")) : null,
  ]);
  ui.rawMap = rawMap ? parseScenarioMap(rawMap) : null;
  ui.provenance = provenance;
  ui.cachedBriefing = cachedBriefing;
}

async function onReady(sourceUrl) {
  await loadSupport(sourceUrl);
  rebuildIndex();
  buildPanels();
  renderMilestones();
  applyDeepLink();
  seek(initialPosition());
  if (params.get("autoplay") === "1") play();
}

function collect(source, onEnd) {
  const buffer = [];
  source.addEventListener("message", (message) => {
    let event;
    try { [event] = parseJsonl(String(message.data)); } catch (error) { showError(`Skipped an unreadable event: ${error.message}`); return; }
    if (!event || typeof event.type !== "string") { showError("Skipped a malformed event."); return; }
    buffer.push(event);
    if (ui.live) scheduleLive(buffer);
  });
  source.addEventListener("error", (event) => showError(`The recorded run could not be loaded: ${event.message}. Check that the file exists and the page is served over HTTP.`));
  source.addEventListener("end", () => onEnd(buffer));
  return buffer;
}

// A live run reads through the same model and follows the tail. Its graph is still growing, so the
// panels are laid out again when its shape changes, which replay never needs.
function scheduleLive(buffer) {
  if (ui.liveTimer) return;
  ui.liveTimer = setTimeout(() => {
    ui.liveTimer = null;
    flushLive(buffer).catch((error) => showError(`The live run could not be drawn: ${error.message}`));
  }, LIVE_RENDER_MS);
}

async function flushLive(buffer) {
  ui.events = orderEvents([...buffer]);
  if (!ui.supportLoaded && ui.events.some((event) => event.type === "run_started")) await loadSupport(null);
  ui.pos = ui.events.length;
  rebuildIndex();
  const shape = JSON.stringify([ui.map.zones.length, ui.map.hosts.length, ui.index.cards.length, ui.index.edges.length]);
  if (shape !== ui.liveShape) {
    ui.liveShape = shape;
    buildPanels();
  }
  renderMilestones();
  render();
}

function start() {
  bindControls();
  const runId = params.get("run");
  const requested = params.get("source");
  if (requested && !isSafeSource(requested)) {
    showError("The source must be a .jsonl file in this app's folder.");
    return;
  }
  if (runId) {
    const live = params.get("live") === "1";
    const source = live ? new WebSocketSource(runId) : new HistorySource(runId);
    ui.live = live;
    collect(source, (events) => {
      ui.events = orderEvents(events);
      if (live) {
        // The run is over: draw its last state, stay on the tail, and stop following.
        flushLive(events).catch((error) => showError(`The live run could not be drawn: ${error.message}`));
        ui.live = false;
        return;
      }
      onReady(null);
    });
    source.start();
    return;
  }
  const url = requested ?? DEFAULT_SOURCE;
  const source = createSource(url);
  collect(source, (events) => { ui.events = orderEvents(events); onReady(url); });
  source.start();
}

start();
