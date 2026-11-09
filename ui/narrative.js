// The run told as a story: the events a viewer should follow, in order, each saying what happened
// and what to focus. Routine traffic (steps, allowed calls, budget ticks) stays in the full log.
import { displayName, hostOf, zoneTitle } from "./board.js";
import { whyDispatched } from "./provenance.js";
import { initialState, reduce } from "./state.js";

const TOLD_FINDINGS = new Set(["weakness", "credential"]);

function clock(startedAt, occurredAt) {
  if (!startedAt || !occurredAt) return "00:00";
  const seconds = Math.max(0, Math.round((Date.parse(occurredAt) - Date.parse(startedAt)) / 1000));
  return `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

const discoveryText = (count, label, zone) => {
  const where = zone ? ` in ${zoneTitle(zone)}` : "";
  return count === 1 ? `${label} discovered${where}` : `${count} hosts discovered${where}`;
};

// Runs of the same thing read as one line that counts them. A run is told as it stood at the playhead.
const REPEATS = {
  validate: (count, first) => (count === 1 ? first : `${count} validators started on reported chains`),
  chainReported: (count, first) => (count === 1 ? first : `${count} chains reported`),
  chainRejected: (count, first) => (count === 1 ? first : `${count} chains rejected at validation`),
};

function repeatKey(event, before) {
  if (event.type === "task_claimed" && event.payload?.task_type === "validate" && !(event.payload?.attempt > 1)) return "validate";
  if (event.type === "chain_proposed" && !before.chains[event.payload?.chain_id]) return "chainReported";
  if (event.type === "chain_rejected") return "chainRejected";
  return null;
}

function dispatchText(state, code, task, payload) {
  if (payload.attempt > 1) return `${code} reassigned, attempt ${payload.attempt}`;
  if (payload.task_type === "chain_search") return `${code} started searching for a chain`;
  if (payload.task_type === "validate") return `${code} started validating a chain`;
  return task?.subject ? `${code} dispatched to ${subjectName(state, task.subject)}` : `${code} dispatched`;
}

// The readable name for a task's subject: a known host's friendly map label, a known zone's title,
// or the raw subject unchanged (no invented name for an unknown target).
function subjectName(state, subject) {
  const named = displayName(state, subject);
  if (named !== subject) return named;
  if (state?.map?.zones?.some((zone) => zone.name === subject)) return zoneTitle(subject);
  return subject;
}

function describe(event, before, after) {
  const p = event.payload ?? {};
  const code = (id) => after.tasks[id]?.agentCode ?? before.tasks[id]?.agentCode ?? "An agent";
  const agent = p.task_id ? { kind: "agent", id: p.task_id } : null;
  switch (event.type) {
    case "run_started": return { kind: "run", text: "Run started" };
    case "run_finished": return { kind: "run", text: `Run ${p.status ?? "finished"}, ${p.chains_found ?? 0} of ${p.chains_total ?? 0} chains validated` };
    case "task_claimed": {
      const parent = whyDispatched(after, p.task_id)?.parentCode;
      const subject = before.tasks[p.task_id]?.subject;
      const place = p.task_type === "validate" || p.task_type === "chain_search" ? null : subject;
      return {
        kind: "dispatch", text: dispatchText(after, code(p.task_id), before.tasks[p.task_id], p), selection: agent,
        title: p.attempt > 1 ? `Reassigned ${code(p.task_id)}` : `Dispatched ${code(p.task_id)}`,
        detail: [place ?? (p.task_type === "validate" ? "Validate a reported chain" : p.task_type === "chain_search" ? "Search for a chain" : null), parent ? `queued by ${parent}` : null].filter(Boolean).join(", "),
      };
    }
    case "task_completed": {
      const parts = [p.new_findings ? `${p.new_findings} finding${p.new_findings === 1 ? "" : "s"}` : null, p.new_tasks ? `queued ${p.new_tasks} task${p.new_tasks === 1 ? "" : "s"}` : null].filter(Boolean);
      return {
        kind: "done", text: p.new_findings ? `${code(p.task_id)} finished with ${p.new_findings} new finding${p.new_findings === 1 ? "" : "s"}` : `${code(p.task_id)} finished`, selection: agent,
        title: `${code(p.task_id)} finished`, detail: parts.join(", "), productive: parts.length > 0,
      };
    }
    case "task_returned": return { kind: "failed", text: `${code(p.task_id)} returned to the queue: ${p.reason ?? "no reason recorded"}`, selection: agent };
    case "task_dead": return { kind: "failed", text: `${code(p.task_id)} failed: ${p.reason ?? "no reason recorded"}`, selection: agent };
    case "worker_stopped":
      // A worker winding down because the run itself finished is routine, not a failure -- the
      // run_finished line already reports the outcome, so normal completion stays out of the story.
      // Only an unexpected stop (a kill or a crash) is worth a line.
      return p.reason === "run_completed" ? null : { kind: "failed", text: `A worker stopped: ${p.reason ?? "no reason recorded"}` };
    case "chaos_injected": return { kind: "failed", text: `Chaos injected: ${p.kind ?? "unknown"}` };
    case "supervisor_decision":
      return p.decision === "deny" ? { kind: "blocked", text: `${code(p.task_id)} blocked from ${p.target ?? "an unrecorded target"}`, selection: agent, title: `Blocked ${code(p.task_id)}`, detail: `${p.tool ?? "tool"} on ${p.target ?? "an unrecorded target"}` } : null;
    case "finding_recorded":
      return TOLD_FINDINGS.has(p.kind) ? { kind: "finding", text: p.title ?? "Finding recorded", selection: { kind: "finding", id: p.finding_id } } : null;
    case "chain_proposed":
      if (before.chains[p.chain_id]) return null; // every later search proposes it again
      return {
        kind: "chain",
        text: p.source === "reconstruction-v1"
          ? `Reconstructed a ${p.hops?.length ?? 0}-step attack path from what actually executed`
          : `An agent proposed a ${p.hops?.length ?? 0}-step chain`,
        selection: { kind: "chain", id: p.chain_id },
      };
    case "chain_validated": return { kind: "validated", text: "Attack path independently validated — replayed from the start and reached the objective", selection: { kind: "chain", id: p.chain_id } };
    case "chain_rejected": return { kind: "chain", text: "Chain rejected at validation", selection: { kind: "chain", id: p.chain_id }, detail: p.reason ?? "" };
    default: return null;
  }
}

function isHostDiscovery(event, before) {
  return event.type === "node_upserted" && event.payload?.kind === "host" && !before.nodes[event.payload.node_id];
}

const asPart = (index, at, selection) => ({ index, at, selection: selection ?? null });

function extend(item, part, text) {
  return { ...item, parts: [...item.parts, part], index: part.index, at: part.at, selection: part.selection, text };
}

// Builds the story one event at a time, so a live run costs one reducer step per event rather than
// a replay of the whole log on every update.
export function createNarrator(map = null) {
  const story = [];
  // Seed the safe scenario map so a subject can be told by its friendly name; it rides through the
  // reducer untouched (the reducer never sets ``map``). Without a map, subjects read as their raw id.
  let state = map ? { ...initialState(), map } : initialState();
  let index = 0;
  const append = (event) => {
    const before = state;
    const position = index;
    index += 1;
    state = reduce(state, event);
    const at = clock(state.startedAt, event.occurred_at);
    const last = story.at(-1);
    if (isHostDiscovery(event, before)) {
      const { zone = null, label, node_id: id } = event.payload;
      const selection = { kind: "node", id: hostOf(state, id) };
      const part = asPart(position, at, selection);
      if (last?.kind === "discovery" && last.zone === zone) {
        story[story.length - 1] = extend(last, part, discoveryText(last.parts.length + 1, last.label, zone));
      } else {
        story.push({ kind: "discovery", zone, label, parts: [part], index: position, at, selection, text: discoveryText(1, label, zone) });
      }
      return;
    }
    const told = describe(event, before, state);
    if (!told) return;
    const repeat = repeatKey(event, before);
    if (repeat && last?.repeat === repeat) {
      story[story.length - 1] = extend(last, asPart(position, at, told.selection), REPEATS[repeat](last.parts.length + 1, last.firstText));
      return;
    }
    story.push({
      index: position, at, selection: null, ...told,
      ...(repeat ? { repeat, firstText: told.text, parts: [asPart(position, at, told.selection)] } : {}),
    });
  };
  return { append, story: () => story };
}

export function buildNarrative(events) {
  const narrator = createNarrator();
  events.forEach(narrator.append);
  return narrator.story();
}

// The last `limit` story lines at this playhead. A line that counts a run of events reads exactly
// as it stood at that moment: its count, its clock and what clicking it focuses.
export function storyAt(story, position, limit) {
  const visible = [];
  for (const item of story) {
    const parts = item.parts;
    if ((parts?.[0].index ?? item.index) >= position) break;
    if (!parts || item.index < position) { visible.push(item); continue; }
    const seen = parts.filter((part) => part.index < position);
    const latest = seen.at(-1);
    const text = item.repeat ? REPEATS[item.repeat](seen.length, item.firstText) : discoveryText(seen.length, item.label, item.zone);
    visible.push({ ...item, index: latest.index, at: latest.at, selection: latest.selection, text });
  }
  return visible.slice(-limit);
}
