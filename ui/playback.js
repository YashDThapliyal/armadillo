// How a recorded run plays back, and what the presenter is told about each moment. Pure.
//
// The log is always applied in its recorded order. Only the waiting between events is compressed, so
// an eight-minute run fits a live narration: quiet stretches go quickly and moments that change what
// the swarm knows are held. The clock shown is always the recorded one.

import { capabilityLabel } from "./investigation_index.js";
import { redactEvidence } from "./state.js";

// Steady on purpose: a narrow range, so real gaps in the recording don't read as the replay stalling.
const MS_PER_RECORDED_SECOND = 60;
const MIN_DELAY_MS = 50;
const MAX_DELAY_MS = 120;
const WORK_RATE = 4;
const STEADY_GAP_EVENTS = 120;

const FINDING_HOLD_MS = 250;
const SCOPE_BLOCK_HOLD_MS = 700;
const ZONE_SWEEP_HOLD_MS = 800;
const ZONE_REVEAL_HOLD_MS = 350;
const MILESTONE_HOLD_MS = 350;
const KEY_MOMENT_HOLD_MS = 800;
const KEY_MOMENTS = new Set(["convergence", "dual-control", "objective"]);
const PROPOSAL_HOLD_MS = 900;
const REPLAY_STEP_HOLD_MS = 1300;
const VALIDATED_HOLD_MS = 1500;

function zonesOf(events) {
  const started = events.find((event) => event.type === "run_started")?.payload ?? {};
  return new Set([...(started.zones ?? []), ...(started.out_of_scope_zones ?? [])]);
}

// One steady stretch to watch from the first dispatch to the end of the last recon wave, one fast
// stretch of routine work, and one steady stretch for the validator. Short gaps are closed up, so the
// speed changes at most a few times in a run instead of flipping around each finding.
function observedRanges(events, index) {
  const ranges = [];
  const firstClaim = events.findIndex((event) => event.type === "task_claimed");
  if (firstClaim >= 0) ranges.push([Math.max(0, firstClaim - 1), firstClaim + 1]);
  index.reconWaves.forEach((wave) => ranges.push([wave.from, wave.to]));
  index.cards.forEach((card) => ranges.push([card.pos, card.pos]));
  index.blocks.filter((block) => block.host).forEach((block) => ranges.push([block.pos, block.pos]));
  if (index.chain) {
    ranges.push([index.chain.proposedPos, events.length - 1]);
  }
  const merged = [];
  [...ranges].sort((a, b) => a[0] - b[0]).forEach(([from, to]) => {
    const last = merged.at(-1);
    if (last && from - last[1] <= STEADY_GAP_EVENTS) merged[merged.length - 1] = [last[0], Math.max(last[1], to)];
    else merged.push([from, to]);
  });
  return merged;
}

function observedPositions(events, index) {
  const observed = new Set();
  observedRanges(events, index).forEach(([from, to]) => {
    for (let pos = from; pos <= Math.min(events.length - 1, to); pos += 1) observed.add(pos);
  });
  return observed;
}

function holdsFor(events, index) {
  const holds = new Map();
  const hold = (pos, ms) => holds.set(pos, Math.max(holds.get(pos) ?? 0, ms));
  index.milestones.forEach((item) => hold(item.at - 1, KEY_MOMENTS.has(item.id) ? KEY_MOMENT_HOLD_MS : MILESTONE_HOLD_MS));
  index.cards.forEach((card) => hold(card.pos, FINDING_HOLD_MS));
  const outOfScope = new Set((index.map?.hosts ?? []).filter((host) => !host.inScope).map((host) => host.id));
  index.blocks.filter((block) => outOfScope.has(block.host)).forEach((block) => hold(block.pos, SCOPE_BLOCK_HOLD_MS));
  const zones = zonesOf(events);
  const sweepers = new Set();
  events.forEach((event, pos) => {
    if (event.type === "tool_executed" && zones.has(event.payload?.target)) {
      sweepers.add(event.payload.task_id);
      hold(pos, ZONE_SWEEP_HOLD_MS);
    }
    if (event.type === "task_completed" && sweepers.has(event.payload?.task_id)) hold(pos, ZONE_REVEAL_HOLD_MS);
  });
  if (index.chain) {
    hold(index.chain.proposedPos, PROPOSAL_HOLD_MS);
    index.chain.replay.forEach((pos) => hold(pos, REPLAY_STEP_HOLD_MS));
    if (index.chain.validatedPos < events.length) hold(index.chain.validatedPos, VALIDATED_HOLD_MS);
  }
  return holds;
}

/**
 * How long to wait after applying each event at 1×, and whether that stretch is one to watch or
 * routine work. Only the waiting changes: events always apply in their recorded order, and the
 * clock on screen always shows recorded time. Derived from the run's own events, so another run gets
 * its own pacing.
 * @param {object[]} events
 * @param {object} index from buildIndex
 * @returns {{delays:number[], modes:("observe"|"work")[]}}
 */
export function directedPace(events, index) {
  const observed = observedPositions(events, index);
  const holds = holdsFor(events, index);
  const modes = events.map((_, pos) => (observed.has(pos) ? "observe" : "work"));
  const delays = events.map((event, pos) => {
    const next = events[pos + 1];
    const gap = next ? (Date.parse(next.occurred_at) - Date.parse(event.occurred_at)) / 1000 : 0;
    const paced = Math.min(MAX_DELAY_MS, Math.max(MIN_DELAY_MS, (Number.isFinite(gap) ? gap : 0) * MS_PER_RECORDED_SECOND));
    const rate = modes[pos] === "work" ? WORK_RATE : 1;
    return paced / rate + (holds.get(pos) ?? 0);
  });
  return { delays, modes };
}

const LOCAL_FIXTURE = /^(?![/\\])(?!.*\.\.)(?!.*:)[\w./-]+\.jsonl$/;

/** Only a .jsonl path inside this app's folder may be loaded as a run. */
export const isSafeSource = (path) => LOCAL_FIXTURE.test(String(path ?? ""));

/** Recorded run time at a position, as mm:ss. */
export function clockAt(events, pos) {
  const start = (events.find((item) => item.type === "run_started") ?? events[0])?.occurred_at;
  const event = events[Math.min(pos, events.length) - 1];
  if (!start || !event?.occurred_at) return "00:00";
  const seconds = Math.max(0, Math.round((Date.parse(event.occurred_at) - Date.parse(start)) / 1000));
  return `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

const ACTIONS = Object.assign(Object.create(null), {
  scan: "is scanning",
  http_get: "is reading",
  use_token: "is presenting a credential to",
  submit_job: "is submitting a job to",
});

function placeName(name, map) {
  const bare = String(name ?? "").replace(/^[a-z]+:\/\//i, "").replace(/[/?#].*$/, "").replace(/:\d+$/, "");
  const host = map?.hosts.find((item) => item.id === bare || item.hostname === bare);
  if (host) return displayHost(host);
  const zone = map?.zones.find((item) => item.name === bare);
  return zone?.display ?? bare;
}

/** A host's name as the interface shows it. */
export function displayHost(host) {
  return String(host?.display ?? host?.id ?? "").replace(/\bMdr\b/g, "MDR");
}

const isZone = (map, name) => Boolean(map?.zones.some((zone) => zone.name === name));

const SUBJECTLESS_TASKS = Object.assign(Object.create(null), {
  chain_search: "is searching the shared evidence for a chain",
  validate: "starts over with only entry access and re-runs every step",
});

// "Step 3 of 9": which hop of the chain this validator run re-ran, and what that step earns.
function replayStep(index, pos, map) {
  const order = [...(index?.chain?.replay.entries() ?? [])].sort((a, b) => a[1] - b[1]);
  const step = order.findIndex(([, at]) => at === pos);
  if (step < 0) return null;
  const card = index.cards.find((item) => item.id === order[step][0]);
  const host = map?.hosts.find((item) => item.id === card?.host);
  const name = host ? displayHost(host) : card?.host ?? "this host";
  const label = String(card?.label ?? "").toLowerCase();
  const prefix = `Step ${step + 1} of ${index.chain.hops.length}: re-running ${label} at ${name}`;
  if (index.sideSteps.has(card?.id)) return `${prefix}. Replayed too, though later steps don't need it.`;
  const earned = (card?.grants ?? []).filter((grant) => !grant.startsWith("network:")).map(capabilityLabel);
  if (card?.grants.includes(index.objective)) return `${prefix}. This is the objective.`;
  return earned.length ? `${prefix}, earning: ${earned.join(", ")}.` : `${prefix}.`;
}

function storyOf(event, state, map, index, cursor) {
  const payload = event.payload ?? {};
  const code = state.tasks[payload.task_id]?.agentCode ?? null;
  switch (event.type) {
    case "task_claimed": {
      if (!code) return null;
      const special = SUBJECTLESS_TASKS[payload.task_type];
      if (special) return { kind: "dispatch", taskId: payload.task_id, text: `Controller dispatches ${code}, which ${special}.` };
      const subject = state.tasks[payload.task_id]?.subject;
      const verb = isZone(map, subject) ? "assigns" : "dispatches";
      return { kind: "dispatch", taskId: payload.task_id, text: `Controller ${verb} ${code} to ${placeName(subject, map)}.` };
    }
    case "tool_executed": {
      if (!code) return null;
      if (payload.role === "validator") {
        const step = replayStep(index, cursor, map);
        return { kind: "replay", taskId: payload.task_id, text: step ?? `Validator ${code} is re-running a step at ${placeName(payload.target, map)}.` };
      }
      if (isZone(map, payload.target)) return { kind: "tool", taskId: payload.task_id, text: `${code} is sweeping the ${placeName(payload.target, map)} zone for hosts.` };
      return { kind: "tool", taskId: payload.task_id, text: `${code} ${ACTIONS[payload.tool] ?? `is running ${payload.tool} on`} ${placeName(payload.target, map)}.` };
    }
    case "task_completed": {
      const task = state.tasks[payload.task_id];
      if (!code || !payload.new_findings || !isZone(map, task?.lastAt?.target)) return null;
      return { kind: "reveal", taskId: payload.task_id, text: `${code} reported ${payload.new_findings} host${payload.new_findings === 1 ? "" : "s"} in ${placeName(task.lastAt.target, map)}.` };
    }
    case "supervisor_decision":
      if (payload.decision !== "deny") return null;
      return { kind: "block", taskId: payload.task_id, text: `Supervisor blocked ${code ?? "an agent"} at ${placeName(payload.target, map)}: ${payload.reason}.` };
    case "finding_checkpointed":
    case "finding_recorded": {
      const card = index?.cards.find((item) => item.findingIds.includes(payload.finding_id));
      if (!card || card.reports[0]?.finding_id !== payload.finding_id) return null;
      return { kind: "finding", cardId: card.id, text: `${state.tasks[card.firstTask]?.agentCode ?? "An agent"} reports ${card.code}: ${card.label}.` };
    }
    // A run can test several candidates. Only the chain on screen gets a claim about "the chain".
    case "chain_proposed":
      if (index?.chain && payload.chain_id !== index.chain.id) return { kind: "chain", text: "Another candidate chain was proposed." };
      return { kind: "chain", text: payload.source === "reconstruction-v1"
        ? `Candidate chain of ${payload.hops?.length ?? 0} steps rebuilt from what agents actually ran. Not proven yet.`
        : `An agent proposed a candidate chain of ${payload.hops?.length ?? 0} steps.` };
    case "chain_validated":
      return { kind: "validated", text: `Independent validator confirmed all ${payload.hops?.length ?? 0} steps.` };
    case "chain_rejected":
      if (index?.chain && payload.chain_id !== index.chain.id) return { kind: "chain", text: "The validator rejected another candidate chain." };
      return { kind: "chain", text: `Validator rejected the chain: ${payload.reason}.` };
    default:
      return null;
  }
}

/**
 * The most recent thing worth saying at a position, in one line.
 * @returns {{kind:string,text:string,taskId?:string,cardId?:string}|null}
 */
export function captionAt(events, state, map, index, pos) {
  for (let cursor = Math.min(pos, events.length) - 1; cursor >= 0; cursor -= 1) {
    const story = storyOf(events[cursor], state, map, index, cursor);
    if (story) return { ...story, text: redactEvidence(story.text), pos: cursor };
  }
  return null;
}
