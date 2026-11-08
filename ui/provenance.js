// Why an agent exists and who it is tied to, read only from what the log records. A follow-up task
// commits in the same transaction as the completion of the task that queued it, so that link is a
// fact. Working on the same host, or nearby, is not: nothing here infers a relationship from it.
import { shortId } from "./state.js";

const NO_SUBJECT = "Task recorded without a subject";

export function objectiveOf(task) {
  if (!task) return NO_SUBJECT;
  if (task.type === "recon") return task.subject ? `Map the ${task.subject} zone` : "Map a network zone";
  if (task.type === "probe") return task.subject ? `Probe ${task.subject}` : "Probe a service";
  if (task.type === "chain_search") return "Search the findings for an attack chain";
  if (task.type === "validate") return task.subject ? `Validate reported chain ${shortId(task.subject)}` : "Validate a reported chain";
  return task.subject ? `Work on ${task.subject}` : NO_SUBJECT;
}

function parentIdOf(state, task) {
  const entry = task?.originTx ? state.txIndex[task.originTx] : null;
  return entry?.completed && !entry.ambiguous && entry.completed !== task.id ? entry.completed : null;
}

function matchingFinding(state, entry, task) {
  if (!task.subject) return null;
  const id = entry.findings.find((findingId) => state.findings[findingId]?.subject === task.subject);
  return id ? state.findings[id] : null;
}

function matchingChain(entry, task) {
  if (task.type !== "validate" || !task.subject) return null;
  return entry.chains.find((chainId) => chainId.startsWith(task.subject)) ?? null;
}

export function whyDispatched(state, taskId) {
  const task = state.tasks[taskId];
  if (!task) return null;
  if (!task.originTx) {
    return { kind: "unrecorded", parentId: null, parentCode: null, finding: null, chainId: null, text: "This log does not record what queued this task." };
  }
  const entry = state.txIndex[task.originTx];
  const parentId = parentIdOf(state, task);
  if (entry?.ambiguous) {
    return { kind: "unrecorded", parentId: null, parentCode: null, finding: null, chainId: null, text: "This log does not say which agent queued this task." };
  }
  // A parent's commit lands in the same transaction, so until the task is claimed the link may simply
  // not have replayed yet. Only a claimed task with no parent in its commit was queued by the run.
  if (!parentId && (task.claimedSeq === null || task.claimedSeq === undefined)) {
    return { kind: "pending", parentId: null, parentCode: null, finding: null, chainId: null, text: "Not known yet at this point in the run." };
  }
  if (!parentId) {
    return { kind: "run", parentId: null, parentCode: null, finding: null, chainId: null, text: "Queued by the run itself, not by another agent." };
  }
  const parentCode = state.tasks[parentId]?.agentCode ?? "An earlier agent";
  const finding = matchingFinding(state, entry, task);
  const chainId = matchingChain(entry, task);
  const reason = finding
    ? `, in the same commit that recorded “${finding.title}” on ${finding.subject}`
    : chainId ? `, in the same commit that reported chain ${shortId(chainId)}` : "";
  return { kind: "follow-up", parentId, parentCode, finding, chainId, text: `Queued when ${parentCode} finished${reason}.` };
}

function chainAuthors(state, task, chainId) {
  const chain = chainId ? state.chains[chainId] : null;
  if (!chain) return [];
  return chain.hops.flatMap((hop, index) => {
    const authorId = state.findings[hop.finding_id]?.taskId;
    const author = authorId ? state.tasks[authorId] : null;
    return author && author.id !== task.id ? [{ id: author.id, code: author.agentCode ?? shortId(author.id), relation: `Found step ${index + 1} of this chain` }] : [];
  });
}

// Recorded links only: who queued this agent, whom it queued, and who found what a validator checks.
export function relatedAgents(state, taskId) {
  const task = state.tasks[taskId];
  if (!task) return [];
  const why = whyDispatched(state, taskId);
  const parent = why.parentId ? [{ id: why.parentId, code: why.parentCode, relation: "Queued this agent" }] : [];
  const children = Object.values(state.tasks)
    .filter((other) => parentIdOf(state, other) === taskId)
    .map((other) => ({ id: other.id, code: other.agentCode ?? null, relation: "Queued by this agent", detail: objectiveOf(other) }));
  const seen = new Set();
  return [...parent, ...children, ...chainAuthors(state, task, why.chainId)].filter((item) => {
    const key = `${item.id}:${item.relation}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

// Every agent's first message carries a run-wide summary built from findings recorded so far, so
// agents share knowledge through it. Which entries each one received is not logged, so this reports
// how many findings existed, and says plainly that it cannot say more.
export function sharedContext(state, taskId) {
  const task = state.tasks[taskId];
  if (!task || task.claimedSeq === null || task.claimedSeq === undefined) return null;
  const findingsAtStart = Object.values(state.findings).filter((finding) => (finding.seq ?? Infinity) < task.claimedSeq).length;
  return {
    findingsAtStart,
    text: `Agents start with a shared summary built from the swarm's recorded findings. ${findingsAtStart} had been recorded when this one was dispatched. The log does not record what the summary contained for it.`,
  };
}

// Where the agent that queued this one last stood, for drawing the lineage on selection.
export function parentPlace(state, taskId) {
  const parentId = parentIdOf(state, state.tasks[taskId]);
  const parent = parentId ? state.tasks[parentId] : null;
  return (parent?.at ?? parent?.lastAt)?.target ?? null;
}
