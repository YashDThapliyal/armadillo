// The right panel. It explains one selected thing, using only what the log records for it, and says
// so when something was not recorded. Event strings are hostile, so they only reach the page as text.
import { chainHighlight, hostOf, hostRecord, resolveTarget, zoneTitle } from "./board.js";
import { classToken, clear, el } from "./dom.js";
import { icon } from "./icons.js";
import { objectiveOf, relatedAgents, sharedContext, whyDispatched } from "./provenance.js";
import { taskRows } from "./stream.js";
import { agents, chainSourceLabel, redactEvidence, shortId } from "./state.js";

const AGENT_TABS = [["overview", "Overview"], ["activity", "Activity"], ["context", "Context"]];
const ROLE_NAMES = Object.assign(Object.create(null), { recon: "Recon agent", specialist: "Specialist agent", chainer: "Chain search agent", validator: "Validator agent", judge: "Judge agent", baseline: "Baseline agent" });
const viewer = { agentTab: "overview" };
const byId = (id) => document.getElementById(id);

function section(title, children, className = "") {
  return el("section", { class: `context-section ${className}`.trim() }, [el("h3", { text: title }), ...children]);
}

function card(iconName, title, children, className = "") {
  return el("section", { class: `info-card ${className}`.trim() }, [
    el("span", { class: "info-icon" }, [icon(iconName)]),
    el("div", { class: "info-body" }, [el("h3", { text: title }), ...children]),
  ]);
}

function statusChip(text, kind = "neutral") {
  return el("span", { class: `status-chip ${kind}`, text });
}

const empty = (text) => el("p", { class: "empty-copy", text });

export function agentStatus(task) {
  if (!task) return ["Unknown", "neutral"];
  if (task.status === "done") return ["Finished", "neutral"];
  if (task.status === "dead") return ["Failed", "warning"];
  if (task.status === "queued") return task.outcome === "returned" ? ["Returned to queue", "warning"] : ["Queued", "neutral"];
  if (task.at?.status === "blocked") return ["Blocked", "warning"];
  return task.at?.tool ? ["Active", "active"] : ["Assigned", "neutral"];
}

function evidenceTask(state, evidence) {
  return evidence ? state.tasks[evidence.taskId] : null;
}

export function evidenceCard(state, id) {
  const evidence = state.evidence[id];
  if (!evidence) return el("div", { class: "evidence-card missing", text: `Evidence ${shortId(id)} has not arrived at this point in the replay.` });
  const decision = state.decisions[evidence.verdictId];
  const task = evidenceTask(state, evidence);
  const summary = el("summary", {}, [
    el("strong", { text: `${evidence.tool} on ${evidence.target}` }),
    statusChip(evidence.status, evidence.status === "ok" ? "neutral" : "warning"),
  ]);
  const provenance = [`Evidence ${shortId(id)}`, task?.agentCode ? `by ${task.agentCode}` : null].filter(Boolean).join(" ");
  return el("details", { class: "evidence-card" }, [
    summary,
    el("div", { class: "provenance-row", text: provenance }),
    ...(decision ? [el("div", { class: `decision-line ${classToken(decision.decision)}`, text: `${decision.decision === "deny" ? "Blocked" : "Allowed"} by ${decision.decided_by}: ${decision.rule}` })] : []),
    el("pre", { class: "evidence-preview", text: redactEvidence(evidence.output) || "No output recorded." }),
  ]);
}

function agentPill(code, role) {
  return el("span", { class: `agent-code role-${classToken(role ?? "agent")}`, text: code ?? "?" });
}

function findingRow(state, finding, onSelect) {
  const evidence = state.evidence[finding.evidence_ids[0]];
  const task = evidenceTask(state, evidence);
  const source = [finding.subject || state.nodes[finding.node_id]?.label, task?.agentCode].filter(Boolean).join(", ");
  return el("button", { class: "finding-row", attrs: { type: "button" }, onclick: () => onSelect({ kind: "finding", id: finding.finding_id }) }, [
    el("span", { class: `finding-icon ${classToken(finding.kind)}`, text: ["weakness", "credential"].includes(finding.kind) ? "★" : "•" }),
    el("span", { class: "finding-copy" }, [el("strong", { text: finding.title }), el("small", { text: source || "No source recorded" })]),
  ]);
}

function chainList(state, chain, onSelect) {
  const list = el("ol", { class: "chain-list" });
  chain.hops.forEach((hop, index) => {
    const ids = hop.evidence_ids ?? [];
    const executed = ids.length > 0 && ids.every((id) => state.evidence[id]?.status === "ok");
    const validated = chain.status === "validated";
    const button = el("button", { class: "chain-hop", attrs: { type: "button" }, onclick: () => onSelect({ kind: "finding", id: hop.finding_id }) }, [
      el("span", { class: `chain-step ${validated ? "validated" : executed ? "executed" : "reported"}`, text: validated ? "✓" : String(index + 1) }),
      el("span", { class: "chain-copy" }, [el("strong", { text: hop.title }), el("small", { text: `${hop.tool} on ${hop.target}` })]),
      statusChip(validated ? "validated" : executed ? "executed" : "reported", validated ? "validated" : executed ? "executed" : "unverified"),
    ]);
    list.append(el("li", {}, [button]));
  });
  return list;
}

export function chainBlocks(state, onSelect) {
  const all = Object.values(state.chains);
  if (!all.length) return [el("div", { class: "empty-state" }, [el("strong", { text: "No chain reported yet" }), el("p", { text: "Hosts and findings stay separate until an agent reports a chain." })])];
  return [...all].reverse().map((chain) => el("div", { class: `chain-block ${chain.status}` }, [
    el("button", { class: "chain-summary", attrs: { type: "button" }, onclick: () => onSelect({ kind: "chain", id: chain.id }) }, [
      el("span", { text: `Chain ${shortId(chain.id)}, ${chain.hops.length} steps` }),
      el("span", { class: `status-chip source ${chain.source === "reconstruction-v1" ? "reconstructed" : "agent"}`, text: chainSourceLabel(chain) }),
      statusChip(chain.status, chain.status === "validated" ? "validated" : chain.status === "rejected" ? "warning" : "unverified"),
    ]),
    ...(chain.reason ? [el("p", { class: "chain-reason", text: chain.reason })] : []),
    ...(chain.status === "rejected" ? [] : [chainList(state, chain, onSelect)]),
  ]));
}

function latestStep(state, taskId) {
  return state.feed.filter((entry) => entry.taskId === taskId && entry.kind === "step" && String(entry.text ?? "").trim()).at(-1)?.text ?? null;
}

function agentFacts(state, task) {
  const target = task.at?.target ?? task.lastAt?.target ?? task.subject;
  const hostId = task.type === "validate" && !task.at?.tool ? null : resolveTarget(state, target);
  const isZone = state.zones.includes(target) || state.outOfScopeZones.includes(target);
  const zone = isZone ? target : hostId ? hostRecord(state, hostId)?.zone : null;
  const name = task.worker ?? task.lastWorker;
  const cells = [
    ["Acting on", task.at?.tool ? task.at.target : task.lastAt?.tool ? task.lastAt.target : "No action yet"],
    ["Tool", task.at?.tool ?? task.lastAt?.tool ?? "None yet"],
    ["Zone", zone ? zoneTitle(zone) : "Unknown"],
    ["Attempt", String(task.attempt ?? 1)],
  ];
  return el("div", { class: "fact-grid", attrs: { title: name ? `Hosted on ${name}` : "" } }, cells.map(([key, value]) => el("div", {}, [el("span", { text: key }), el("strong", { text: value, attrs: { title: value } })])));
}

function relatedRows(state, related, onSelect) {
  return related.map((item) => el("button", { class: "related-row", attrs: { type: "button" }, onclick: () => onSelect({ kind: "agent", id: item.id }) }, [
    agentPill(item.code, state.tasks[item.id]?.role),
    el("span", { class: "finding-copy" }, [el("strong", { text: item.relation }), ...(item.detail ? [el("small", { text: item.detail })] : [])]),
  ]));
}

function agentOverview(state, task, onSelect) {
  const why = whyDispatched(state, task.id);
  const related = relatedAgents(state, task.id);
  const step = latestStep(state, task.id);
  return [
    card("target", "Objective", [el("p", { class: "objective", text: objectiveOf(task) })]),
    agentFacts(state, task),
    ...(step ? [card("search", "What it reports doing", [el("p", { text: step })])] : []),
    card("branch", "Why this agent is running", [
      el("p", { text: why.text }),
      ...(why.chainId ? [el("button", { class: "text-link", attrs: { type: "button" }, onclick: () => onSelect({ kind: "chain", id: why.chainId }), text: "View that chain" })] : []),
      ...(why.finding ? [el("button", { class: "text-link", attrs: { type: "button" }, onclick: () => onSelect({ kind: "finding", id: why.finding.finding_id }), text: "View that finding" })] : []),
    ]),
    ...(related.length ? [card("fork", "Related agents", relatedRows(state, related, onSelect))] : []),
  ];
}

function agentActivity(state, task, onSelect) {
  const rows = taskRows(state, task.id);
  if (!rows.length) return [empty("No actions recorded at this point in the run.")];
  const list = el("ol", { class: "activity-list" });
  for (const row of rows) {
    const parts = [el("time", { text: row.at }), el("span", { class: "stream-text", text: row.text })];
    list.append(el("li", {}, [row.selection
      ? el("button", { class: `activity-row ${row.kind}`, attrs: { type: "button" }, onclick: () => onSelect(row.selection) }, parts)
      : el("div", { class: `activity-row ${row.kind}` }, parts)]));
  }
  return [list];
}

function agentContext(state, task, onSelect) {
  const why = whyDispatched(state, task.id);
  const shared = sharedContext(state, task.id);
  const produced = Object.values(state.findings).filter((finding) => finding.taskId === task.id);
  const evidence = Object.values(state.evidence).filter((item) => item.taskId === task.id).slice(-8).reverse();
  return [
    ...(why.finding ? [section("Recorded in the commit that queued it", [findingRow(state, why.finding, onSelect)])] : []),
    section("Shared context", [el("p", { text: shared?.text ?? "This agent has not been dispatched at this point in the run." })]),
    section("Findings it produced", produced.length ? produced.map((finding) => findingRow(state, finding, onSelect)) : [empty("None at this point in the run.")]),
    section("Recent evidence", evidence.length ? evidence.map((item) => evidenceCard(state, item.id)) : [empty("No tool results at this point in the run.")]),
  ];
}

function agentPanel(state, id, onSelect, refresh) {
  const task = state.tasks[id];
  if (!task) return [empty("This agent does not exist at this point in the run.")];
  const tabs = el("div", { class: "inspector-tabs", attrs: { role: "tablist" } }, AGENT_TABS.map(([key, name]) => el("button", {
    class: `inspector-tab${viewer.agentTab === key ? " active" : ""}`,
    attrs: { type: "button", role: "tab", "aria-selected": String(viewer.agentTab === key) },
    text: name,
    onclick: () => { viewer.agentTab = key; refresh(); },
  })));
  const pages = { overview: agentOverview, activity: agentActivity, context: agentContext };
  return [tabs, ...pages[viewer.agentTab](state, task, onSelect)];
}

function hostDiscovery(state, id) {
  const findings = Object.values(state.findings).filter((finding) => finding.node_id && hostOf(state, finding.node_id) === id).sort((a, b) => a.seq - b.seq);
  const first = findings[0];
  if (first) {
    const author = state.tasks[first.taskId]?.agentCode;
    return `First reported${author ? ` by ${author}` : ""}: ${first.title}.`;
  }
  const touched = Object.values(state.evidence).filter((item) => resolveTarget(state, item.target) === id).sort((a, b) => a.seq - b.seq)[0];
  if (touched) return `First touched${state.tasks[touched.taskId]?.agentCode ? ` by ${state.tasks[touched.taskId].agentCode}` : ""} with ${touched.tool}.`;
  return "Observed in the run's graph, with no finding or tool result attached yet.";
}

function hostPanel(state, rawId, onSelect) {
  const id = hostOf(state, rawId);
  const host = hostRecord(state, id);
  if (!host) return [empty("This host does not exist at this point in the run.")];
  const own = new Set(host.nodeIds);
  const findings = Object.values(state.findings).filter((finding) => finding.node_id && hostOf(state, finding.node_id) === id).reverse();
  const edges = Object.values(state.edges).filter((edge) => own.has(edge.src) || own.has(edge.dst));
  const services = [...new Set(edges.filter((edge) => edge.kind === "runs_on" && own.has(edge.dst)).map((edge) => state.nodes[edge.src]?.label).filter(Boolean))];
  const otherLinks = edges.filter((edge) => edge.kind !== "runs_on");
  const working = (state.finished ? [] : agents(state)).filter((agent) => resolveTarget(state, agent.target) === id);
  const cited = findings.flatMap((finding) => finding.evidence_ids);
  const targeted = Object.values(state.evidence).filter((item) => resolveTarget(state, item.target) === id).map((item) => item.id);
  const evidence = [...new Set([...cited, ...targeted])].filter((item) => state.evidence[item]).slice(-8).reverse();
  const chain = chainHighlight(state);
  const role = chain.hosts.get(id);
  return [
    el("div", { class: "inspector-status" }, [
      statusChip(host.observed ? host.status : "not yet seen", host.status === "compromised" ? "executed" : "neutral"),
      ...(host.zone ? [statusChip(zoneTitle(host.zone))] : []),
      ...(host.inScope ? [] : [statusChip("out of scope", "warning")]),
    ]),
    section("Identity", [
      // When a friendly name is the heading, the raw id stays here as an accessible technical detail.
      ...(host.display && host.display !== host.label ? [el("p", { class: "mono-copy", text: host.label })] : []),
      ...(host.hostname && host.hostname !== host.label ? [el("p", { class: "mono-copy", text: host.hostname })] : []),
      services.length ? el("p", { class: "mono-copy", text: services.join("  ") }) : empty("No services recorded yet."),
    ]),
    section("How it was found", [el("p", { text: host.observed || targeted.length ? hostDiscovery(state, id) : "On the scenario map. Nothing in the run has reported it yet." })]),
    ...(role ? [section("In the attack chain", [
      el("p", { text: `${role.steps.length > 1 ? "Steps" : "Step"} ${role.steps.join(", ")} of ${chain.chain.hops.length}, ${role.status}.` }),
      el("button", { class: "text-link", attrs: { type: "button" }, onclick: () => onSelect({ kind: "chain", id: chain.chain.id }), text: "View the whole chain" }),
    ])] : []),
    ...(working.length ? [section("Agents here now", [
      ...(working.length > 1 ? [el("p", { text: "Each agent is a separate task. Sharing a host does not mean they are working together." })] : []),
      ...working.map((agent) => el("button", { class: "related-row", attrs: { type: "button" }, onclick: () => onSelect({ kind: "agent", id: agent.id }) }, [
        agentPill(agent.code, agent.role),
        el("span", { class: "finding-copy" }, [el("strong", { text: objectiveOf(state.tasks[agent.id]) }), el("small", { text: agent.tool ? `${agent.tool} on ${agent.target}` : "No action yet" })]),
      ])),
    ])] : []),
    section("Relationships", otherLinks.length ? otherLinks.map((edge) => {
      const other = state.nodes[own.has(edge.src) ? edge.dst : edge.src];
      return el("button", { class: "relation-row", attrs: { type: "button" }, onclick: () => onSelect({ kind: "edge", id: edge.id }) }, [el("span", { text: `${edge.kind.replaceAll("_", " ")} ${other?.label ?? shortId(edge.dst)}` }), statusChip("unverified", "unverified")]);
    }) : [empty("No host-to-host link recorded.")]),
    section("Findings", findings.length ? findings.map((finding) => findingRow(state, finding, onSelect)) : [empty("None attached yet.")]),
    section("Evidence", evidence.length ? evidence.map((item) => evidenceCard(state, item)) : [empty("No tool results at this point in the run.")]),
  ];
}

function findingPanel(state, id) {
  const finding = state.findings[id];
  if (!finding) return [empty("This finding has not arrived at this point in the run.")];
  const evidence = finding.evidence_ids.map((item) => state.evidence[item]).find(Boolean);
  const task = evidenceTask(state, evidence);
  return [
    el("div", { class: "inspector-status" }, [statusChip(finding.kind, ["weakness", "credential"].includes(finding.kind) ? "unverified" : "neutral"), statusChip("reported")]),
    section("What was reported", [el("p", { text: finding.title }), ...(finding.subject ? [el("p", { class: "mono-copy", text: finding.subject })] : [])]),
    section("Who reported it", [el("p", { text: task?.agentCode ? `${task.agentCode}, from ${evidence.tool} on ${evidence.target}.` : "The log does not link this finding to an agent." })]),
    section("Supporting evidence", finding.evidence_ids.length ? finding.evidence_ids.map((item) => evidenceCard(state, item)) : [empty("No evidence recorded for this finding.")]),
  ];
}

function edgePanel(state, id) {
  const edge = state.edges[id];
  if (!edge) return [empty("This relationship is not present at this event.")];
  const verified = edge.kind === "runs_on";
  return [
    el("div", { class: "inspector-status" }, [statusChip(edge.kind.replaceAll("_", " ")), statusChip(verified ? "observed" : "unverified", verified ? "neutral" : "unverified")]),
    section("Connects", [el("p", { text: `${state.nodes[edge.src]?.label ?? shortId(edge.src)} to ${state.nodes[edge.dst]?.label ?? shortId(edge.dst)}` })]),
    section("Provenance", [el("p", { text: verified
      ? "This placement came from an observed graph event. It is not proof of compromise."
      : "This came from a graph event, but the event carries no evidence ID, so it stays marked unverified." })]),
  ];
}

function chainPanel(state, id, onSelect) {
  const chain = state.chains[id];
  if (!chain) return [empty("This chain has not arrived at this point in the run.")];
  return [
    el("div", { class: "inspector-status" }, [statusChip(chain.status, chain.status === "validated" ? "validated" : chain.status === "rejected" ? "warning" : "unverified")]),
    ...(chain.reason ? [section("Why it was rejected", [el("p", { text: chain.reason })])] : []),
    section("Reported steps", chain.hops.length ? [chainList(state, chain, onSelect)] : [empty("No steps recorded.")]),
  ];
}

function aliasPanel(state, name, onSelect) {
  const here = (target) => String(target ?? "").replace(/^[a-z][a-z0-9+.-]*:\/\//i, "").replace(/[/?#].*$/, "").replace(/:\d+$/, "") === name;
  const evidence = Object.values(state.evidence).filter((item) => here(item.target) && !resolveTarget(state, item.target));
  const working = (state.finished ? [] : agents(state)).filter((agent) => here(agent.target));
  return [
    section("What this is", [el("p", { text: "Agents used this name as a target, but no host with this name is known, so it has no network zone." })]),
    ...(working.length ? [section("Agents here now", working.map((agent) => el("button", { class: "related-row", attrs: { type: "button" }, onclick: () => onSelect({ kind: "agent", id: agent.id }) }, [agentPill(agent.code, agent.role), el("span", { text: objectiveOf(state.tasks[agent.id]) })])))] : []),
    section("Evidence", evidence.length ? evidence.slice(-8).reverse().map((item) => evidenceCard(state, item.id)) : [empty("No tool results at this point in the run.")]),
  ];
}

function header(state, selection) {
  const head = clear(byId("inspector-title"));
  if (selection.kind === "agent") {
    const task = state.tasks[selection.id];
    const [status, tone] = agentStatus(task);
    head.append(agentPill(task?.agentCode ?? "?", task?.role), el("h2", { text: ROLE_NAMES[task?.role] ?? "Agent" }), statusChip(status, tone));
    return;
  }
  const titles = {
    node: ["Host", () => { const r = hostRecord(state, selection.id); return r?.display ?? r?.label ?? "Host"; }],
    finding: ["Finding", () => state.findings[selection.id]?.title ?? "Finding"],
    edge: ["Relationship", () => "Observed relationship"],
    chain: ["Attack chain", () => `Chain ${shortId(selection.id)}`],
    alias: ["Unmapped target", () => selection.id],
  };
  const [eyebrow, title] = titles[selection.kind] ?? ["Selection", () => "Selection"];
  head.append(el("div", { class: "inspector-heading" }, [el("span", { class: "eyebrow", text: eyebrow }), el("h2", { text: title() })]));
}

export function renderInspector(state, selection, onSelect, refresh) {
  const scroll = byId("inspector-body").scrollTop;
  const body = clear(byId("inspector-body"));
  if (!selection) return;
  header(state, selection);
  const panels = {
    agent: () => agentPanel(state, selection.id, onSelect, refresh),
    node: () => hostPanel(state, selection.id, onSelect),
    finding: () => findingPanel(state, selection.id),
    edge: () => edgePanel(state, selection.id),
    chain: () => chainPanel(state, selection.id, onSelect),
    alias: () => aliasPanel(state, selection.id, onSelect),
  };
  body.append(...(panels[selection.kind]?.() ?? []));
  body.scrollTop = scroll;
}
