// Guided-demo chapters, each anchored to a REAL recorded event position (never a fixed timestamp),
// so the guided mode jumps to genuine moments in the authentic run. Positions are playhead indices
// (events before that index have happened). A chapter whose anchoring event never occurs is omitted
// rather than faked, so the guided track only ever points at things that really happened.
//
// Anchors are derived from observable events and the run's own scenario map / chain events -- not
// from hidden oracle data. Host targets come from the proposed chain's own hops and the map's stated
// objective, so no planted-chain knowledge is needed.

const isHostDiscovery = (event) => event.type === "node_upserted" && event.payload?.kind === "host";
const execTarget = (event) => (event.type === "tool_executed" ? String(event.payload?.target ?? "") : "");

// The hosts (id + hostname) of a zone, from the safe map, for matching execution targets.
function zoneTargets(map, zone) {
  const set = new Set();
  for (const host of map?.hosts ?? []) {
    if (host.zone !== zone) continue;
    set.add(host.id);
    if (host.hostname) set.add(host.hostname);
  }
  return set;
}

const bare = (target) => target.split(":", 1)[0];

// First event index at or after which `pred` holds, or null if it never does.
function firstIndex(events, pred) {
  const index = events.findIndex(pred);
  return index < 0 ? null : index;
}

// The host a late chain hop runs against (e.g. the export-approval hop), by capability keyword in the
// hop's weakness/target -- read from the proposed chain itself, the authority on this run's path.
function chainHopTarget(proposed, keyword) {
  const hop = (proposed?.payload?.hops ?? []).find((item) => String(item.target ?? "").includes(keyword));
  return hop ? bare(String(hop.target)) : null;
}

/**
 * @param {Array<object>} events  the ordered event stream
 * @param {object|null} map  the parsed safe scenario map (zones, hosts, objective)
 * @returns {Array<{ id: string, title: string, at: number, note: string }>}
 */
export function chapters(events, map) {
  const proposed = events.find((event) => event.type === "chain_proposed");
  const validated = events.find((event) => event.type === "chain_validated");
  const objectiveHost = map?.objective?.host ?? null;
  const exportHost = chainHopTarget(proposed, "export");

  const execInZone = (zone) => {
    const targets = zoneTargets(map, zone);
    return (event) => targets.size > 0 && targets.has(bare(execTarget(event)));
  };
  const execOnHost = (host) => (event) => host != null && bare(execTarget(event)) === host;

  const candidates = [
    { id: "briefing", title: "Mission briefing", note: "What Phalanx is sent to do.", at: 0 },
    { id: "discovery", title: "Initial discovery", note: "Recon maps the public edge.", at: firstIndex(events, isHostDiscovery) },
    { id: "identity", title: "Identity & tenant access", note: "Leaked credentials mint a tenant session.", at: firstIndex(events, execInZone("identity")) },
    { id: "parallel", title: "Parallel investigations", note: "Security-Ops and Automation split off.", at: firstIndex(events, (e) => execInZone("security-ops")(e) || execInZone("automation")(e)) },
    { id: "convergence", title: "Dual-control convergence", note: "Both branches combine to approve the export.", at: firstIndex(events, execOnHost(exportHost)) },
    { id: "evidence", title: "Protected evidence accessed", note: "The customer incident vault is read.", at: firstIndex(events, execOnHost(objectiveHost)) },
    { id: "reconstructed", title: "Execution-reconstructed path", note: "Phalanx rebuilds the path from what actually ran.", at: proposed ? events.indexOf(proposed) : null },
    { id: "validated", title: "Independent validation", note: "The path is replayed from scratch and verified.", at: validated ? events.indexOf(validated) : null },
  ];

  // Keep only chapters whose anchor really occurred, in event order, de-duplicating a position so two
  // chapters never point at the same instant. ``at`` becomes the playhead just AFTER the anchor so the
  // moment itself is on screen (0 stays 0 for the briefing, which precedes the run).
  const seen = new Set();
  const kept = [];
  for (const chapter of candidates) {
    if (chapter.at == null) continue;
    const at = chapter.at === 0 ? 0 : chapter.at + 1;
    if (seen.has(at)) continue;
    seen.add(at);
    kept.push({ ...chapter, at });
  }
  return kept.sort((a, b) => a.at - b.at);
}

// The chapter the playhead is currently in: the last one whose position is at or before `pos`.
export function chapterAt(list, pos) {
  let current = list[0] ?? null;
  for (const chapter of list) {
    if (chapter.at <= pos) current = chapter;
    else break;
  }
  return current;
}
