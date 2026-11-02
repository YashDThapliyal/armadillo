// Replays a JSONL event log through the UI's reducer and prints what the UI would show.
import { readFileSync } from "node:fs";

import { counters, parseJsonl, replay, reportStats } from "../../ui/state.js";

const state = replay(parseJsonl(readFileSync(process.argv[2], "utf8")));
const summary = {
  applied: state.applied,
  counters: counters(state),
  report: reportStats(state),
  chains: Object.values(state.chains).map((c) => ({ id: c.id, status: c.status })),
  findings: Object.keys(state.findings).sort(),
  evidence: Object.keys(state.evidence).sort(),
};
console.log(JSON.stringify(summary));
