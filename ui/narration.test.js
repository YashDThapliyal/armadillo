import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import { parseScenarioMap } from "./board.js";
import { buildIndex } from "./investigation_index.js";
import { investigationAt } from "./investigation.js";
import { acceptedBriefing, briefingFor, evidenceBriefing, evidenceRevision } from "./narration.js";
import { redactEvidence } from "./state.js";
import { orderEvents, parseJsonl, replay } from "./state.js";

const read = (path) => fs.readFileSync(new URL(path, import.meta.url), "utf8");
const events = orderEvents(parseJsonl(read("./fixtures/asterpoint-v2-primary.jsonl")));
const provenance = JSON.parse(read("./fixtures/asterpoint-v2-primary.provenance.json"));
const map = parseScenarioMap(JSON.parse(read("./scenarios/asterpoint_security_v2.json")));
const index = buildIndex(events, provenance, map);
const at = (pos) => investigationAt(index, replay(events, pos), pos);
const finalModel = at(events.length);
const hostName = (id) => map.hosts.find((host) => host.id === id)?.display ?? id;
const good = {
  chain_id: finalModel.chain.id,
  evidence_revision: evidenceRevision(finalModel.chain),
  model: "test-model",
  executive: "The chain held.",
  impact: "It matters.",
  limitations: ["One limit."],
  steps: [{ hops: ["partner-key-disclosure"], text: "It started at the partner console." }],
};

test("nothing is briefed before the authoritative validation", () => {
  const validatedAt = index.milestones.find((item) => item.id === "validated").at;
  assert.equal(briefingFor(at(validatedAt - 1), good, hostName), null);
  assert.ok(briefingFor(at(validatedAt), good, hostName));
});

test("a matching model briefing is shown, labeled as the model's", () => {
  const briefing = briefingFor(finalModel, good, hostName);
  assert.equal(briefing.source, "model");
  assert.equal(briefing.model, "test-model");
});

test("a briefing for other evidence, another chain, or an unknown hop falls back to the record", () => {
  const changed = [
    { ...good, evidence_revision: "00000000" },
    { ...good, chain_id: "other" },
    { ...good, steps: [{ hops: ["invented-hop"], text: "Made up." }] },
    { ...good, steps: "nope" },
    null,
    "garbage",
  ];
  changed.forEach((cached) => {
    assert.equal(acceptedBriefing(cached, finalModel.chain), null);
    assert.equal(briefingFor(finalModel, cached, hostName).source, "evidence");
  });
});

test("the narration can never change the verified state", () => {
  const before = JSON.stringify(finalModel.cards.map((card) => card.status));
  briefingFor(finalModel, { ...good, executive: "Everything failed." }, hostName);
  assert.equal(JSON.stringify(finalModel.cards.map((card) => card.status)), before);
  assert.equal(finalModel.chain.status, "validated");
});

test("the evidence summary is grounded, short enough to read aloud, and honest about limits", () => {
  const briefing = evidenceBriefing(finalModel, hostName);
  assert.equal(briefing.source, "evidence");
  const allowed = new Set(finalModel.chain.hopIds);
  briefing.steps.forEach((step) => step.hops.forEach((id) => assert.ok(allowed.has(id))));
  assert.ok(!briefing.steps.some((step) => step.hops.includes("support-token-disclosure")));
  assert.ok(briefing.limitations.some((text) => /nothing later in it needed/.test(text)));
  assert.match(briefing.executive, /Incident Evidence Vault/);
  const words = [briefing.executive, ...briefing.steps.map((step) => step.text), briefing.impact].join(" ").split(/\s+/).length;
  assert.ok(words <= 150, `${words} words`);
});

test("the cached briefing, when present, matches this run's evidence", () => {
  let cached;
  try { cached = JSON.parse(read("./fixtures/asterpoint-v2-primary.briefing.json")); } catch { return; }
  const accepted = acceptedBriefing(cached, finalModel.chain);
  assert.ok(accepted, "stored revision should match the recorded chain");
  const codes = new Set(finalModel.cards.map((card) => card.code));
  const text = [accepted.executive, ...accepted.steps.map((step) => step.text), accepted.impact].join(" ");
  (text.match(/\bW\d+\b/g) ?? []).forEach((code) => assert.ok(codes.has(code), `${code} is not a finding`));
});

test("the evidence summary claims nothing it has no data for when there is no sidecar", () => {
  const bare = buildIndex(events, null, map);
  const model = investigationAt(bare, replay(events, events.length), events.length);
  const briefing = evidenceBriefing(model, hostName);
  const text = [briefing.executive, briefing.impact, ...briefing.limitations, ...briefing.steps.map((step) => step.text)].join(" ");
  assert.doesNotMatch(text, /read \.|\b0 agents|Each step only worked|public edge/);
  assert.ok(briefing.limitations.some((item) => /chain order/.test(item)));
});

test("narration naming a finding or agent this run does not have is refused", () => {
  [{ ...good, executive: "Finding W77 did it." }, { ...good, impact: "Agent S99 did it." }].forEach((cached) => {
    assert.equal(briefingFor(finalModel, cached, hostName).source, "evidence");
  });
});

test("credential values are removed from anything shown, whatever the run", () => {
  ["asp_support_7f3a2c9e", "asp-support-7f3a2c9e", "ASP_abc123", "x_asp_abc123", "X-Receipt:receipt-run-nw-2240-ab", "reference approver-nw-4421"].forEach((value) => {
    assert.ok(!redactEvidence(`use ${value} now`).includes(value), value);
  });
  assert.equal(redactEvidence("case-nw-2240 and intel:approver-nw-2240"), "case-nw-2240 and intel:approver-nw-2240");
});

// The same values are pinned in tests/unit/test_generate_briefing.py, so the two languages cannot drift.
test("revision, finding numbers and agent codes match the Python generator", () => {
  assert.equal(evidenceRevision(finalModel.chain), "845df4e6");
  const codes = Object.fromEntries(finalModel.cards.map((card) => [card.id, [card.code, card.agent?.code]]));
  assert.deepEqual(codes["partner-key-disclosure"], ["W2", "S4"]);
  assert.deepEqual(codes["support-token-disclosure"], ["W1", "S3"]);
  assert.deepEqual(codes["evidence-vault-read"], ["W10", "S4"]);
});

test("the trust statement is built from the record and makes no absolute claim", () => {
  const { assurance } = evidenceBriefing(finalModel, hostName);
  assert.match(assurance, /counted only after an independent validator/);
  assert.match(assurance, /not counted, because it was not independently validated/);
  assert.match(assurance, /refused 3 attempted actions/);
  assert.doesNotMatch(assurance, /maximum|guarantee|perfect/i);
});
