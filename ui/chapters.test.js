import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

import { chapters, chapterAt } from "./chapters.js";
import { parseScenarioMap } from "./board.js";

const EVENTS = fs.readFileSync(new URL("./fixtures/asterpoint-v2-primary.jsonl", import.meta.url), "utf8")
  .trim().split("\n").map((line) => JSON.parse(line));
const MAP = parseScenarioMap(JSON.parse(
  fs.readFileSync(new URL("./scenarios/asterpoint_security_v2.json", import.meta.url), "utf8"),
));

test("chapters derive from the authentic run at real, increasing event positions", () => {
  const list = chapters(EVENTS, MAP);
  const ids = list.map((chapter) => chapter.id);
  // Every guided beat the brief asks for, anchored to a genuine event.
  for (const id of ["briefing", "discovery", "identity", "parallel", "convergence", "evidence", "reconstructed", "validated"]) {
    assert.ok(ids.includes(id), `missing chapter ${id}`);
  }
  assert.equal(list[0].id, "briefing");
  assert.equal(list[0].at, 0);
  assert.equal(list.at(-1).id, "validated");
  // Positions are strictly increasing real playhead indices, never a fixed timestamp.
  assert.ok(list.every((chapter, i) => i === 0 || chapter.at > list[i - 1].at));
});

test("the validation chapter lands on the real chain_validated event", () => {
  const list = chapters(EVENTS, MAP);
  const validatedIndex = EVENTS.findIndex((event) => event.type === "chain_validated");
  const validated = list.find((chapter) => chapter.id === "validated");
  assert.equal(validated.at, validatedIndex + 1); // playhead just after the event, so it is on screen
});

test("a beat with no anchoring event is omitted, never faked", () => {
  // A run that never validates a chain yields no validation chapter.
  const noChain = EVENTS.filter((event) => event.type !== "chain_proposed" && event.type !== "chain_validated");
  const ids = chapters(noChain, MAP).map((chapter) => chapter.id);
  assert.ok(!ids.includes("validated"));
  assert.ok(!ids.includes("reconstructed"));
  assert.ok(ids.includes("briefing")); // the briefing always precedes the run
});

test("chapterAt names the chapter the playhead is currently in", () => {
  const list = chapters(EVENTS, MAP);
  assert.equal(chapterAt(list, 0).id, "briefing");
  const convergence = list.find((chapter) => chapter.id === "convergence");
  assert.equal(chapterAt(list, convergence.at).id, "convergence");
  assert.equal(chapterAt(list, convergence.at - 1).id, chapterAt(list, convergence.at - 1).id); // defined
  assert.equal(chapterAt(list, 1e9).id, "validated");
});
