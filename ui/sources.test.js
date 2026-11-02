import { test } from "node:test";
import assert from "node:assert/strict";

import { HistorySource, WebSocketSource } from "./sources.js";

class FakeSocket {
  static opened = [];

  constructor(url) {
    this.url = url;
    this.listeners = {};
    this.closedByClient = false;
    FakeSocket.opened = [...FakeSocket.opened, this];
  }

  addEventListener(type, fn) {
    this.listeners[type] = fn;
  }

  close() {
    this.closedByClient = true;
  }

  deliver(event) {
    this.listeners.message({ data: JSON.stringify(event) });
  }

  drop(code, reason = "") {
    this.listeners.close({ code, reason });
  }
}

function source(t) {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  FakeSocket.opened = [];
  const made = new WebSocketSource("run-1", {
    location: { protocol: "http:", host: "localhost:8000" },
    WebSocketImpl: FakeSocket,
    random: () => 1,
  });
  const seen = { messages: [], ends: 0, errors: [], reconnects: 0 };
  made.addEventListener("message", (m) => { seen.messages = [...seen.messages, JSON.parse(m.data).seq]; });
  made.addEventListener("end", () => { seen.ends += 1; });
  made.addEventListener("error", (e) => { seen.errors = [...seen.errors, e.message]; });
  made.addEventListener("reconnecting", () => { seen.reconnects += 1; });
  return { made, seen };
}

test("a websocket source is live and starts from the beginning", (t) => {
  const { made } = source(t);
  made.start();
  assert.equal(made.live, true);
  assert.equal(FakeSocket.opened[0].url, "ws://localhost:8000/api/runs/run-1/stream");
});

test("a dropped connection reconnects from the last cursor it received", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].deliver({ seq: 1, cursor: "10:1" });
  FakeSocket.opened[0].deliver({ seq: 2, cursor: "10:2" });
  FakeSocket.opened[0].drop(1006);
  assert.equal(seen.reconnects, 1);
  t.mock.timers.tick(10000);
  assert.equal(FakeSocket.opened.length, 2);
  assert.equal(FakeSocket.opened[1].url, "ws://localhost:8000/api/runs/run-1/stream?cursor=10%3A2");
  assert.deepEqual(seen.messages, [1, 2]);
});

test("being dropped as too slow is retried, not treated as refused", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].drop(4408);
  assert.equal(seen.reconnects, 1);
  assert.deepEqual(seen.errors, []);
});

test("a finished run ends the source with no reconnect", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].drop(1000);
  t.mock.timers.tick(10000);
  assert.equal(seen.ends, 1);
  assert.equal(FakeSocket.opened.length, 1);
});

test("a refused stream reports an error with no reconnect", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].drop(4404, "no such run");
  t.mock.timers.tick(10000);
  assert.deepEqual(seen.errors, ["Stream refused: no such run"]);
  assert.equal(FakeSocket.opened.length, 1);
});

test("closing the source stops a pending reconnect", (t) => {
  const { made } = source(t);
  made.start();
  FakeSocket.opened[0].drop(1006);
  made.close();
  t.mock.timers.tick(10000);
  assert.equal(FakeSocket.opened.length, 1);
});

function pagedFetch(pages) {
  let remaining = pages;
  const urls = [];
  const fetchImpl = async (url) => {
    urls.push(url);
    const [next, ...rest] = remaining;
    remaining = rest;
    return { json: async () => next };
  };
  return { fetchImpl, urls };
}

const page = (events, nextCursor, atTail) => ({
  success: true, data: events, meta: { next_cursor: nextCursor, at_tail: atTail },
});

async function collect(made) {
  const seen = { seqs: [], ended: false, errors: [] };
  made.addEventListener("message", (m) => { seen.seqs = [...seen.seqs, JSON.parse(m.data).seq]; });
  made.addEventListener("end", () => { seen.ended = true; });
  made.addEventListener("error", (e) => { seen.errors = [...seen.errors, e.message]; });
  await made.start();
  return seen;
}

test("a history source pages from each cursor until the tail", async () => {
  const { fetchImpl, urls } = pagedFetch([page([{ seq: 1 }], "9:1", false), page([{ seq: 2 }], "9:2", true)]);
  const seen = await collect(new HistorySource("run-1", { fetchImpl }));
  assert.equal(seen.ended, true);
  assert.deepEqual(seen.seqs, [1, 2]);
  assert.match(urls[1], /after=9%3A1/);
});

test("a history source waits out an empty page short of the tail", async () => {
  const { fetchImpl } = pagedFetch([page([], "0:0", false), page([{ seq: 1 }], "9:1", true)]);
  const seen = await collect(new HistorySource("run-1", { fetchImpl, sleep: async () => {} }));
  assert.equal(seen.ended, true);
  assert.deepEqual(seen.seqs, [1]);
});

test("a history source reports the API's error message", async () => {
  const refused = { success: false, data: null, error: { code: "not_found", message: "No such run." } };
  const { fetchImpl } = pagedFetch([refused]);
  const seen = await collect(new HistorySource("run-1", { fetchImpl }));
  assert.deepEqual(seen.errors, ["No such run."]);
  assert.equal(seen.ended, false);
});
