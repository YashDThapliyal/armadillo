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

  open() {
    this.listeners.open({});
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
  const seen = { messages: [], ends: 0, errors: [], reconnects: 0, opens: 0 };
  made.addEventListener("open", () => { seen.opens += 1; });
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

function assertBacksOff(t, delays, close) {
  delays.forEach((delay, i) => {
    FakeSocket.opened[i].open();
    close(FakeSocket.opened[i], i);
    t.mock.timers.tick(delay - 1);
    assert.equal(FakeSocket.opened.length, i + 1, `reconnect ${i} came before ${delay}ms`);
    t.mock.timers.tick(1);
    assert.equal(FakeSocket.opened.length, i + 2, `reconnect ${i} had not come by ${delay}ms`);
  });
}

test("a server that accepts and then refuses is retried slower and slower", (t) => {
  const { made } = source(t);
  made.start();
  assertBacksOff(t, [500, 1000, 2000, 4000, 8000, 8000], (socket, i) => socket.drop(i % 2 ? 1011 : 1013));
});

test("only a message proves the server is serving, and it resets the backoff", (t) => {
  const { made } = source(t);
  made.start();
  assertBacksOff(t, [500, 1000], (socket) => socket.drop(1013));
  const serving = FakeSocket.opened[2];
  serving.open();
  serving.deliver({ seq: 1, cursor: "10:1" });
  serving.drop(1006);
  t.mock.timers.tick(500);
  assert.equal(FakeSocket.opened.length, 4);
});

test("a connection turned away at once never reads as live", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].open();
  t.mock.timers.tick(100);
  FakeSocket.opened[0].drop(1013);
  t.mock.timers.tick(10000);
  assert.equal(seen.opens, 0);
  assert.equal(seen.reconnects, 1);
});

test("a connection reads as live on its first message", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].open();
  FakeSocket.opened[0].deliver({ seq: 1, cursor: "10:1" });
  assert.equal(seen.opens, 1);
  FakeSocket.opened[0].deliver({ seq: 2, cursor: "10:2" });
  t.mock.timers.tick(10000);
  assert.equal(seen.opens, 1);
});

test("a connection with nothing new to send reads as live once it has lasted", (t) => {
  const { made, seen } = source(t);
  made.start();
  FakeSocket.opened[0].open();
  t.mock.timers.tick(1499);
  assert.equal(seen.opens, 0);
  t.mock.timers.tick(1);
  assert.equal(seen.opens, 1);
});

// A live source whose normal close leads to paging. It polls for as long as it is open, so the
// injected sleep closes it after `sleeps` of them, which is what ends each test.
function afterClose(responses, { sleeps = 1 } = {}) {
  let remaining = responses;
  const urls = [];
  const slept = [];
  const log = [];
  const fetchImpl = async (url) => {
    urls.push(url);
    const [next, ...rest] = remaining;
    remaining = rest;
    if (next instanceof Error) throw next;
    const body = next ?? page([], "last", true);
    return { status: body.status ?? 200, json: async () => body };
  };
  FakeSocket.opened = [];
  const made = new WebSocketSource("run-1", {
    location: { protocol: "http:", host: "localhost:8000" },
    WebSocketImpl: FakeSocket,
    random: () => 1,
    fetchImpl,
    sleep: async (ms) => {
      slept.push(ms);
      if (slept.length >= sleeps) made.close();
    },
  });
  made.addEventListener("message", (m) => log.push(JSON.parse(m.data).seq));
  made.addEventListener("end", () => log.push("end"));
  made.addEventListener("error", (e) => log.push(`error: ${e.message}`));
  made.addEventListener("reconnecting", () => log.push("reconnecting"));
  return { made, urls, slept, log };
}

async function closeNormally(made) {
  made.start();
  FakeSocket.opened[0].deliver({ seq: 1, cursor: "10:1" });
  FakeSocket.opened[0].drop(1000);
  await made.reconciled;
}

test("a normal close pages from the cursor, so an event written after it is still seen", async () => {
  const { made, urls, log } = afterClose([page([{ seq: 2 }], "10:2", true)]);
  await closeNormally(made);
  assert.deepEqual(log, [1, 2, "end"]);
  assert.match(urls[0], /\/api\/runs\/run-1\/events\?limit=500&after=10%3A1$/);
});

test("a finished run ends the source once, with no reconnect", async () => {
  const quiet = [page([], "10:1", true), page([], "10:1", true)];
  const { made, log } = afterClose(quiet, { sleeps: 2 });
  await closeNormally(made);
  assert.deepEqual(log, [1, "end"]);
  assert.equal(FakeSocket.opened.length, 1);
});

test("the source keeps looking after the end, so a later event still arrives", async () => {
  const { made, urls, log } = afterClose(
    [page([], "10:1", true), page([], "10:1", true), page([{ seq: 2 }], "10:2", true), page([], "10:2", true)],
    { sleeps: 4 },
  );
  await closeNormally(made);
  assert.deepEqual(log, [1, "end", 2]);
  assert.match(urls[3], /after=10%3A2$/);
});

test("looking after the end slows down while nothing arrives, up to a limit", async () => {
  const quiet = Array.from({ length: 7 }, () => page([], "10:1", true));
  const { made, slept } = afterClose(quiet, { sleeps: 7 });
  await closeNormally(made);
  assert.deepEqual(slept, [2000, 4000, 8000, 16000, 30000, 30000, 30000]);
});

test("an event found after the end brings the polling back up to speed", async () => {
  const { made, slept } = afterClose(
    [page([], "10:1", true), page([], "10:1", true), page([{ seq: 2 }], "10:2", true), page([], "10:2", true)],
    { sleeps: 4 },
  );
  await closeNormally(made);
  assert.deepEqual(slept, [2000, 4000, 2000, 4000]);
});

test("the end waits for an empty page held back short of the tail", async () => {
  const { made, log } = afterClose(
    [page([], "10:1", false), page([{ seq: 2 }], "10:2", true)],
    { sleeps: 2 },
  );
  await closeNormally(made);
  assert.deepEqual(log, [1, 2, "end"]);
});

test("a failed page is retried from the same cursor, and the end waits for it", async () => {
  const { made, urls, log } = afterClose(
    [new Error("network"), page([{ seq: 2 }], "10:2", true)],
    { sleeps: 2 },
  );
  await closeNormally(made);
  assert.deepEqual(log, [1, "reconnecting", 2, "end"]);
  assert.equal(urls[0], urls[1]);
});

test("a run the API no longer knows ends the looking with its error", async () => {
  const refused = { status: 404, success: false, data: null, error: { code: "not_found", message: "No such run." } };
  const { made, urls, log } = afterClose([refused], { sleeps: 50 });
  await closeNormally(made);
  assert.deepEqual(log, [1, "error: No such run."]);
  assert.equal(urls.length, 1);
});

test("closing the source stops the looking", async () => {
  const { made, urls } = afterClose([], { sleeps: 1 });
  await closeNormally(made);
  assert.equal(urls.length, 1);
});
