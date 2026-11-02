// Event sources. The UI consumes anything shaped like the browser's EventSource:
//   addEventListener("message", (e) => e.data /* one JSON-encoded event */)
//   addEventListener("open" | "error" | "end" | "reconnecting", fn), start(), close(), and a `live` flag.
// FixtureSource reads a file, HistorySource pages a stored run, WebSocketSource follows a live one.

class EmitterBase {
  constructor() {
    this.listeners = new Map();
    this.closed = false;
  }

  addEventListener(type, fn) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
  }

  emit(type, detail = {}) {
    if (this.closed) return;
    for (const fn of this.listeners.get(type) ?? []) fn(detail);
  }

  close() {
    this.closed = true;
  }
}

const FETCH_TIMEOUT_MS = 10000;
const CLOSE_RUN_FINISHED = 1000;
const PERMANENT_CLOSE_MIN = 4400;
const PERMANENT_CLOSE_MAX = 4407; // 4408 is "too slow": come back with your cursor.
const RECONNECT_BASE_MS = 500;
const RECONNECT_MAX_MS = 8000;
const HISTORY_PAGE = 500;
const HISTORY_HELD_BACK_WAIT_MS = 500;
const HISTORY_HELD_BACK_TRIES = 40;

const defaultSleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class FixtureSource extends EmitterBase {
  constructor(url) {
    super();
    this.url = url;
    this.live = false;
  }

  async start() {
    try {
      const res = await fetch(this.url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
      if (!res.ok) throw new Error(`HTTP ${res.status} for ${this.url}`);
      const lines = (await res.text()).split("\n").filter((l) => l.trim() !== "");
      this.emit("open");
      lines.forEach((line) => this.emit("message", { data: line }));
      this.emit("end");
    } catch (err) {
      this.emit("error", { message: String(err.message ?? err) });
    }
  }
}

// Follows a run from a cursor. Every message moves the cursor, so a dropped connection comes back
// exactly where it stopped. The server ends a finished run's stream with a normal close.
export class WebSocketSource extends EmitterBase {
  constructor(runId, { location = globalThis.location, WebSocketImpl = globalThis.WebSocket, random = Math.random } = {}) {
    super();
    this.runId = runId;
    this.live = true;
    this.cursor = null;
    this.attempts = 0;
    this.socket = null;
    this.timer = null;
    this.location = location;
    this.WebSocketImpl = WebSocketImpl;
    this.random = random;
  }

  url() {
    const scheme = this.location.protocol === "https:" ? "wss:" : "ws:";
    const query = this.cursor ? `?cursor=${encodeURIComponent(this.cursor)}` : "";
    return `${scheme}//${this.location.host}/api/runs/${encodeURIComponent(this.runId)}/stream${query}`;
  }

  start() {
    this.connect();
  }

  connect() {
    if (this.closed) return;
    const socket = new this.WebSocketImpl(this.url());
    this.socket = socket;
    socket.addEventListener("open", () => {
      this.attempts = 0;
      this.emit("open");
    });
    socket.addEventListener("message", (msg) => this.onMessage(msg));
    socket.addEventListener("close", (msg) => this.onClose(msg));
  }

  onMessage(msg) {
    try {
      this.cursor = JSON.parse(msg.data).cursor ?? this.cursor;
    } catch (err) {
      this.emit("error", { message: `Unreadable event: ${err.message}` });
      return;
    }
    this.emit("message", { data: msg.data });
  }

  onClose(msg) {
    if (this.closed) return;
    if (msg.code === CLOSE_RUN_FINISHED) {
      this.emit("end");
    } else if (msg.code >= PERMANENT_CLOSE_MIN && msg.code <= PERMANENT_CLOSE_MAX) {
      this.emit("error", { message: `Stream refused: ${msg.reason || msg.code}` });
    } else {
      this.scheduleReconnect();
    }
  }

  scheduleReconnect() {
    const ceiling = Math.min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * 2 ** this.attempts);
    this.attempts += 1;
    this.emit("reconnecting", { attempt: this.attempts });
    this.timer = setTimeout(() => this.connect(), ceiling / 2 + this.random() * (ceiling / 2));
  }

  close() {
    super.close();
    clearTimeout(this.timer);
    this.socket?.close();
  }
}

// Pages a stored run through the events endpoint. An empty page short of the log's tail means an
// unrelated open transaction is holding reads back, so it waits rather than replay half a run.
export class HistorySource extends EmitterBase {
  constructor(runId, { fetchImpl = (...args) => fetch(...args), sleep = defaultSleep } = {}) {
    super();
    this.runId = runId;
    this.live = false;
    this.fetchImpl = fetchImpl;
    this.sleep = sleep;
  }

  async page(cursor) {
    const after = cursor ? `&after=${encodeURIComponent(cursor)}` : "";
    const url = `/api/runs/${encodeURIComponent(this.runId)}/events?limit=${HISTORY_PAGE}${after}`;
    const res = await this.fetchImpl(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    const body = await res.json();
    if (!body.success) throw new Error(body.error?.message ?? `HTTP ${res.status}`);
    return body;
  }

  async start() {
    try {
      this.emit("open");
      let cursor = null;
      let heldBack = 0;
      while (!this.closed) {
        const body = await this.page(cursor);
        body.data.forEach((event) => this.emit("message", { data: JSON.stringify(event) }));
        cursor = body.meta.next_cursor;
        if (body.meta.at_tail) break;
        if (body.data.length) continue;
        heldBack += 1;
        if (heldBack > HISTORY_HELD_BACK_TRIES) throw new Error("the event log is being held back by an open transaction");
        await this.sleep(HISTORY_HELD_BACK_WAIT_MS);
      }
      this.emit("end");
    } catch (err) {
      this.emit("error", { message: String(err.message ?? err) });
    }
  }
}

export function createSource(url) {
  return new FixtureSource(url);
}
