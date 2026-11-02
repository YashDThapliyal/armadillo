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
// Longer than the server takes to turn a connection away over capacity.
const OPEN_CONFIRM_MS = 1500;
const RECONCILE_MIN_MS = 2000;
const RECONCILE_MAX_MS = 30000;
const HTTP_CLIENT_ERROR_MIN = 400;
const HTTP_CLIENT_ERROR_MAX = 499;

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

async function fetchEventsPage(fetchImpl, runId, cursor) {
  const after = cursor ? `&after=${encodeURIComponent(cursor)}` : "";
  const url = `/api/runs/${encodeURIComponent(runId)}/events?limit=${HISTORY_PAGE}${after}`;
  const res = await fetchImpl(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
  const body = await res.json();
  if (!body.success) {
    throw Object.assign(new Error(body.error?.message ?? `HTTP ${res.status}`), { status: res.status });
  }
  return body;
}

// Pages to the log's tail. An empty page short of the tail means an unrelated open transaction is
// holding reads back, so it waits rather than stop early. Each page is handed over as it arrives,
// so a failure partway keeps what came before it.
async function pageToTail(source, cursor, onPage) {
  let at = cursor;
  let heldBack = 0;
  while (!source.closed) {
    const body = await fetchEventsPage(source.fetchImpl, source.runId, at);
    at = body.meta.next_cursor;
    onPage(body.data, at);
    if (body.meta.at_tail) return;
    if (body.data.length) continue;
    heldBack += 1;
    if (heldBack > HISTORY_HELD_BACK_TRIES) throw new Error("the event log is being held back by an open transaction");
    await source.sleep(HISTORY_HELD_BACK_WAIT_MS);
  }
}

const isRefusal = (err) => err.status >= HTTP_CLIENT_ERROR_MIN && err.status <= HTTP_CLIENT_ERROR_MAX;

// Follows a run from a cursor. Every message moves the cursor, so a dropped connection comes back
// exactly where it stopped. The server ends a finished run's stream with a normal close, but its
// quiet before closing does not prove nothing more is coming, so the source then pages from its
// cursor, says "end" at the tail, and goes on looking, slower and slower, until it is closed.
export class WebSocketSource extends EmitterBase {
  constructor(runId, {
    location = globalThis.location,
    WebSocketImpl = globalThis.WebSocket,
    random = Math.random,
    fetchImpl = (...args) => fetch(...args),
    sleep = defaultSleep,
  } = {}) {
    super();
    this.runId = runId;
    this.live = true;
    this.cursor = null;
    this.attempts = 0;
    this.socket = null;
    this.timer = null;
    this.confirmTimer = null;
    this.confirmed = false;
    this.reconciled = null;
    this.location = location;
    this.WebSocketImpl = WebSocketImpl;
    this.random = random;
    this.fetchImpl = fetchImpl;
    this.sleep = sleep;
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
    // The server accepts before it checks capacity or the database, so being open proves nothing:
    // only a message resets the backoff. A run with nothing new sends none, so the label alone
    // also goes to "live" once a connection has lasted longer than a refusal takes.
    socket.addEventListener("open", () => {
      this.confirmTimer = setTimeout(() => this.confirmOpen(), OPEN_CONFIRM_MS);
    });
    socket.addEventListener("message", (msg) => this.onMessage(msg));
    socket.addEventListener("close", (msg) => this.onClose(msg));
  }

  confirmOpen() {
    clearTimeout(this.confirmTimer);
    if (this.confirmed) return;
    this.confirmed = true;
    this.emit("open");
  }

  onMessage(msg) {
    try {
      this.cursor = JSON.parse(msg.data).cursor ?? this.cursor;
    } catch (err) {
      this.emit("error", { message: `Unreadable event: ${err.message}` });
      return;
    }
    this.attempts = 0;
    this.confirmOpen();
    this.emit("message", { data: msg.data });
  }

  onClose(msg) {
    clearTimeout(this.confirmTimer);
    this.confirmed = false;
    if (this.closed) return;
    if (msg.code === CLOSE_RUN_FINISHED) {
      this.reconciled = this.reconcile();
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

  async catchUp() {
    const before = this.cursor;
    await pageToTail(this, this.cursor, (events, next) => {
      this.cursor = next;
      events.forEach((event) => this.emit("message", { data: JSON.stringify(event) }));
    });
    return this.cursor !== before;
  }

  async reconcile() {
    let ended = false;
    let wait = RECONCILE_MIN_MS;
    while (!this.closed) {
      try {
        const moved = await this.catchUp();
        if (moved) wait = RECONCILE_MIN_MS;
        if (!ended) this.emit("end");
        ended = true;
      } catch (err) {
        if (isRefusal(err)) {
          this.emit("error", { message: String(err.message ?? err) });
          return;
        }
        // Before the end the viewer is waiting on this. After it, a retry is all there is to do.
        if (!ended) this.emit("reconnecting", { attempt: 0 });
        else console.warn(`Still looking for late events: ${err.message}`);
      }
      await this.sleep(wait);
      wait = Math.min(RECONCILE_MAX_MS, wait * 2);
    }
  }

  close() {
    super.close();
    clearTimeout(this.timer);
    clearTimeout(this.confirmTimer);
    this.socket?.close();
  }
}

// Pages a stored run through the events endpoint.
export class HistorySource extends EmitterBase {
  constructor(runId, { fetchImpl = (...args) => fetch(...args), sleep = defaultSleep } = {}) {
    super();
    this.runId = runId;
    this.live = false;
    this.fetchImpl = fetchImpl;
    this.sleep = sleep;
  }

  async start() {
    try {
      this.emit("open");
      await pageToTail(this, null, (events) => {
        events.forEach((event) => this.emit("message", { data: JSON.stringify(event) }));
      });
      this.emit("end");
    } catch (err) {
      this.emit("error", { message: String(err.message ?? err) });
    }
  }
}

export function createSource(url) {
  return new FixtureSource(url);
}
