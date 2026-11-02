// Event sources. The UI consumes anything shaped like the browser's EventSource:
//   addEventListener("message", (e) => e.data /* one JSON-encoded event */)
//   addEventListener("open" | "error" | "end", fn), start(), close(), and a `live` flag.
// FixtureSource is the first implementation; a WebSocket source (WP-U.2) is a drop-in
// replacement that sets live = true and dispatches the same "message" events.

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

export function createSource(url) {
  return new FixtureSource(url);
}
