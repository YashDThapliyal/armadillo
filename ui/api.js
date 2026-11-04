// The API's few control calls. Events never come through here: they come from a source.

const TIMEOUT_MS = 10000;
const START_RUN_TIMEOUT_MS = 30000;

async function call(path, options = {}, timeoutMs = TIMEOUT_MS) {
  const res = await fetch(path, { ...options, signal: AbortSignal.timeout(timeoutMs) });
  const body = await res.json();
  if (!body.success) {
    throw Object.assign(new Error(body.error?.message ?? `HTTP ${res.status}`), { status: res.status });
  }
  return body.data;
}

const post = (path, payload) => ({
  method: "POST",
  headers: { "content-type": "application/json" },
  ...(payload ? { body: JSON.stringify(payload) } : {}),
});

export const fetchConfig = () => call("/api/config");
export const fetchRuns = () => call("/api/runs");
export const fetchRun = (runId) => call(`/api/runs/${encodeURIComponent(runId)}`);
export const startRun = () => call("/api/runs", post(), START_RUN_TIMEOUT_MS);
// The same request ID on a retry means the same kill: the server neither logs nor kills twice.
export const killWorker = (runId, requestId) =>
  call(`/api/runs/${encodeURIComponent(runId)}/chaos/kill-worker`, {
    method: "POST",
    headers: { "idempotency-key": requestId },
  });

export const fetchTranscript = (runId) =>
  call(`/api/runs/${encodeURIComponent(runId)}/transcript`);
