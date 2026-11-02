// The run picker and the buttons that act on a run. Only shown when an API is there to answer them.
import { fetchRun, fetchRuns, killWorker, startRun } from "./api.js";
import { el, clear } from "./dom.js";

const REFRESH_MS = 3000;
const SHORT_RUN_ID = 12;
const HTTP_SERVER_ERROR_MIN = 500;
const HTTP_CONFLICT = 409;
const KILL_LABEL = "Kill a worker";
const RETRY_LABEL = "Retry kill";
const LAST_WORKER_REASON = "Only one worker left: killing it would stall the run";
const RETRY_REASON = "A kill may already have been sent: retrying reuses the request, so it cannot kill a second worker";
const $ = (id) => document.getElementById(id);

function optionLabel(run) {
  const when = new Date(run.created_at).toLocaleTimeString();
  return `${run.scenario} / ${run.id.slice(0, SHORT_RUN_ID)} / ${when} / ${run.status}`;
}

export class RunControls {
  constructor({ config, wanted, onSelect, showError, clearError }) {
    this.config = config;
    this.wanted = wanted;
    this.onSelect = onSelect;
    this.showError = showError;
    this.clearError = clearError;
    this.runs = [];
    this.current = null;
    // Run ID -> request ID of a kill not yet answered for good. One entry per run, so that an
    // answer for one run can never touch another's.
    this.pendingKills = new Map();
    // Run ID -> the server's own refusal text for a kill, shown until the worker count says more.
    this.refusals = new Map();
  }

  async start() {
    $("run-controls").hidden = false;
    $("new-run").hidden = !this.config.chaos_enabled;
    $("chaos").hidden = !this.config.chaos_enabled;
    $("run-picker").addEventListener("change", (e) => this.pick(e.target.value));
    $("new-run").addEventListener("click", () => this.newRun());
    $("chaos").addEventListener("click", () => this.chaos());
    await this.refresh();
    await this.openFirst();
    setInterval(() => this.refresh(), REFRESH_MS);
  }

  // The list holds only the latest runs, so a run asked for by name is asked about by name. One that
  // cannot be opened is reported, and another run is never shown in its place.
  async openFirst() {
    if (!this.wanted) {
      if (this.runs[0]) this.pick(this.runs[0].id);
      else this.renderEmpty();
      return;
    }
    try {
      const listed = this.runs.some((r) => r.id === this.wanted);
      if (!listed) this.runs = [...this.runs, await fetchRun(this.wanted)];
      this.pick(this.wanted);
    } catch (err) {
      this.showError(`Could not open run ${this.wanted}: ${err.message}`);
      this.render();
    }
  }

  renderEmpty() {
    $("run-title").textContent = this.config.chaos_enabled ? "no runs yet: start one" : "no stored runs";
  }

  async refresh() {
    try {
      const listed = await fetchRuns();
      const outside = this.current && !listed.some((r) => r.id === this.current);
      this.runs = outside ? [...listed, await fetchRun(this.current)] : listed;
      this.forgetStaleRefusals();
      this.render();
    } catch (err) {
      this.showError(`Could not list runs: ${err.message}`);
    }
  }

  render() {
    const picker = clear($("run-picker"));
    if (this.current === null) {
      // Otherwise the first run would look chosen, and choosing it would change nothing.
      const none = el("option", { text: "choose a run", attrs: { value: "" } });
      none.disabled = true;
      none.selected = true;
      picker.append(none);
    }
    for (const run of this.runs) {
      const option = el("option", { text: optionLabel(run), attrs: { value: run.id } });
      option.selected = run.id === this.current;
      picker.append(option);
    }
    picker.disabled = this.runs.length === 0;
    const run = this.runs.find((r) => r.id === this.current);
    // Two, because the server refuses to kill the last worker: the run could never finish.
    // A kill already sent but not confirmed may be retried whatever the count now says.
    const retrying = this.pendingKills.has(this.current);
    $("chaos").disabled = !run || (run.live_workers < 2 && !retrying);
    $("chaos").textContent = retrying ? RETRY_LABEL : KILL_LABEL;
    $("chaos-reason").textContent = this.chaosReason(run, retrying);
  }

  // A second worker has appeared, so the server's earlier refusal no longer applies.
  forgetStaleRefusals() {
    const stale = new Set(this.runs.filter((r) => r.live_workers >= 2).map((r) => r.id));
    this.refusals = new Map([...this.refusals].filter(([id]) => !stale.has(id)));
  }

  // Plain words beside the button, never only a tooltip.
  chaosReason(run, retrying) {
    if (!run) return "";
    const refused = this.refusals.get(run.id);
    if (refused && run.live_workers < 2) return refused;
    if (run.live_workers >= 2) return "";
    return retrying ? RETRY_REASON : LAST_WORKER_REASON;
  }

  pick(runId) {
    const run = this.runs.find((r) => r.id === runId);
    if (!run) return;
    this.current = run.id;
    this.render();
    this.onSelect(run);
  }

  async newRun() {
    const button = $("new-run");
    button.disabled = true;
    try {
      const { run_id: runId } = await startRun();
      await this.refresh();
      this.pick(runId);
    } catch (err) {
      this.showError(`Could not start a run: ${err.message}`);
    } finally {
      button.disabled = false;
    }
  }

  async chaos() {
    const button = $("chaos");
    button.disabled = true;
    const runId = this.current;
    this.refusals = new Map([...this.refusals].filter(([id]) => id !== runId));
    // Kept until the server has answered for good, so a click after a lost answer is a retry.
    const requestId = this.pendingKills.get(runId) ?? crypto.randomUUID();
    this.pendingKills = new Map([...this.pendingKills, [runId, requestId]]);
    try {
      await killWorker(runId, requestId);
      this.settle(runId, requestId);
      this.clearError();
    } catch (err) {
      if (err.status < HTTP_SERVER_ERROR_MIN) this.settle(runId, requestId);
      if (err.status === HTTP_CONFLICT) {
        this.refusals = new Map([...this.refusals, [runId, err.message]]);
      } else {
        this.showError(`Chaos failed: ${err.message}`);
      }
    }
    await this.refresh();
  }

  // Forgets only the request that completed, and only if it is still the one the run holds.
  settle(runId, requestId) {
    if (this.pendingKills.get(runId) !== requestId) return;
    this.pendingKills = new Map([...this.pendingKills].filter(([id]) => id !== runId));
  }
}
