// The run picker and the buttons that act on a run. Only shown when an API is there to answer them.
import { fetchRuns, killWorker, startRun } from "./api.js";
import { el, clear } from "./dom.js";

const REFRESH_MS = 3000;
const SHORT_RUN_ID = 12;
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
  }

  async start() {
    $("run-controls").hidden = false;
    $("new-run").hidden = !this.config.chaos_enabled;
    $("chaos").hidden = !this.config.chaos_enabled;
    $("run-picker").addEventListener("change", (e) => this.pick(e.target.value));
    $("new-run").addEventListener("click", () => this.newRun());
    $("chaos").addEventListener("click", () => this.chaos());
    await this.refresh();
    const first = this.runs.find((r) => r.id === this.wanted) ?? this.runs[0];
    if (first) this.pick(first.id);
    else this.renderEmpty();
    setInterval(() => this.refresh(), REFRESH_MS);
  }

  renderEmpty() {
    $("run-title").textContent = this.config.chaos_enabled ? "no runs yet: start one" : "no stored runs";
  }

  async refresh() {
    try {
      this.runs = await fetchRuns();
      this.render();
    } catch (err) {
      this.showError(`Could not list runs: ${err.message}`);
    }
  }

  render() {
    const picker = clear($("run-picker"));
    for (const run of this.runs) {
      const option = el("option", { text: optionLabel(run), attrs: { value: run.id } });
      option.selected = run.id === this.current;
      picker.append(option);
    }
    picker.disabled = this.runs.length === 0;
    const run = this.runs.find((r) => r.id === this.current);
    // Two, because the server refuses to kill the last worker: the run could never finish.
    $("chaos").disabled = !run || run.live_workers < 2;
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
    try {
      await killWorker(this.current);
      this.clearError();
    } catch (err) {
      this.showError(`Chaos failed: ${err.message}`);
    }
    await this.refresh();
  }
}
