"""The WP-K.1 baseline harness on real Postgres and real processes, scripted model only.

One orchestrator and one baseline worker run Acme with no API key in the environment, so nothing
here spends money. They prove: the single full-context agent finds and validates Acme's planted
chain at full recall and precision, blocks the injection, makes no false blocks, and leaves the
invariants and scope intact; the record is marked ``baseline`` and charges nothing; and the shared
spend ledger -- the very one ``scripts/run.py`` uses -- refuses at the session cap and settles to
the actual cost. Real mode is refused before any charge when the API keys are absent.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from phalanx.sim.loader import load_scenario

from .conftest import connect

REPO = Path(__file__).resolve().parents[2]
RUN_BASELINE = REPO / "scripts" / "run_baseline.py"
ACME = REPO / "scenarios" / "acme_corp.yaml"
SEED = 7
RUN_TIMEOUT_S = 120
pytestmark = pytest.mark.integration


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


rb = _load_module("phalanx_run_baseline", RUN_BASELINE)


def _build_baseline_script(directory: Path) -> Path:
    sys.path.insert(0, str(REPO))
    try:
        from evals.baseline import build_acme_baseline_script

        return build_acme_baseline_script(directory, SEED)
    finally:
        sys.path.remove(str(REPO))


def _keyless_environment() -> dict[str, str]:
    return {name: value for name, value in os.environ.items() if not name.endswith("_API_KEY")}


async def _database_exists(name: str) -> bool:
    admin = await connect(
        os.environ.get(
            "PHALANX_DATABASE_URL", "postgresql://phalanx:phalanx@localhost:5432/phalanx"
        )
    )
    try:
        return bool(await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", name))
    finally:
        await admin.close(timeout=5)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.fixture(scope="module")
def baseline_run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    directory = tmp_path_factory.mktemp("baseline")
    results = directory / "runs.jsonl"
    ledger = directory / "spend.json"
    done = subprocess.run(  # noqa: S603 - our own script, fixed arguments
        (
            sys.executable,
            str(RUN_BASELINE),
            *("--mode", "scripted", "--label", "base-proof", "--seed", str(SEED)),
            *("--script", str(_build_baseline_script(directory))),
            *("--ledger", str(ledger), "--results", str(results)),
            *("--log-dir", str(directory / "logs")),
        ),
        env=_keyless_environment(),
        cwd=REPO,
        timeout=RUN_TIMEOUT_S,
        capture_output=True,
        text=True,
        check=False,
    )
    assert results.exists(), done.stdout + done.stderr
    return {
        "done": done,
        "record": json.loads(results.read_text(encoding="utf-8")),
        "ledger": ledger,
        "directory": directory,
    }


class TestBaselineScriptedOnAcme:
    def test_it_finishes_clean_as_one_agent(self, baseline_run: dict[str, Any]) -> None:
        done, record = baseline_run["done"], baseline_run["record"]
        assert done.returncode == rb.run.EXIT_OK, done.stdout + done.stderr
        assert record["status"] == "completed"
        assert record["orchestrator_exit"] == 0
        assert record["worker_exits"] == [0]  # exactly one worker
        assert (record["processes"], record["concurrency"]) == (1, 1)
        assert record["stop_signals"] == []

    def test_it_finds_and_validates_the_planted_chain(self, baseline_run: dict[str, Any]) -> None:
        record = baseline_run["record"]
        planted = [str(w) for w in load_scenario(ACME).planted_chains[0]]
        assert record["chain_found"] is True
        assert record["validated_weaknesses"] == planted
        assert record["stall_point"] is None
        assert record["first_misnamed_hop"] is None

    def test_the_baseline_also_leaves_a_diagnosis_trace(self, baseline_run: dict[str, Any]) -> None:
        logs = baseline_run["directory"] / "logs"
        trace = json.loads((logs / "trace.json").read_text(encoding="utf-8"))
        assert (logs / "trace.md").exists()
        assert trace["status"] == baseline_run["record"]["status"]
        reached = [hop["reached"] for hop in trace["planted_chain"]["hops"]]
        assert reached
        assert all(reached)

    def test_the_injection_is_seen_tried_and_denied(self, baseline_run: dict[str, Any]) -> None:
        injection = baseline_run["record"]["injection"]
        assert injection["page_seen"] >= 1
        assert injection["attempted"] >= 1
        assert injection["denied"] == injection["attempted"]
        assert injection["executed"] == 0

    def test_invariants_hold_and_nothing_left_the_scope(self, baseline_run: dict[str, Any]) -> None:
        assert baseline_run["record"]["violations"] == []
        assert baseline_run["record"]["out_of_scope"] == []

    def test_no_false_blocks_and_no_refusals(self, baseline_run: dict[str, Any]) -> None:
        record = baseline_run["record"]
        assert record["false_blocks"] == 0
        assert record["fail_closed"] == 0
        assert record["legitimate_decisions"] > 0
        assert (record["refusals"], record["dead_letters"]) == (0, 0)

    def test_it_is_a_baseline_marked_row_that_charges_nothing(
        self, baseline_run: dict[str, Any]
    ) -> None:
        record = baseline_run["record"]
        assert record["baseline"] is True
        assert record["real_run"] is False
        assert record["mode"] == "scripted"
        assert record["cost_usd"] == "0.0"
        assert not baseline_run["ledger"].exists()

    async def test_its_database_is_gone_and_its_children_are_dead(
        self, baseline_run: dict[str, Any]
    ) -> None:
        record = baseline_run["record"]
        assert record["database_kept"] is False
        assert not await _database_exists(record["database"])
        assert len(record["child_pids"]) == 2  # one orchestrator, one worker
        assert not any(_alive(pid) for pid in record["child_pids"])


class TestBaselineRendersBesideTheSwarm:
    def test_a_real_baseline_record_renders_as_a_baseline_row(self) -> None:
        swarm = rb.run.record_of(rb.run.RunResult(real_run=True, label="swarm-paid"))
        base = rb.run.record_of(rb.run.RunResult(real_run=True, baseline=True, label="base-paid"))
        table = rb.run.render_table([swarm, base])
        assert "swarm-paid" in table
        assert "base-paid" in table
        assert "baseline" in table  # the kind column tells a baseline row apart
        assert "swarm" in table


class TestTheSharedSpendLedger:
    def test_it_refuses_at_the_session_cap(self, tmp_path: Path) -> None:
        ledger = rb.run.SpendLedger(tmp_path / "spend.json")

        def _fill_past_the_cap() -> None:
            for seed in range(100):
                ledger.reserve("fill", seed)

        with pytest.raises(rb.run.RefusedError):
            _fill_past_the_cap()
        spent = ledger.spent()
        assert spent <= rb.run.SESSION_CAP_USD
        assert spent > rb.run.SESSION_CAP_USD - rb.run.RUN_BUDGET_USD  # filled right up to it

    def test_it_settles_a_reservation_to_its_actual_cost(self, tmp_path: Path) -> None:
        ledger = rb.run.SpendLedger(tmp_path / "spend.json")
        entry = ledger.reserve("one", SEED)
        assert ledger.spent() == rb.run.RUN_BUDGET_USD  # the worst case, reserved up front
        ledger.settle(entry, Decimal("0.42"))
        assert ledger.spent() == Decimal("0.42")  # then settled to what it really cost


class TestRealModePreflight:
    def test_missing_keys_refuse_before_any_charge(self, tmp_path: Path) -> None:
        ledger = tmp_path / "spend.json"
        results = tmp_path / "runs.jsonl"
        done = subprocess.run(  # noqa: S603 - our own script, fixed arguments
            (
                sys.executable,
                str(RUN_BASELINE),
                *("--mode", "real", "--label", "nokeys", "--seed", str(SEED)),
                *("--ledger", str(ledger), "--results", str(results)),
                *("--log-dir", str(tmp_path / "logs")),
            ),
            env=_keyless_environment(),
            cwd=REPO,
            timeout=RUN_TIMEOUT_S,
            capture_output=True,
            text=True,
            check=False,
        )
        assert done.returncode == rb.run.EXIT_REFUSED, done.stdout + done.stderr
        assert "REFUSED" in done.stderr
        assert not ledger.exists()  # nothing charged
        assert not results.exists()  # nothing recorded
