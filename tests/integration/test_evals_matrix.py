"""The eval matrix harness on real Postgres and real processes, scripted model only.

A small scripted matrix over several seeds must produce a results table and the scaling-curve
chart, with recall and precision computed for every cell. No API key is in the environment, so
nothing here can spend money.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

from evals.run import _cell as make_cell
from evals.run import render_table, run_scripted_matrix, write_scaling_charts

SEEDS = (7, 8)
pytestmark = pytest.mark.integration


class TestScriptedMatrix:
    async def test_it_runs_over_seeds_and_reports_mean_and_spread(self, tmp_path: Path) -> None:
        cells = [make_cell("scale-1", 1), make_cell("scale-2", 2)]
        results = await run_scripted_matrix(cells, SEEDS, tmp_path)
        assert set(results) == {"scale-1", "scale-2"}
        assert all(len(runs) == len(SEEDS) for runs in results.values())
        assert all(run.recall == 1.0 for runs in results.values() for run in runs)
        assert all(run.precision == 1.0 for runs in results.values() for run in runs)
        assert all(run.invariant_violations == 0 for runs in results.values() for run in runs)

    async def test_it_writes_a_table_and_the_scaling_chart(self, tmp_path: Path) -> None:
        cells = [make_cell("scale-1", 1), make_cell("scale-2", 2)]
        results = await run_scripted_matrix(cells, SEEDS, tmp_path)

        table = render_table(results)
        assert "scale-1" in table
        assert "scale-2" in table
        assert "recall" in table

        charts = write_scaling_charts(results, tmp_path)
        assert len(charts) == 2
        for chart in charts:
            assert chart.exists()
            assert chart.read_text(encoding="utf-8").startswith("<svg")
