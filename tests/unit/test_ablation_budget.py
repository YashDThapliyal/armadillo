"""The fail-closed cumulative per-provider budget guard for the ablation matrix."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pytest

from phalanx.core.errors import BudgetExhaustedError
from phalanx.llm.router import load_routing_config

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
ab = importlib.import_module("evals.ablation_budget")

CONFIG = REPO / "config" / "eval"
GPT = load_routing_config(CONFIG / "gpt_only.yaml")
MIXED = load_routing_config(CONFIG / "mixed.yaml")
GLM = load_routing_config(CONFIG / "glm_only.yaml")


def _record(**role_usd: float) -> dict:
    return {"tokens_by_role": {role: {"usd": f"{usd}"} for role, usd in role_usd.items()}}


def test_providers_drawn_matches_the_config() -> None:
    assert ab.providers_drawn(GPT) == {"openai"}
    assert ab.providers_drawn(MIXED) == {"openai", "zai"}
    assert ab.providers_drawn(GLM) == {"zai"}


def test_provider_spend_attributes_roles_to_their_route() -> None:
    spend = ab.provider_spend(_record(recon=0.10, specialist=0.50, judge=0.04), MIXED)
    # In mixed, specialist is zai; recon and judge are openai.
    assert float(spend["zai"]) == pytest.approx(0.50)
    assert float(spend["openai"]) == pytest.approx(0.14)


def test_admit_refuses_before_a_run_could_exceed_a_provider_allowance(tmp_path: Path) -> None:
    budget = ab.CumulativeBudget(tmp_path / "tally.json", {"zai": 12.0, "openai": 30.0})
    budget.record(
        _record(recon=4.0, specialist=4.0, chainer=4.0, validator=4.0, judge=4.0, baseline=4.0), GLM
    )
    # zai cumulative is now $24 > $12 would already be over; but check admission of a NEW glm run:
    with pytest.raises(BudgetExhaustedError, match="zai"):
        budget.admit(GLM, run_cap_usd=5.0)


def test_admit_requires_full_cap_headroom_not_just_a_positive_balance(tmp_path: Path) -> None:
    budget = ab.CumulativeBudget(tmp_path / "t.json", {"zai": 12.0})
    budget.record(_record(specialist=8.0, recon=0.0), GLM)  # $8 of $12 used; $4 remains
    # A $5-cap run has a positive balance ($4) but NOT full-cap headroom, so it is refused.
    with pytest.raises(BudgetExhaustedError):
        budget.admit(GLM, run_cap_usd=5.0)
    # A $4-cap run exactly fits.
    budget.admit(GLM, run_cap_usd=4.0)


def test_a_gpt_only_run_never_touches_the_zai_allowance(tmp_path: Path) -> None:
    budget = ab.CumulativeBudget(tmp_path / "t.json", {"zai": 1.0, "openai": 30.0})
    # Even with almost no zai allowance, a GPT-only run is admitted (it draws no zai).
    budget.admit(GPT, run_cap_usd=9.0)
    budget.record(_record(recon=3.0, specialist=3.0), GPT)
    assert float(budget.remaining("zai")) == pytest.approx(1.0)
    assert float(budget.remaining("openai")) == pytest.approx(24.0)


def test_admit_refuses_a_provider_with_no_allowance(tmp_path: Path) -> None:
    budget = ab.CumulativeBudget(tmp_path / "t.json", {"openai": 30.0})  # no zai allowance
    with pytest.raises(BudgetExhaustedError, match="no cumulative allowance"):
        budget.admit(GLM, run_cap_usd=1.0)


def test_the_tally_persists_across_instances(tmp_path: Path) -> None:
    path = tmp_path / "t.json"
    first = ab.CumulativeBudget(path, {"zai": 12.0})
    first.record(_record(specialist=2.5), GLM)
    reloaded = ab.CumulativeBudget(path, {"zai": 12.0})
    assert float(reloaded.remaining("zai")) == pytest.approx(9.5)
