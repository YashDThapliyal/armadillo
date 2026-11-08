"""Budget-ledger accounting and the frozen routing prices PhalanxBench evaluations bill against.

These are deterministic and make no provider calls. They prove the ledger math, conservative
treatment of cached and unknown usage, hard-cap enforcement before a request, settlement/release,
and that the committed GPT and GLM routes and prices stay exactly as frozen.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from phalanx.core.errors import BudgetExhaustedError
from phalanx.core.types import Reservation, RunId
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import ModelPrice
from phalanx.llm.interface import Provider, Usage
from phalanx.llm.router import load_routing_config

ROUTING = Path(__file__).resolve().parents[2] / "config" / "routing.yaml"
RUN = RunId("run-ledger")


def _reservation(ident: str, amount: float) -> Reservation:
    return Reservation(id=ident, run_id=RUN, amount_usd=amount, role="specialist", model="m")


def test_cost_is_the_sum_of_input_and_output_rates() -> None:
    price = ModelPrice(input_usd_per_mtok=1.40, output_usd_per_mtok=4.40)
    assert price.cost_usd(input_tokens=1_000_000, output_tokens=0) == Decimal("1.40")
    assert price.cost_usd(input_tokens=0, output_tokens=1_000_000) == Decimal("4.40")
    assert price.cost_usd(input_tokens=500_000, output_tokens=250_000) == Decimal("1.80")


def test_cached_input_is_billed_at_the_full_input_rate_conservatively() -> None:
    """The price model has no cached-input rate: cost depends only on input and output token
    counts, so input a provider served from cache is still charged at the full input rate. That
    over-estimates real spend (e.g. z.ai bills cached input far cheaper), which is the safe
    direction for a hard cap -- a cheaper cached rate could only loosen it."""
    price = ModelPrice(input_usd_per_mtok=1.40, output_usd_per_mtok=4.40)
    assert not hasattr(price, "cached_input_usd_per_mtok")
    # Whether those 800k input tokens were fresh or cache reads, Usage carries one input count and
    # the charge is identical and conservative.
    assert price.cost_usd(input_tokens=800_000, output_tokens=0) == Decimal("1.12")


def test_long_prompt_tier_applies_only_above_its_threshold() -> None:
    spec = load_routing_config(ROUTING).models["gpt-6.1-sol"]
    assert spec.long_prompt is not None
    below = spec.cost_usd(input_tokens=spec.long_prompt.above_input_tokens, output_tokens=0)
    above = spec.cost_usd(input_tokens=spec.long_prompt.above_input_tokens + 1, output_tokens=0)
    # One more input token crosses into the long-prompt rate ($2 -> $4 per Mtok).
    assert above > below


async def test_hard_cap_refuses_a_reservation_before_the_request() -> None:
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=1.00)
    await ledger.reserve(_reservation("a", 0.60), expires_in_s=300)
    with pytest.raises(BudgetExhaustedError):
        await ledger.reserve(_reservation("b", 0.60), expires_in_s=300)
    snap = await ledger.snapshot(RUN)
    assert snap.reserved_usd == pytest.approx(0.60)
    assert snap.spent_usd == pytest.approx(0.0)


async def test_settlement_charges_actual_and_releases_the_reservation() -> None:
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=1.00)
    await ledger.reserve(_reservation("a", 0.60), expires_in_s=300)
    await ledger.settle("a", usage=Usage(input_tokens=1, output_tokens=1, cost_usd=0.10))
    snap = await ledger.snapshot(RUN)
    assert snap.reserved_usd == pytest.approx(0.0)
    assert snap.spent_usd == pytest.approx(0.10)
    # The released headroom is usable again.
    await ledger.reserve(_reservation("b", 0.80), expires_in_s=300)


async def test_unsettled_reservation_stays_charged_in_full_when_usage_is_unknown() -> None:
    """A call whose outcome never settles (crash, timeout) keeps its conservative reserved amount
    charged on expiry, so unknown usage is never under-counted against the cap."""
    now = [0.0]
    ledger = MemoryBudgetLedger(clock=lambda: now[0])
    ledger.add_run(RUN, budget_usd=1.00)
    await ledger.reserve(_reservation("a", 0.60), expires_in_s=1.0)
    now[0] = 2.0  # the reservation's TTL has passed with no settlement
    assert await ledger.expire(RUN) == 1
    snap = await ledger.snapshot(RUN)
    assert snap.spent_usd == pytest.approx(0.60)
    assert snap.reserved_usd == pytest.approx(0.0)


def test_input_byte_bound_is_pinned_to_one_for_conservative_estimation() -> None:
    accounting = load_routing_config(ROUTING).accounting
    # One byte per token is the upper bound for byte tokenizers, so a request's reserved input is
    # never estimated below what it could cost; a positive framing margin is added on top.
    assert accounting.input_bytes_per_token == 1
    assert accounting.framing_margin_tokens >= 1


def test_the_committed_routes_and_prices_are_frozen() -> None:
    config = load_routing_config(ROUTING)
    gpt = config.models["gpt-6.1-sol"]
    assert (gpt.input_usd_per_mtok, gpt.output_usd_per_mtok) == (2.00, 10.00)
    assert gpt.long_prompt is not None
    long = gpt.long_prompt
    assert (long.input_usd_per_mtok, long.output_usd_per_mtok) == (4.00, 15.00)
    # Every role runs on the strong OpenAI model; GLM is never a role primary in the frozen config.
    for route in config.roles.values():
        assert (route.provider, route.model) == (Provider.OPENAI, "gpt-6.1-sol")
    glm_routes = [r for r in config.all_routes() if r.model == "z-ai/glm-5.3"]
    assert glm_routes, "the GLM route is defined (as failover)"
    assert all(r.provider is Provider.OPENROUTER for r in glm_routes)
    assert "z-ai/glm-5.3" not in {r.model for r in config.roles.values()}
    # The GLM slot's current ledger price is the OpenRouter-style rate, not z.ai-direct.
    glm = config.models["z-ai/glm-5.3"]
    assert (glm.input_usd_per_mtok, glm.output_usd_per_mtok) == (0.08, 3.60)
