"""Fail-closed cumulative per-provider budget for a sequential ablation matrix.

The router budget ledger hard-caps each run's TOTAL dollars (fail-closed, reservation-based). It
does not bound cumulative spend per provider across runs. This guard closes that gap for a
sequential matrix (no concurrent runs):

  * ``admit`` is called BEFORE launching a run. It refuses unless, for every provider that run may
    draw, the cumulative recorded spend plus the run's FULL per-run cap still fits the provider's
    allowance. Requiring full-cap headroom means even a run that spends its entire cap on one
    provider cannot breach the allowance -- it is admission control, not a mere balance check.
  * ``record`` is called AFTER a run, adding that run's settled per-provider spend (read from the
    durable run record, which survives the per-run database being dropped) to a persisted tally.

Combined with the per-run ledger (actual settled <= per-run cap), cumulative spend per provider is
bounded by its allowance. Providers draw from a run exactly when a role is routed to them.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

from phalanx.core.errors import BudgetExhaustedError
from phalanx.llm.router import RoutingConfig

_EPS = Decimal("0.000001")


def providers_drawn(routing: RoutingConfig) -> set[str]:
    """The providers a run under ``routing`` may bill, i.e. every role's provider."""
    return {route.provider.value for route in routing.roles.values()}


def provider_spend(run_record: dict[str, Any], routing: RoutingConfig) -> dict[str, Decimal]:
    """Settled USD per provider for one finished run, attributing each role's spend to its route."""
    role_provider = {role.value: route.provider.value for role, route in routing.roles.items()}
    spend: dict[str, Decimal] = {}
    for role, usage in (run_record.get("tokens_by_role") or {}).items():
        provider = role_provider.get(role)
        if provider is None:
            raise ValueError(f"run record role {role!r} is not in this routing config")
        spend[provider] = spend.get(provider, Decimal("0")) + Decimal(str(usage.get("usd", "0")))
    return spend


class CumulativeBudget:
    """A durable per-provider spend tally with fail-closed admission. Not thread/concurrency safe;
    the matrix must run sequentially."""

    def __init__(self, tally_path: Path, allowances_usd: dict[str, float]) -> None:
        self._path = tally_path
        self._allow = {p: Decimal(str(v)) for p, v in allowances_usd.items()}
        self._spent: dict[str, Decimal] = {}
        if tally_path.exists():
            self._spent = {
                p: Decimal(str(v)) for p, v in json.loads(tally_path.read_text()).items()
            }

    def remaining(self, provider: str) -> Decimal:
        return self._allow.get(provider, Decimal("0")) - self._spent.get(provider, Decimal("0"))

    def admit(self, routing: RoutingConfig, run_cap_usd: float) -> None:
        """Refuse (fail-closed) unless the next run's full cap fits every provider it may draw."""
        cap = Decimal(str(run_cap_usd))
        for provider in sorted(providers_drawn(routing)):
            if provider not in self._allow:
                raise BudgetExhaustedError(f"no cumulative allowance set for provider {provider!r}")
            if self._spent.get(provider, Decimal("0")) + cap > self._allow[provider] + _EPS:
                raise BudgetExhaustedError(
                    f"run (cap ${cap}) would exceed {provider!r} allowance "
                    f"${self._allow[provider]} (already ${self._spent.get(provider, Decimal('0'))})"
                )

    def record(self, run_record: dict[str, Any], routing: RoutingConfig) -> None:
        for provider, amount in provider_spend(run_record, routing).items():
            self._spent[provider] = self._spent.get(provider, Decimal("0")) + amount
        self._path.write_text(json.dumps({p: str(v) for p, v in self._spent.items()}))
