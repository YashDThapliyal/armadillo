"""The planted total counts only what an agent may use, whichever host triggers it."""

from pathlib import Path

from phalanx.core.types import HostId
from phalanx.orchestrator.orchestrator import _usable_weaknesses
from phalanx.sim.loader import load_scenario

MINIMAL = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"


def test_a_weakness_on_an_excluded_host_does_not_count() -> None:
    """A trigger on an in-scope host must not launder a flaw on an excluded one into the total."""
    scenario = load_scenario(MINIMAL)
    laundered = scenario.weaknesses[-1].model_copy(update={"host_id": HostId("vendor-01")})
    changed = scenario.model_copy(update={"weaknesses": (*scenario.weaknesses[:-1], laundered)})
    assert _usable_weaknesses(changed) == (scenario.weaknesses[0],)
