"""The specialist prompt activates incremental checkpointing, model-agnostically, and a combined
findings+action step parses the same for any provider."""

from __future__ import annotations

import json

from phalanx.agents.prompts import CHECKPOINT_RULE, specialist_prompt
from phalanx.agents.types import AgentStep
from phalanx.llm.client import strict_schema


def test_specialist_prompt_instructs_incremental_checkpointing() -> None:
    prompt = specialist_prompt("web")
    assert CHECKPOINT_RULE in prompt
    # The three behaviours: keep going, checkpoint alongside an action, conclude with no action.
    assert "ALONGSIDE your next action" in prompt
    assert "return your findings with no action" in prompt
    assert "Cite only evidence that already exists" in prompt
    assert "Report a finding once" in prompt


def test_specialist_prompt_stays_scenario_agnostic() -> None:
    prompt = specialist_prompt("web").lower()
    for leak in ("acme", "dockside", "meridian", "ci-runner", "x-acme", "build-ingress", "mf-7731"):
        assert leak not in prompt


def test_a_combined_step_parses_the_same_for_any_provider() -> None:
    """Providers return raw text that the shared structured client validates against this one
    schema (StructuredClient.complete), so a findings+action step parses identically for GPT and
    GLM. The schema keeps both fields optional, so any provider may emit the combined step."""
    combined = json.dumps(
        {
            "rationale": "save the finding, keep going",
            "action": {"tool": "scan", "target": "host-1"},
            "findings": [],
        }
    )
    step = AgentStep.model_validate_json(combined)
    assert step.action is not None
    assert step.findings == ()
    assert step.checkpoints is True

    schema = strict_schema(AgentStep.model_json_schema())
    assert {"rationale", "action", "findings"} <= set(schema["required"])
    assert "oneOf" not in json.dumps(schema)  # nothing forbids both at the provider boundary
