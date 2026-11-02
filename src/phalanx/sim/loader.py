"""Reads a scenario file. Every way a file can be bad becomes one typed error naming the file."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import ValidationError

from phalanx.core.errors import ScenarioInvalidError
from phalanx.sim.schema import Scenario


def load_scenario(path: str | Path) -> Scenario:
    """Load and validate a scenario, raising ``ScenarioInvalidError`` if anything is wrong."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ScenarioInvalidError(f"cannot read scenario file {path}: {exc}") from exc
    try:
        data = yaml.safe_load(text)
    # PyYAML raises ValueError for an impossible date, and RecursionError for very deep nesting.
    except (yaml.YAMLError, ValueError, RecursionError) as exc:
        raise ScenarioInvalidError(f"scenario file {path} is not valid YAML: {exc}") from exc
    try:
        return Scenario.model_validate(data)
    except ValidationError as exc:
        raise ScenarioInvalidError(f"scenario file {path} failed validation: {exc}") from exc
