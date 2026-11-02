"""Loading scenario files: every way a file can be bad is one typed error with a useful message."""

from __future__ import annotations

from pathlib import Path

import pytest

from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.types import Capability
from phalanx.sim.loader import load_scenario

MINIMAL = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"


def _write(tmp_path: Path, content: str | bytes) -> Path:
    path = tmp_path / "scenario.yaml"
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    return path


def test_loads_a_valid_scenario() -> None:
    scenario = load_scenario(MINIMAL)
    assert scenario.name == "minimal"
    assert scenario.crown_jewel.capability == Capability("access:customer-db")


def test_accepts_a_string_path() -> None:
    assert load_scenario(str(MINIMAL)).name == "minimal"


def test_missing_file_names_the_path(tmp_path: Path) -> None:
    missing = tmp_path / "nope.yaml"
    with pytest.raises(ScenarioInvalidError, match=r"nope\.yaml"):
        load_scenario(missing)


def test_directory_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ScenarioInvalidError, match="cannot read"):
        load_scenario(tmp_path)


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("name: [unclosed", id="syntax"),
        pytest.param("when: 2001-13-45\n", id="impossible-date"),
        pytest.param(b"name: \xff\xfe\n", id="not-utf8"),
        pytest.param("[" * 5000, id="too-deep"),
    ],
)
def test_unparseable_file_is_a_scenario_error(tmp_path: Path, content: str | bytes) -> None:
    with pytest.raises(ScenarioInvalidError, match=r"scenario\.yaml"):
        load_scenario(_write(tmp_path, content))


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("", id="empty"),
        pytest.param("- just\n- a list\n", id="not-a-mapping"),
        pytest.param("name: x\n", id="missing-fields"),
        pytest.param("&a {name: *a}\n", id="recursive-alias"),
    ],
)
def test_wrong_shape_is_a_scenario_error(tmp_path: Path, content: str) -> None:
    with pytest.raises(ScenarioInvalidError, match="failed validation"):
        load_scenario(_write(tmp_path, content))


def test_validation_failure_says_what_is_wrong(tmp_path: Path) -> None:
    text = MINIMAL.read_text(encoding="utf-8").replace("host: db-01", "host: nobody")
    with pytest.raises(ScenarioInvalidError, match="crown jewel host"):
        load_scenario(_write(tmp_path, text))
