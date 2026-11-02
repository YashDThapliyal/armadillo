"""The settings object must reject bad values and must never reveal secrets when printed."""

import pytest
from pydantic import ValidationError

from phalanx.config import Settings


def test_defaults_load_with_no_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PHALANX_DATABASE_URL", raising=False)
    settings = Settings()
    assert settings.heartbeat_interval_s < settings.lease_duration_s


def test_environment_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_LEASE_DURATION_S", "7.5")
    assert Settings().lease_duration_s == 7.5


def test_non_positive_lease_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_LEASE_DURATION_S", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_negative_budget_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_RUN_BUDGET_USD", "-1")
    with pytest.raises(ValidationError):
        Settings()


def test_api_keys_do_not_appear_in_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test-do-not-print")
    assert "sk-test-do-not-print" not in repr(Settings())


def test_settings_are_immutable() -> None:
    settings = Settings()
    with pytest.raises(ValidationError):
        settings.max_task_attempts = 99  # type: ignore[misc]
