"""The settings object must reject bad values and must never reveal secrets when printed."""

import os

import pytest
from pydantic import ValidationError

from phalanx.config import InvalidSettingsError, Settings, load_settings


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate each test from whatever the developer's shell has exported."""
    for name in os.environ:
        if name.startswith("PHALANX_") or name in {"ANTHROPIC_API_KEY", "OPENAI_API_KEY"}:
            monkeypatch.delenv(name)


def test_defaults_load_with_no_environment() -> None:
    settings = Settings()
    assert settings.heartbeat_interval_s < settings.lease_duration_s


def test_environment_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_LEASE_DURATION_S", "45")
    assert Settings().lease_duration_s == 45.0


def test_non_positive_lease_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_LEASE_DURATION_S", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_negative_budget_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_RUN_BUDGET_USD", "-1")
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize(
    ("lease", "heartbeat"),
    [("7.5", "10"), ("10", "10")],
    ids=["heartbeat-longer-than-lease", "heartbeat-equal-to-lease"],
)
def test_heartbeat_must_be_shorter_than_lease(
    monkeypatch: pytest.MonkeyPatch, lease: str, heartbeat: str
) -> None:
    monkeypatch.setenv("PHALANX_LEASE_DURATION_S", lease)
    monkeypatch.setenv("PHALANX_HEARTBEAT_INTERVAL_S", heartbeat)
    with pytest.raises(ValidationError, match="heartbeat_interval_s"):
        Settings()


@pytest.mark.parametrize(
    "name",
    [
        "PHALANX_DB_CONNECT_TIMEOUT_S",
        "PHALANX_DB_COMMAND_TIMEOUT_S",
        "PHALANX_LEASE_DURATION_S",
        "PHALANX_HEARTBEAT_INTERVAL_S",
        "PHALANX_LLM_REQUEST_TIMEOUT_S",
        "PHALANX_LLM_BACKOFF_BASE_S",
        "PHALANX_LLM_BACKOFF_MAX_S",
        "PHALANX_JUDGE_TIMEOUT_S",
        "PHALANX_RUN_BUDGET_USD",
    ],
)
@pytest.mark.parametrize("value", ["inf", "nan"])
def test_durations_and_budgets_must_be_finite(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        Settings()


def test_pool_minimum_cannot_exceed_maximum(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_DB_POOL_MIN_SIZE", "21")
    monkeypatch.setenv("PHALANX_DB_POOL_MAX_SIZE", "20")
    with pytest.raises(ValidationError, match="db_pool_min_size"):
        Settings()


def test_backoff_base_cannot_exceed_maximum(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PHALANX_LLM_BACKOFF_BASE_S", "60")
    monkeypatch.setenv("PHALANX_LLM_BACKOFF_MAX_S", "30")
    with pytest.raises(ValidationError, match="llm_backoff_base_s"):
        Settings()


def test_api_keys_do_not_appear_in_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test-do-not-print")
    assert "sk-test-do-not-print" not in repr(Settings())


def test_settings_are_immutable() -> None:
    settings = Settings()
    with pytest.raises(ValidationError):
        settings.max_task_attempts = 99  # type: ignore[misc]


def test_validation_errors_do_not_reveal_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-do-not-print")
    monkeypatch.setenv("PHALANX_DATABASE_URL", "postgresql://u:db-password-do-not-print@h/d")
    monkeypatch.setenv("PHALANX_HEARTBEAT_INTERVAL_S", "30")
    with pytest.raises(ValidationError) as caught:
        Settings()
    assert "do-not-print" not in str(caught.value)


def test_load_settings_error_has_no_structured_input(monkeypatch: pytest.MonkeyPatch) -> None:
    """``ValidationError.errors()`` keeps raw input, so the entrypoint must not surface it."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-do-not-print")
    monkeypatch.setenv("PHALANX_HEARTBEAT_INTERVAL_S", "30")
    with pytest.raises(InvalidSettingsError) as caught:
        load_settings()
    assert "do-not-print" not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__
