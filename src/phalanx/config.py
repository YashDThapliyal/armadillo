"""The one typed settings object. Every tunable lives here; there are no magic numbers elsewhere.

Settings are loaded explicitly via ``Settings()`` at a process entrypoint and passed down.
Nothing in this module caches an instance, so there is no hidden singleton.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Self

from pydantic import (
    Field,
    NonNegativeInt,
    PositiveInt,
    SecretStr,
    ValidationError,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

# allow_inf_nan=False matters: an "inf" timeout or budget would silently remove the limit.
Seconds = Annotated[float, Field(gt=0, allow_inf_nan=False)]
SecondsOrZero = Annotated[float, Field(ge=0, allow_inf_nan=False)]
Dollars = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class Settings(BaseSettings):
    """Runtime configuration, read from ``PHALANX_*`` environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="PHALANX_",
        frozen=True,
        extra="forbid",
        hide_input_in_errors=True,  # validation errors would otherwise print raw API keys
    )

    # Postgres
    database_url: SecretStr = SecretStr("postgresql://phalanx:phalanx@localhost:5432/phalanx")
    db_pool_min_size: PositiveInt = 2
    db_pool_max_size: PositiveInt = 20
    db_connect_timeout_s: Seconds = 5.0
    db_command_timeout_s: Seconds = 10.0
    db_pool_acquire_timeout_s: Seconds = 10.0
    db_pool_close_timeout_s: Seconds = 5.0
    db_retry_attempts: PositiveInt = 4
    db_retry_backoff_base_s: Seconds = 0.05
    db_retry_backoff_max_s: Seconds = 2.0
    migrations_dir: Path = Path("migrations")

    # Task queue
    lease_duration_s: Seconds = 30.0
    heartbeat_interval_s: Seconds = 10.0
    max_task_attempts: PositiveInt = 3
    queue_max_burials_per_claim: PositiveInt = 50

    # Agents and budgets
    agent_step_limit: PositiveInt = 30
    max_concurrent_agents: PositiveInt = 100
    run_budget_usd: Dollars = 5.0
    # Total spend across a whole eval or stress matrix, separate from the per-run cap above.
    eval_total_budget_usd: Dollars = 25.0

    # Worker processes. ``worker_chain_max_hops`` counts findings, and a finding is one hop per
    # replay call, so ``worker_max_replay_calls_per_finding`` sizes the step budget.
    worker_grace_s: SecondsOrZero = 25.0
    worker_poll_interval_s: Seconds = 0.5
    worker_poll_jitter_s: SecondsOrZero = 0.25
    worker_settle_timeout_s: Seconds = 5.0
    worker_retry_delay_s: SecondsOrZero = 5.0
    worker_max_finding_reprompts: NonNegativeInt = 2
    worker_max_coalesce_attempts: PositiveInt = 3
    worker_event_stream_batch: PositiveInt = 100
    worker_agent_max_output_tokens: PositiveInt = 4096
    # Recon maps a whole zone in one structured response, so a many-host zone (the internal zone
    # has 24) overflows the generic worker budget and truncates. Recon alone gets a larger budget.
    worker_recon_max_output_tokens: PositiveInt = 12288
    worker_judge_max_output_tokens: PositiveInt = 1024
    worker_chain_max_hops: PositiveInt = 6
    worker_max_replay_calls_per_finding: PositiveInt = 3
    worker_routing_path: Path = Path("config/routing.yaml")
    # Off under an orchestrator, which adds the final chain search once the queue has drained.
    worker_stop_when_drained: bool = False

    # Model calls. Keys are unprefixed because that is what the provider SDKs and users expect.
    anthropic_api_key: SecretStr | None = Field(default=None, validation_alias="ANTHROPIC_API_KEY")
    openai_api_key: SecretStr | None = Field(default=None, validation_alias="OPENAI_API_KEY")
    openrouter_api_key: SecretStr | None = Field(
        default=None, validation_alias="OPENROUTER_API_KEY"
    )
    zai_api_key: SecretStr | None = Field(default=None, validation_alias="Z_AI_API_KEY")
    llm_request_timeout_s: Seconds = 60.0
    llm_max_retries: PositiveInt = 5
    llm_backoff_base_s: Seconds = 0.5
    llm_backoff_max_s: Seconds = 30.0
    llm_malformed_output_retries: PositiveInt = 2

    # Supervisor
    judge_timeout_s: Seconds = 30.0

    @model_validator(mode="after")
    def _check_cross_field_bounds(self) -> Self:
        if self.heartbeat_interval_s >= self.lease_duration_s:
            raise ValueError(
                "heartbeat_interval_s must be shorter than lease_duration_s, "
                "or a healthy worker loses its lease before its first renewal"
            )
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError("db_pool_min_size must not exceed db_pool_max_size")
        if self.llm_backoff_base_s > self.llm_backoff_max_s:
            raise ValueError("llm_backoff_base_s must not exceed llm_backoff_max_s")
        if self.db_retry_backoff_base_s > self.db_retry_backoff_max_s:
            raise ValueError("db_retry_backoff_base_s must not exceed db_retry_backoff_max_s")
        return self


class InvalidSettingsError(Exception):
    """Configuration is invalid. Carries field names and reasons, never the supplied values."""


def load_settings() -> Settings:
    """Build settings at a process entrypoint, dropping the error that holds raw secret inputs."""
    try:
        return Settings()
    except ValidationError as error:
        reasons = "; ".join(
            f"{'.'.join(str(part) for part in detail['loc']) or 'settings'}: {detail['msg']}"
            for detail in error.errors(
                include_input=False, include_url=False, include_context=False
            )
        )
    raise InvalidSettingsError(f"invalid settings: {reasons}")
