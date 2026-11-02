"""The one typed settings object. Every tunable lives here; there are no magic numbers elsewhere.

Settings are loaded explicitly via ``Settings()`` at a process entrypoint and passed down.
Nothing in this module caches an instance, so there is no hidden singleton.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import Field, PositiveFloat, PositiveInt, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

NonNegativeDollars = Annotated[float, Field(ge=0)]


class Settings(BaseSettings):
    """Runtime configuration, read from ``PHALANX_*`` environment variables."""

    model_config = SettingsConfigDict(env_prefix="PHALANX_", frozen=True, extra="forbid")

    # Postgres
    database_url: SecretStr = SecretStr("postgresql://phalanx:phalanx@localhost:5432/phalanx")
    db_pool_min_size: PositiveInt = 2
    db_pool_max_size: PositiveInt = 20
    db_connect_timeout_s: PositiveFloat = 5.0
    db_command_timeout_s: PositiveFloat = 10.0

    # Task queue
    lease_duration_s: PositiveFloat = 30.0
    heartbeat_interval_s: PositiveFloat = 10.0
    max_task_attempts: PositiveInt = 3

    # Agents and budgets
    agent_step_limit: PositiveInt = 20
    max_concurrent_agents: PositiveInt = 100
    run_budget_usd: NonNegativeDollars = 5.0

    # Model calls. Keys are unprefixed because that is what the provider SDKs and users expect.
    anthropic_api_key: SecretStr | None = Field(default=None, validation_alias="ANTHROPIC_API_KEY")
    openai_api_key: SecretStr | None = Field(default=None, validation_alias="OPENAI_API_KEY")
    llm_request_timeout_s: PositiveFloat = 60.0
    llm_max_retries: PositiveInt = 5
    llm_backoff_base_s: PositiveFloat = 0.5
    llm_backoff_max_s: PositiveFloat = 30.0
    llm_malformed_output_retries: PositiveInt = 2

    # Supervisor
    judge_timeout_s: PositiveFloat = 30.0
