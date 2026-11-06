"""A run's routing policy is immutable across workers, retries, and resumptions."""

import json
from pathlib import Path

import pytest

from phalanx.core.types import RunId
from phalanx.db import open_database
from phalanx.llm.interface import ModelRole, Provider
from phalanx.llm.router import Route, load_routing_config
from phalanx.llm.snapshot import freeze_routing, routing_fingerprint

from .conftest import COMMAND_TIMEOUT_S, CONNECT_TIMEOUT_S

pytestmark = pytest.mark.integration

ROUTING = Path(__file__).resolve().parents[2] / "config" / "routing.yaml"
RUN = RunId("routing-frozen")


async def test_first_worker_freezes_routing_and_restart_uses_it(migrated_dsn: str) -> None:
    database = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=2,
        connect_timeout_s=CONNECT_TIMEOUT_S,
        command_timeout_s=COMMAND_TIMEOUT_S,
        acquire_timeout_s=CONNECT_TIMEOUT_S,
        close_timeout_s=CONNECT_TIMEOUT_S,
    )
    try:
        async with database.connection() as conn:
            await conn.execute(
                "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, 'minimal', 7, 5)",
                RUN,
            )
        loaded = load_routing_config(ROUTING)
        original = loaded.model_copy(
            update={
                "task_types": {
                    "probe": Route(provider=Provider.OPENAI, model="gpt-6.1-sol")
                }
            }
        )
        frozen = await freeze_routing(database, RUN, original)

        changed = original.model_copy(
            update={
                "task_types": {
                    "probe": Route(provider=Provider.OPENROUTER, model="z-ai/glm-5.3")
                }
            }
        )
        restarted = await freeze_routing(database, RUN, changed)

        assert restarted == frozen == original
        assert restarted.roles[ModelRole.SPECIALIST].model == "gpt-6.1-sol"
        assert restarted.task_types["probe"].model == "gpt-6.1-sol"
        async with database.connection() as conn:
            row = await conn.fetchrow(
                "SELECT routing_hash, routing_config FROM runs WHERE id = $1", RUN
            )
        assert row is not None
        assert row["routing_hash"] == routing_fingerprint(original)
        stored = json.loads(row["routing_config"])
        assert stored["roles"]["specialist"]["model"] == "gpt-6.1-sol"
        assert stored["task_types"]["probe"]["model"] == "gpt-6.1-sol"
    finally:
        await database.close()
