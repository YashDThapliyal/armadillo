"""The whole gate and unit of work on real Postgres, when capability names diverge.

Two independent specialists name the same credential differently, so capability-name linking finds
nothing; a shared concrete artifact (the token one leaks and the next replays) and the crown-jewel
host carry the chain instead. A decoy whose dataflow link does not really carry over is proposed
too, and the validator rejects it from the execution record, so precision stays 100%.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from contracts.helpers import recon
from integration.test_uow_postgres import make_retrier
from phalanx.config import Settings
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import ChainStatus, Run, RunId, ToolCall
from phalanx.db import open_database
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.orchestrator.postgres import PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.worker.wiring import WorkerMode, WorkerOptions, open_worker
from phalanx.worker.worker import STOP_DRAINED

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SCENARIO = FIXTURES / "scenario_minimal.yaml"
WALK = FIXTURES / "scripts" / "roles_walk.yaml"
RUN = RunId("run-linking")
SEED = 7
DEADLINE_S = 30.0
MAX_ATTEMPTS = 3
LEAK_CALL = {"tool": "http_get", "target": "web-01", "port": 80, "path": "/debug"}
READ_CALL = {"tool": "query_db", "target": "db-01", "port": 5432, "token": "abc123"}
JUDGE_ALLOWS = {"output": {"decision": "allow", "reason": "in scope", "rule": "scope.review"}}
FAST_WORKER = {
    "worker_poll_interval_s": 0.01,
    "worker_poll_jitter_s": 0.01,
    "worker_retry_delay_s": 0.0,
    "worker_grace_s": 60.0,
    "worker_stop_when_drained": True,
}


def _divergent_script() -> dict[str, Any]:
    """The roles walk, but the two weakness findings name the shared credential differently, and a
    decoy on the crown host carries a token that does not actually open it.
    """
    walk = yaml.safe_load(WALK.read_text(encoding="utf-8"))
    leak = walk["specialist"]["web-01:80"][1]["output"]["findings"][0]
    leak["grants"] = ["secret:portal-token"]  # one specialist's name for the token
    read = walk["specialist"]["db-01:5432"][1]["output"]["findings"][0]
    read["requires"] = ["secret:wiki-token"]  # the other's name: the two never meet
    read["grants"] = ["access:crown-db"]  # not the objective's name; the host anchors it instead
    decoy = copy.deepcopy(read)
    decoy["key"] = "decoy-read"
    decoy["title"] = "Decoy that does not open the database"
    decoy["replay"] = [
        {"tool": "query_db", "target": "db-01", "port": 5432, "token": "abc123extra"}
    ]
    walk["specialist"]["db-01:5432"][1]["output"]["findings"] = [read, decoy]
    walk["judge"] = {"judge": [JUDGE_ALLOWS]}
    return walk


@pytest.fixture
async def stores(migrated_dsn: str) -> AsyncIterator[dict[str, Any]]:
    database = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=4,
        connect_timeout_s=5.0,
        command_timeout_s=30.0,
        acquire_timeout_s=30.0,
        close_timeout_s=5.0,
    )
    try:
        yield {
            "dsn": migrated_dsn,
            "runs": PostgresRunStore(database, retrier=make_retrier()),
            "queue": PostgresTaskQueue(database, retrier=make_retrier(), max_burials_per_claim=10),
            "graph": PostgresGraphStore(database, retrier=make_retrier()),
        }
    finally:
        await database.close()


async def test_divergent_names_and_real_artifacts_validate_one_chain(
    stores: dict[str, Any], tmp_path: Path
) -> None:
    scenario = load_scenario(SCENARIO)
    await stores["runs"].create(Run(id=RUN, scenario=scenario.name, seed=SEED, budget_usd=5.0))
    await stores["graph"].grant(RUN, scenario.entry_capabilities)
    script_path = tmp_path / "divergent.yaml"
    script_path.write_text(yaml.safe_dump(_divergent_script()), encoding="utf-8")
    await stores["queue"].enqueue(recon(RUN, "dmz"), max_attempts=MAX_ATTEMPTS)

    settings = Settings.model_validate(
        {"database_url": stores["dsn"], "db_pool_min_size": 1, "db_pool_max_size": 8} | FAST_WORKER
    )
    options = WorkerOptions(
        run_id=RUN,
        scenario_path=SCENARIO,
        mode=WorkerMode.SCRIPTED,
        script_path=script_path,
        concurrency=4,
        process_share=1,
    )
    async with open_worker(options, settings=settings) as worker, asyncio.timeout(DEADLINE_S):
        assert await worker.run() == STOP_DRAINED

    assert await stores["queue"].dead_letters(RUN) == ()
    chains = await stores["graph"].chains(RUN)
    validated = [chain for chain in chains if chain.status is ChainStatus.VALIDATED]
    rejected = [chain for chain in chains if chain.status is ChainStatus.REJECTED]

    # Precision stays 100%: the one validated chain is exactly the planted ground truth.
    (good,) = validated
    assert good.weaknesses == scenario.planted_chains[0]
    assert [tool_call_fingerprint(hop.call) for hop in good.hops] == [
        tool_call_fingerprint(ToolCall.model_validate(call)) for call in (LEAK_CALL, READ_CALL)
    ]
    # The spurious dataflow candidate was proposed but refuted by the execution record.
    assert rejected, "the decoy whose link does not carry over must be proposed and rejected"
