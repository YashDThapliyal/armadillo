"""Start or resume a run: ``python -m phalanx.orchestrator {start,resume} --run-id ...``.

Resuming needs the scenario file too, because a run records its scenario by name. The name is
checked against the file, and everything else comes from the run's row.

SIGTERM and SIGINT stop supervising and exit 0 with the run still running, ready to resume.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import signal
import sys
from collections.abc import Sequence
from pathlib import Path

from phalanx.benchmark.provenance import build_run_provenance
from phalanx.config import InvalidSettingsError, Settings, load_settings
from phalanx.core.errors import PhalanxError
from phalanx.core.types import RunId, RunStatus
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.orchestrator.orchestrator import Orchestrator, OrchestratorConfig, OrchestratorStores
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario

logger = logging.getLogger("phalanx.orchestrator")

EXIT_OK = 0
EXIT_ERROR = 1
DEFAULT_POLL_INTERVAL_S = 1.0
DEFAULT_BUDGET_FLOOR_USD = 0.0
# Only the orchestrator's own reads of the event log use it, and those never stream.
EVENT_STREAM_BATCH = 100


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m phalanx.orchestrator", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start", help="seed a run, then supervise it")
    resume = commands.add_parser("resume", help="supervise a run that was already started")
    for command in (start, resume):
        command.add_argument("--run-id", required=True)
        command.add_argument("--scenario", required=True, type=Path)
        command.add_argument("--poll-interval-s", type=float, default=DEFAULT_POLL_INTERVAL_S)
        command.add_argument("--budget-floor-usd", type=float, default=DEFAULT_BUDGET_FLOOR_USD)
    start.add_argument("--seed", required=True, type=int)
    start.add_argument("--budget-usd", type=float, help="defaults to the configured run budget")
    return parser


def _build(database: Database, settings: Settings, args: argparse.Namespace) -> Orchestrator:
    retrier = Retrier(
        max_attempts=settings.db_retry_attempts,
        base_delay_s=settings.db_retry_backoff_base_s,
        max_delay_s=settings.db_retry_backoff_max_s,
        rng=random.Random(),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )
    stores = OrchestratorStores(
        runs=PostgresRunStore(database, retrier=retrier),
        queue=PostgresTaskQueue(
            database, retrier=retrier, max_burials_per_claim=settings.queue_max_burials_per_claim
        ),
        graph=PostgresGraphStore(database, retrier=retrier),
        events=PostgresEventLog(database, retrier=retrier, stream_batch=EVENT_STREAM_BATCH),
        ledger=PostgresBudgetLedger(database.pool, command_timeout_s=settings.db_command_timeout_s),
        facts=PostgresRunFacts(database, retrier=retrier),
    )
    config = OrchestratorConfig(
        poll_interval_s=args.poll_interval_s,
        max_task_attempts=settings.max_task_attempts,
        budget_floor_usd=args.budget_floor_usd,
    )
    return Orchestrator(
        load_scenario(args.scenario),
        stores,
        config,
        sleep=asyncio.sleep,
        provenance=build_run_provenance(args.scenario),
    )


async def _drive(
    orchestrator: Orchestrator, settings: Settings, args: argparse.Namespace
) -> RunStatus:
    run_id = RunId(args.run_id)
    if args.command == "start":
        budget_usd = settings.run_budget_usd if args.budget_usd is None else args.budget_usd
        await orchestrator.seed_run(run_id, seed=args.seed, budget_usd=budget_usd)
    return await orchestrator.supervise(run_id)


async def _supervise_until_signalled(
    database: Database, settings: Settings, args: argparse.Namespace
) -> int:
    orchestrator = _build(database, settings, args)
    work = asyncio.create_task(_drive(orchestrator, settings, args))
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for signum in signals:
        loop.add_signal_handler(signum, work.cancel)
    try:
        status = await work
    except asyncio.CancelledError:
        logger.info("stopped by signal, run %s can be resumed", args.run_id)
        return EXIT_OK
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)
    logger.info("run %s finished: %s", args.run_id, status.value)
    return EXIT_ERROR if status is RunStatus.FAILED else EXIT_OK


async def _run(settings: Settings, args: argparse.Namespace) -> int:
    database = await open_database(
        settings.database_url.get_secret_value(),
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        connect_timeout_s=settings.db_connect_timeout_s,
        command_timeout_s=settings.db_command_timeout_s,
        acquire_timeout_s=settings.db_pool_acquire_timeout_s,
        close_timeout_s=settings.db_pool_close_timeout_s,
    )
    try:
        return await _supervise_until_signalled(database, settings, args)
    finally:
        await database.close()


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO)
    args = _parser().parse_args(argv)
    try:
        return asyncio.run(_run(load_settings(), args))
    except (PhalanxError, InvalidSettingsError, ValueError) as error:
        logger.error("orchestrator stopped: %s", error)  # noqa: TRY400 - the message is the report
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
