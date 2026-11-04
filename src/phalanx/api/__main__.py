"""``python -m phalanx.api``: serve the event log and the UI, on localhost unless told otherwise.

``--enable-chaos`` adds endpoints that start processes and kill them, and they answer only to this
machine: asking for them on any other interface is refused rather than warned about.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import signal
import sys
import tempfile
from collections.abc import Sequence
from ipaddress import ip_address
from pathlib import Path

import uvicorn

from phalanx.api.app import create_app
from phalanx.api.catalog import PostgresRunCatalog
from phalanx.api.config import LOOPBACK_HOSTS, ApiConfig
from phalanx.api.launcher import LaunchSpec, RunLauncher
from phalanx.api.processes import ChildRegistry
from phalanx.api.routes import ApiDeps
from phalanx.config import InvalidSettingsError, Settings, load_settings
from phalanx.core.errors import PhalanxError
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog

logger = logging.getLogger("phalanx.api")

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8000
# Read per poll per viewer, and held in memory until sent, so smaller than a worker's batch.
STREAM_READ_BATCH = 50
GRACEFUL_SHUTDOWN_S = 10
EXIT_OK = 0
EXIT_ERROR = 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m phalanx.api", description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--ui-dir", type=Path, default=Path("ui"))
    parser.add_argument(
        "--transcript-dir",
        type=Path,
        default=None,
        help="a saved run's log dir; its replay_script.json feeds the UI transcript panel",
    )
    parser.add_argument(
        "--allowed-host",
        action="append",
        default=[],
        help="an extra Host header value to accept, beyond localhost (repeatable)",
    )
    parser.add_argument(
        "--enable-chaos",
        action="store_true",
        help="allow starting scripted runs and killing their workers (loopback only)",
    )
    parser.add_argument(
        "--scenario", type=Path, default=Path("tests/fixtures/scenario_minimal.yaml")
    )
    parser.add_argument(
        "--script", type=Path, default=Path("tests/fixtures/scripts/swarm_minimal.yaml")
    )
    parser.add_argument("--pace-s", type=float, default=0.6, help="delay per scripted model call")
    return parser


def _is_loopback(host: str) -> bool:
    if host in LOOPBACK_HOSTS:
        return True
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def check_args(args: argparse.Namespace) -> None:
    """Refusals that need nothing started yet."""
    if args.enable_chaos and not _is_loopback(args.host):
        raise ValueError("--enable-chaos kills processes and may only bind to a loopback address")
    if not args.ui_dir.is_dir():
        raise ValueError(f"--ui-dir {args.ui_dir} is not a directory")
    if args.enable_chaos:
        for path in (args.scenario, args.script):
            if not path.is_file():
                raise ValueError(f"{path} does not exist")


def _retrier(settings: Settings) -> Retrier:
    return Retrier(
        max_attempts=settings.db_retry_attempts,
        base_delay_s=settings.db_retry_backoff_base_s,
        max_delay_s=settings.db_retry_backoff_max_s,
        rng=random.Random(),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


def _build_deps(
    database: Database, settings: Settings, args: argparse.Namespace, log_dir: Path
) -> ApiDeps:
    retrier = _retrier(settings)
    events = PostgresEventLog(database, retrier=retrier, stream_batch=STREAM_READ_BATCH)
    catalog = PostgresRunCatalog(database, retrier=retrier)
    config = ApiConfig(
        ui_dir=args.ui_dir,
        allowed_hosts=LOOPBACK_HOSTS | frozenset(args.allowed_host),
        transcript_dir=args.transcript_dir,
    )
    launcher = None
    if args.enable_chaos:
        spec = LaunchSpec(
            dsn=settings.database_url.get_secret_value(),
            scenario=args.scenario.resolve(),
            script=args.script.resolve(),
            working_dir=Path.cwd(),
            log_dir=log_dir,
            pace_s=args.pace_s,
        )
        launcher = RunLauncher(spec, ChildRegistry(), catalog, events)
    return ApiDeps(events=events, catalog=catalog, config=config, launcher=launcher)


async def _serve(args: argparse.Namespace, settings: Settings, log_dir: Path) -> None:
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
        app = create_app(_build_deps(database, settings, args, log_dir))
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                host=args.host,
                port=args.port,
                ws="websockets-sansio",
                timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_S,
            )
        )
        await server.serve()
    finally:
        await database.close()


def _keep_signals_from_ending_us() -> None:
    """Uvicorn re-raises the signal it stopped for once it has finished. With the default handler
    that kills this process right there, before the database pool closes.
    """
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda _signum, _frame: None)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    try:
        check_args(args)
        _keep_signals_from_ending_us()
        with tempfile.TemporaryDirectory(prefix="phalanx-api-") as log_dir:
            asyncio.run(_serve(args, load_settings(), Path(log_dir)))
    except (PhalanxError, InvalidSettingsError, ValueError) as error:
        logger.error("api stopped: %s", error)  # noqa: TRY400 - the message is the report
        return EXIT_ERROR
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
