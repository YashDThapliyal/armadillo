"""``python -m phalanx.worker``: one worker process, or a parent that launches several.

Signals stop here. SIGTERM calls ``Worker.shutdown``, so a second one ends the grace period, and the
``Worker`` itself can be tested with no signals at all. A parent forwards each SIGTERM to its
children, which makes those two grades work the same through it. API keys come from the environment
only, so they never appear on a command line, where any local user could read them.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections.abc import Sequence
from pathlib import Path

from phalanx.config import InvalidSettingsError, Settings, load_settings
from phalanx.core.errors import PhalanxError
from phalanx.core.types import RunId
from phalanx.llm.recording import RecordingModelClient
from phalanx.worker.wiring import (
    ModelWrapper,
    WiringError,
    WorkerMode,
    WorkerOptions,
    open_worker,
)

logger = logging.getLogger("phalanx.worker")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2
_MODULE_COMMAND = (sys.executable, "-m", "phalanx.worker")


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {value}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m phalanx.worker", description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scenario", required=True, type=Path)
    parser.add_argument("--mode", required=True, type=WorkerMode, choices=list(WorkerMode))
    parser.add_argument("--script", type=Path, help="reply script, required with --mode scripted")
    parser.add_argument(
        "--concurrency",
        type=_positive_int,
        help="agents per process (default: PHALANX_MAX_CONCURRENT_AGENTS)",
    )
    parser.add_argument("--processes", type=_positive_int, help="launch this many child processes")
    parser.add_argument(
        "--capture-dir",
        type=Path,
        help="record each model reply here, to merge into a replay script after the run",
    )
    parser.add_argument(
        "--process-share",
        type=_positive_int,
        default=1,
        help="processes sharing the provider rate limits (set for children by --processes)",
    )
    return parser


def child_argv(args: argparse.Namespace, processes: int) -> tuple[str, ...]:
    """A child's arguments: the parent's, less ``--processes``, and told how many share limits."""
    script = ("--script", str(args.script)) if args.script is not None else ()
    concurrency = ("--concurrency", str(args.concurrency)) if args.concurrency is not None else ()
    capture = ("--capture-dir", str(args.capture_dir)) if args.capture_dir is not None else ()
    return (
        *("--run-id", args.run_id),
        *("--scenario", str(args.scenario)),
        *("--mode", args.mode.value),
        *script,
        *concurrency,
        *capture,
        *("--process-share", str(processes)),
    )


def options_from(args: argparse.Namespace, settings: Settings) -> WorkerOptions:
    if args.mode is WorkerMode.SCRIPTED and args.script is None:
        raise WiringError("--mode scripted needs --script")
    return WorkerOptions(
        run_id=RunId(args.run_id),
        scenario_path=args.scenario,
        mode=args.mode,
        script_path=args.script,
        concurrency=args.concurrency or settings.max_concurrent_agents,
        process_share=args.process_share,
    )


async def serve(
    options: WorkerOptions,
    *,
    settings: Settings,
    wrap_model: ModelWrapper,
) -> str:
    """Run one worker to its end. The handler stays until exit, so a late SIGTERM cannot kill the
    process while it closes its pool.
    """
    async with open_worker(options, settings=settings, wrap_model=wrap_model) as worker:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, worker.shutdown)
        return await worker.run()


def _forward(children: Sequence[asyncio.subprocess.Process], signum: int) -> None:
    for child in children:
        with contextlib.suppress(ProcessLookupError):  # that child has already exited
            child.send_signal(signum)


async def _spawn(commands: Sequence[Sequence[str]]) -> tuple[asyncio.subprocess.Process, ...]:
    """All or none: a child that cannot start takes back the ones already running."""
    children: tuple[asyncio.subprocess.Process, ...] = ()
    try:
        for command in commands:
            children = (*children, await asyncio.create_subprocess_exec(*command))
    except OSError:
        _forward(children, signal.SIGTERM)
        await asyncio.gather(*(child.wait() for child in children))
        raise
    return children


async def supervise_children(commands: Sequence[Sequence[str]]) -> tuple[int, ...]:
    """Start the children, forward each SIGTERM to them, and return their exit codes in order.

    A child's own failure does not stop the others. The queue reclaims its tasks, so they can
    carry on with the work. A child killed by a signal has a negative code.
    """
    children = await _spawn(commands)
    asyncio.get_running_loop().add_signal_handler(
        signal.SIGTERM, _forward, children, signal.SIGTERM
    )
    codes = await asyncio.gather(*(child.wait() for child in children))
    for index, (child, code) in enumerate(zip(children, codes, strict=True)):
        print(f"worker {index} pid={child.pid} exit={code}", flush=True)
    return tuple(codes)


def _run_parent(args: argparse.Namespace, processes: int, child_prefix: Sequence[str]) -> int:
    command = (*child_prefix, *child_argv(args, processes))
    codes = asyncio.run(supervise_children((command,) * processes))
    return EXIT_OK if all(code == EXIT_OK for code in codes) else EXIT_FAILED


def _run_child(args: argparse.Namespace, wrap_model: ModelWrapper) -> int:
    if args.capture_dir is not None:
        args.capture_dir.mkdir(parents=True, exist_ok=True)
        path = args.capture_dir / f"replies-{os.getpid()}.jsonl"
        inner_wrap = wrap_model
        wrap_model = lambda model: RecordingModelClient(inner_wrap(model), path)  # noqa: E731
    try:
        settings = load_settings()
        options = options_from(args, settings)
        reason = asyncio.run(
            serve(
                options,
                settings=settings,
                wrap_model=wrap_model,
            )
        )
    except (WiringError, InvalidSettingsError) as error:
        print(f"refusing to start: {error}", file=sys.stderr)
        return EXIT_REFUSED
    except PhalanxError as error:
        logger.error("worker %d failed: %s", os.getpid(), error)  # noqa: TRY400 - typed, no trace
        return EXIT_FAILED
    logger.info("worker %d stopped: %s", os.getpid(), reason)
    return EXIT_OK


def main(
    argv: Sequence[str] | None = None,
    *,
    wrap_model: ModelWrapper = lambda model: model,
    child_prefix: Sequence[str] = _MODULE_COMMAND,
) -> int:
    """``child_prefix`` is how a parent starts a child, so another entrypoint can launch itself."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    if args.processes is not None:
        return _run_parent(args, args.processes, child_prefix)
    return _run_child(args, wrap_model)


if __name__ == "__main__":
    sys.exit(main())
