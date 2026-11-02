"""``python -m phalanx.api.child {orchestrator,worker}``: a run's process, tied to the API's life.

The real orchestrator and worker entrypoints, plus two things a demo needs. A process whose parent
died ends itself, so even a SIGKILLed API leaves nothing behind. And a scripted model answers in
microseconds, which would finish a run before anyone could press a button, so workers can be paced.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
import threading
import time
from collections.abc import Sequence

from pydantic import BaseModel

from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.orchestrator.__main__ import main as orchestrator_main
from phalanx.worker.__main__ import main as worker_main

ROLE_ORCHESTRATOR = "orchestrator"
ROLE_WORKER = "worker"
PARENT_CHECK_INTERVAL_S = 0.5
ORPHAN_GRACE_S = 3.0
EXIT_ORPHANED = 4


class PacedModel:
    def __init__(self, inner: ModelClient, pace_s: float) -> None:
        self._inner = inner
        self._pace_s = pace_s

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        await asyncio.sleep(self._pace_s)
        return await self._inner.complete(request, schema)


def _end_when_orphaned(parent_pid: int) -> None:
    """A parent's death re-parents us, so the PID changes. Ask nicely, then leave regardless."""
    while os.getppid() == parent_pid:
        time.sleep(PARENT_CHECK_INTERVAL_S)
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(ORPHAN_GRACE_S)
    os._exit(EXIT_ORPHANED)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m phalanx.api.child", description=__doc__)
    parser.add_argument("role", choices=[ROLE_ORCHESTRATOR, ROLE_WORKER])
    parser.add_argument("--parent-pid", required=True, type=int)
    parser.add_argument("--pace-s", type=float, default=0.0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Everything this parser does not know goes on to the real entrypoint."""
    args, rest = _parser().parse_known_args(argv)
    threading.Thread(target=_end_when_orphaned, args=(args.parent_pid,), daemon=True).start()
    if args.role == ROLE_ORCHESTRATOR:
        return orchestrator_main(rest)
    return worker_main(rest, wrap_model=lambda model: PacedModel(model, args.pace_s))


if __name__ == "__main__":
    sys.exit(main())
