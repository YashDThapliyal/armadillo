"""``python -m phalanx.chaos.worker``: the real worker CLI, with ``FaultingModel`` around its model.

The worker's own ``--script`` stays the clean script. The ``--chaos-*`` flags are taken here and the
rest go to the real entrypoint unchanged. A timer ends the process if a crashed test forgets it.
"""

from __future__ import annotations

import argparse
import os
import sys
import threading
from collections.abc import Sequence
from pathlib import Path

from phalanx.chaos.model import FaultingModel
from phalanx.chaos.plan import faults_in_script, read_script
from phalanx.llm.interface import ModelClient
from phalanx.llm.scripted import ScriptedModelClient
from phalanx.worker.__main__ import main as worker_main

EXIT_HARD_DEADLINE = 3


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m phalanx.chaos.worker", add_help=False)
    parser.add_argument("--chaos-script", required=True, type=Path)
    parser.add_argument("--chaos-claims", required=True, type=Path)
    parser.add_argument("--chaos-model-delay-s", required=True, type=float)
    parser.add_argument("--chaos-hard-deadline-s", required=True, type=float)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args, rest = _parser().parse_known_args(argv)
    timer = threading.Timer(args.chaos_hard_deadline_s, os._exit, args=(EXIT_HARD_DEADLINE,))
    timer.daemon = True
    timer.start()
    script = read_script(args.chaos_script)
    faults = faults_in_script(script)
    faulted = ScriptedModelClient(script, source=str(args.chaos_script))

    def wrap(inner: ModelClient) -> ModelClient:
        return FaultingModel(
            inner,
            faulted=faulted,
            faults=faults,
            claims=args.chaos_claims,
            delay_s=args.chaos_model_delay_s,
        )

    return worker_main(rest, wrap_model=wrap)


if __name__ == "__main__":
    sys.exit(main())
