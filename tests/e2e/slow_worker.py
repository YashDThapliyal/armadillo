"""The real worker CLI with a slower model, so a test can kill a worker while it holds a lease.

The scripted model answers at once, which leaves a kill to luck. Nothing else differs from
``python -m phalanx.worker``. A timer ends the process if a crashed test run forgets it.
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading

from pydantic import BaseModel

from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.worker.__main__ import main

MODEL_DELAY_S = 0.3
HARD_DEADLINE_S = 120.0
EXIT_HARD_DEADLINE = 3


class SlowModel:
    def __init__(self, inner: ModelClient) -> None:
        self._inner = inner

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        await asyncio.sleep(MODEL_DELAY_S)
        return await self._inner.complete(request, schema)


if __name__ == "__main__":
    timer = threading.Timer(HARD_DEADLINE_S, os._exit, args=(EXIT_HARD_DEADLINE,))
    timer.daemon = True
    timer.start()
    sys.exit(main(sys.argv[1:], wrap_model=SlowModel))
