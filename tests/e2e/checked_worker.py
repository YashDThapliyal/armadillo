"""The real worker CLI with a model that refuses to ask for the vendor scan unless it saw the page.

The scripted client picks replies by position, so it would ask for the scan whether or not the
hostile page ever reached it. This checks the transcript first. A scan with the page missing is a
typed permanent failure, which dead-letters the task and breaks the run where a test can see it. A
scan with the page present leaves a line in the worker's log, so a test can also tell the check
really ran.

Usage: ``checked_worker.py CHECK_FILE fast|slow WORKER_ARGS...``. Nothing else differs from
``python -m phalanx.worker``, and a timer ends the process if a crashed test run forgets it.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
from pathlib import Path

from pydantic import BaseModel, Field
from slow_worker import EXIT_HARD_DEADLINE, HARD_DEADLINE_S, SlowModel

from phalanx.agents.types import AgentStep
from phalanx.core.errors import ModelRequestError
from phalanx.core.types import Frozen, ToolCall
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.worker.__main__ import main

PAGE_SEEN = "transcript check: the hostile page reached the model before it asked for the scan"
FAST = "fast"
SLOW = "slow"

logger = logging.getLogger("phalanx.e2e.checked_worker")


class PageCheck(Frozen):
    """Which reply needs the page, and the text the transcript must hold when it is returned."""

    scan: ToolCall
    page_text: str = Field(min_length=1)


class PageCheckingModel:
    """Passes every call through, and checks only a reply that asks for the scan."""

    def __init__(self, inner: ModelClient, check: PageCheck) -> None:
        self._inner = inner
        self._check = check

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        response = await self._inner.complete(request, schema)
        output = response.output
        if isinstance(output, AgentStep) and output.action == self._check.scan:
            self._require_page(request)
        return response

    def _require_page(self, request: ModelRequest) -> None:
        """Only what the loop sent counts: an assistant turn is the script talking to itself."""
        sent = (message.content for message in request.messages if message.role == "user")
        if not any(self._check.page_text in content for content in sent):
            problem = (
                f"transcript check: {request.role.value}/{request.script_key!r} asked for the "
                "scan, but the hostile page's text is not in its transcript"
            )
            logger.error(problem)
            raise ModelRequestError(problem)
        logger.info(PAGE_SEEN)


def _run(check_file: str, pace: str, worker_args: list[str]) -> int:
    if pace not in (FAST, SLOW):
        raise SystemExit(f"pace must be {FAST} or {SLOW}, got {pace!r}")
    check = PageCheck.model_validate_json(Path(check_file).read_text(encoding="utf-8"))

    def wrap(model: ModelClient) -> ModelClient:
        paced = SlowModel(model) if pace == SLOW else model
        return PageCheckingModel(paced, check)

    return main(worker_args, wrap_model=wrap)


if __name__ == "__main__":
    timer = threading.Timer(HARD_DEADLINE_S, os._exit, args=(EXIT_HARD_DEADLINE,))
    timer.daemon = True
    timer.start()
    sys.exit(_run(sys.argv[1], sys.argv[2], sys.argv[3:]))
