"""A model client that delivers a chaos script's errors exactly once across every process.

Why once: see ``chaos.plan``. The script says which replies error, and the scripted client raises
them. This only decides whether this request is the one that gets it, by creating a claim file with
``O_EXCL``, which exactly one process can do. Every other request goes to the clean client, so a
retried task gets the same replies the clean run got, and the fault costs time and nothing else.

A claim outlives a killed worker on purpose. The fault has fired, whoever fired it. The claim files
are also how the harness learns what fired, since this has no connection of its own.

The delay is here because the scripted model answers at once, which would leave a kill mid-task to
luck. It holds no lock and changes no reply.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Sequence
from pathlib import Path

from pydantic import BaseModel

from phalanx.chaos.plan import ModelFault
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse

_CLAIM_MODE = 0o600


def claim(directory: Path, fault: ModelFault) -> bool:
    """True for the one caller, in any process, that gets to fire this fault."""
    try:
        descriptor = os.open(directory / fault.claim_name, os.O_CREAT | os.O_EXCL, _CLAIM_MODE)
    except FileExistsError:
        return False
    os.close(descriptor)
    return True


def claimed(directory: Path, faults: Sequence[ModelFault]) -> tuple[ModelFault, ...]:
    return tuple(fault for fault in faults if (directory / fault.claim_name).exists())


class FaultingModel:
    """``inner`` answers everything except a fault's first request, which ``faulted`` answers."""

    def __init__(
        self,
        inner: ModelClient,
        *,
        faulted: ModelClient,
        faults: Sequence[ModelFault],
        claims: Path,
        delay_s: float,
    ) -> None:
        self._inner = inner
        self._faulted = faulted
        self._faults = {(fault.role, fault.key, fault.position): fault for fault in faults}
        self._claims = claims
        self._delay_s = delay_s

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        await asyncio.sleep(self._delay_s)
        position = sum(1 for message in request.messages if message.role == "assistant")
        fault = self._faults.get((request.role, request.script_key, position))
        if fault is not None and claim(self._claims, fault):
            return await self._faulted.complete(request, schema)
        return await self._inner.complete(request, schema)
