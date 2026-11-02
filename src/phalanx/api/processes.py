"""The only processes this API may ever signal: the ones it started, as recorded when it did.

A record holds the child's PID and its operating-system start time. Before any signal, the start
time is read again and must match, so a PID the OS has given to something else is left alone. There
is deliberately no way to signal by a bare PID: a caller can only hand back a record from here.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from phalanx.core.types import RunId

logger = logging.getLogger("phalanx.api.processes")

type StartTimeReader = Callable[[int], Awaitable[str | None]]

_PS_TIMEOUT_S = 5.0
# In /proc/<pid>/stat, counting from the field after the ")" that ends the command name.
_PROC_STARTTIME_FIELD = 19


class ChildRole(StrEnum):
    ORCHESTRATOR = "orchestrator"
    WORKER = "worker"


class ChildProcess(Protocol):
    """The part of ``asyncio.subprocess.Process`` this module uses."""

    @property
    def returncode(self) -> int | None: ...

    def send_signal(self, signal: int) -> None: ...

    async def wait(self) -> int: ...


@dataclass(frozen=True)
class Child:
    run_id: RunId
    role: ChildRole
    pid: int
    started: str
    process: ChildProcess


def _proc_start_time(pid: int) -> str | None:
    """Linux has no ``ps`` in a slim image, and a cheaper answer anyway."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    return stat.rsplit(")", 1)[1].split()[_PROC_STARTTIME_FIELD]


async def _ps_start_time(pid: int) -> str | None:
    command = ("ps", "-o", "lstart=", "-p", str(pid))
    process = await asyncio.create_subprocess_exec(
        *command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL
    )
    try:
        async with asyncio.timeout(_PS_TIMEOUT_S):
            output, _ = await process.communicate()
    except TimeoutError:
        process.kill()
        await process.wait()
        return None
    return output.decode().strip() or None


def _has_proc() -> bool:
    return Path("/proc/self/stat").exists()


async def read_start_time(pid: int) -> str | None:
    """An opaque value that differs between two processes that share a PID. ``None`` if gone."""
    if _has_proc():
        return _proc_start_time(pid)
    return await _ps_start_time(pid)


class ChildRegistry:
    """Holds what the API started. It only grows while the API runs, by one run's few children."""

    def __init__(self, read_started: StartTimeReader = read_start_time) -> None:
        self._read_started = read_started
        self._children: tuple[Child, ...] = ()

    async def record(
        self, run_id: RunId, role: ChildRole, process: ChildProcess, pid: int
    ) -> Child:
        started = await self._read_started(pid)
        # An empty value can never match a later read, so a child that died at once is never hit.
        child = Child(run_id=run_id, role=role, pid=pid, started=started or "", process=process)
        self._children = (*self._children, child)
        return child

    def of_run(self, run_id: RunId, role: ChildRole) -> tuple[Child, ...]:
        return tuple(c for c in self._children if c.run_id == run_id and c.role is role)

    def running(self) -> tuple[Child, ...]:
        return tuple(c for c in self._children if c.process.returncode is None)

    def running_of_any_role(self, run_id: RunId) -> tuple[Child, ...]:
        return tuple(c for c in self.running() if c.run_id == run_id)

    def running_of_run(self, run_id: RunId, role: ChildRole) -> tuple[Child, ...]:
        return tuple(c for c in self.of_run(run_id, role) if c.process.returncode is None)

    async def is_same_process(self, child: Child) -> bool:
        if child.process.returncode is not None or not child.started:
            return False
        return await self._read_started(child.pid) == child.started

    async def send(self, child: Child, signum: signal.Signals) -> bool:
        """Signal a child only if it is still the process that was started. True if it was sent."""
        if child not in self._children or not await self.is_same_process(child):
            logger.warning("refused %s to pid %d: not the process started", signum.name, child.pid)
            return False
        try:
            child.process.send_signal(signum)
        except ProcessLookupError:  # it exited between the check and the signal
            return False
        return True
