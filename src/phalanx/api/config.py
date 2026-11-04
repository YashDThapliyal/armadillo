"""Tunables for the API. Built once at the entrypoint and passed in: there is no module state."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


@dataclass(frozen=True)
class StreamConfig:
    """A viewer's WebSocket. Memory held per viewer is at most ``buffer_events`` events."""

    poll_interval_s: float = 0.25
    buffer_events: int = 256
    # A viewer is disconnected if an event waits this long in its buffer, or a send takes this long.
    buffer_stall_s: float = 5.0
    send_timeout_s: float = 5.0
    close_timeout_s: float = 2.0
    finish_check_s: float = 1.0
    # A finished run still logs its workers stopping, so wait for quiet before ending the stream.
    finish_linger_s: float = 3.0
    max_streams: int = 64
    db_timeout_s: float = 15.0


@dataclass(frozen=True)
class ApiConfig:
    ui_dir: Path
    allowed_hosts: frozenset[str] = LOOPBACK_HOSTS
    # A saved run's log dir whose replay_script.json feeds the transcript panel; None hides it.
    transcript_dir: Path | None = None
    db_timeout_s: float = 15.0
    page_limit_default: int = 500
    page_limit_max: int = 1000
    run_list_limit: int = 200
    default_workers: int = 3
    max_workers: int = 8
    stream: StreamConfig = field(default_factory=StreamConfig)
