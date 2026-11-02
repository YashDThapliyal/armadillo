"""What crosses the boundary: run IDs and cursors coming in, events going out."""

from __future__ import annotations

import re
import uuid
from typing import Any

from phalanx.api.envelope import HTTP_BAD_REQUEST, HTTP_UNPROCESSABLE, ApiError
from phalanx.core.types import Event, EventCursor, RunId

MAX_RUN_ID_CHARS = 128
_RUN_ID = re.compile(rf"[A-Za-z0-9][A-Za-z0-9._-]{{0,{MAX_RUN_ID_CHARS - 1}}}")
# Short enough to fit in a dedupe key with its prefix, long enough not to collide by accident.
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{8,64}")
_CURSOR = re.compile(r"(\d{1,20}):(\d{1,19})")
# The columns' own ranges: anything larger is rejected here, not by a failed cast in Postgres.
_MAX_TX = 2**64 - 1
_MAX_SEQ = 2**63 - 1


def parse_run_id(text: str) -> RunId:
    if _RUN_ID.fullmatch(text) is None:
        raise ApiError(HTTP_BAD_REQUEST, "invalid_run_id", "That is not a valid run ID.")
    return RunId(text)


def parse_request_id(text: str | None) -> str:
    """What makes a retried request the same request. If the client names none, one is issued."""
    if text is None:
        return uuid.uuid4().hex
    if _REQUEST_ID.fullmatch(text) is None:
        raise ApiError(HTTP_UNPROCESSABLE, "invalid_request", "That is not a valid request ID.")
    return text


def parse_cursor(text: str | None) -> EventCursor:
    """``None`` is the start of the log. A cursor is ``tx:seq``, as this API handed it out."""
    if text is None:
        return EventCursor()
    match = _CURSOR.fullmatch(text)
    if match is None or int(match.group(1)) > _MAX_TX or int(match.group(2)) > _MAX_SEQ:
        raise ApiError(HTTP_BAD_REQUEST, "invalid_cursor", "That is not a valid cursor.")
    return EventCursor(tx=int(match.group(1)), seq=int(match.group(2)))


def format_cursor(cursor: EventCursor) -> str:
    """A string, because ``tx`` is a 64-bit value and JSON numbers lose precision in a browser."""
    return f"{cursor.tx}:{cursor.seq}"


def wire_event(event: Event) -> dict[str, Any]:
    return {**event.model_dump(mode="json"), "cursor": format_cursor(event.cursor)}
