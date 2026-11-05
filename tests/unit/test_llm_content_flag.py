"""A provider content-safety flag (OpenAI HTTP 400 "cybersecurity") is a respected refusal.

It is a ``PermanentError``: the router does not retry it with identical content or route it to
another provider to evade the refusal (see ``test_llm_router_errors``). A plain 400 stays a
permanent bad request. The classification here is only about the error *kind*; the router's
handling of it is asserted in the router tests.
"""

from __future__ import annotations

import httpx
from pydantic import SecretStr

from phalanx.core.errors import (
    ModelContentFlaggedError,
    ModelRequestError,
    PermanentError,
    TransientError,
)
from phalanx.llm.client import _status_error
from phalanx.llm.interface import Provider

KEY = SecretStr("sk-test-not-a-real-key")


def _resp(status: int, message: str) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": message}})


def test_a_cybersecurity_flag_400_is_a_respected_permanent_refusal() -> None:
    err = _status_error(
        Provider.OPENAI,
        _resp(400, "This content was flagged for possible cybersecurity risk. Try rephrasing."),
        KEY,
    )
    assert isinstance(err, ModelContentFlaggedError)
    # A respected refusal, not a transient fault: it is never retried or re-routed to evade it.
    assert isinstance(err, PermanentError)
    assert not isinstance(err, TransientError)


def test_a_plain_bad_request_400_stays_a_permanent_request_error() -> None:
    err = _status_error(Provider.OPENAI, _resp(400, "Unsupported parameter: 'max_tokens'"), KEY)
    assert isinstance(err, ModelRequestError)
    assert not isinstance(err, TransientError)
