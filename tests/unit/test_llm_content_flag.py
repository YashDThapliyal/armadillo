"""The OpenAI cybersecurity content flag (HTTP 400) is a retryable transient error, not a permanent
bad request, because the probabilistic moderation usually passes on retry or another provider."""

from __future__ import annotations

import httpx
from pydantic import SecretStr

from phalanx.core.errors import (
    ModelContentFlaggedError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    TransientError,
)
from phalanx.llm.client import _status_error
from phalanx.llm.interface import Provider

KEY = SecretStr("sk-test-not-a-real-key")


def _resp(status: int, message: str) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": message}})


def test_a_cybersecurity_flag_400_is_a_retryable_transient_error() -> None:
    err = _status_error(
        Provider.OPENAI,
        _resp(400, "This content was flagged for possible cybersecurity risk. Try rephrasing."),
        KEY,
    )
    assert isinstance(err, ModelContentFlaggedError)
    assert isinstance(err, TransientError)


def test_a_plain_bad_request_400_stays_a_permanent_request_error() -> None:
    err = _status_error(Provider.OPENAI, _resp(400, "Unsupported parameter: 'max_tokens'"), KEY)
    assert isinstance(err, ModelRequestError)
    assert not isinstance(err, TransientError)


def test_rate_limit_and_server_errors_are_unchanged() -> None:
    assert isinstance(
        _status_error(Provider.OPENAI, _resp(429, "slow down"), KEY), ModelRateLimitedError
    )
    assert isinstance(_status_error(Provider.OPENAI, _resp(503, "upstream"), KEY), ModelServerError)
