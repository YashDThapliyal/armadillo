"""Requests a browser was tricked into sending never reach a route.

This API has no login: its protection is being reachable only from this machine. A web page in any
open tab can still aim a browser at localhost, by a cross-site POST or by rebinding its own domain
to 127.0.0.1. So ``Host`` must name this server, and anything that changes state or opens a stream
must not come from another origin. Browsers set ``Origin`` themselves and pages cannot forge it.
"""

from __future__ import annotations

from urllib.parse import urlsplit

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from starlette.websockets import WebSocket

from phalanx.api.envelope import HTTP_BAD_REQUEST, HTTP_FORBIDDEN, failure

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_WS_POLICY_VIOLATION = 1008
# 'self' covers the same-origin WebSocket. Tool output is hostile, so no script runs but our own.
# Cytoscape applies inline styles to its canvas container, and styles alone cannot run code.
_SECURITY_HEADERS = (
    (
        b"content-security-policy",
        b"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
        b"connect-src 'self'; img-src 'self' data:; "
        b"object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
    ),
    (b"x-content-type-options", b"nosniff"),
    (b"referrer-policy", b"no-referrer"),
)


def _hostname(netloc: str) -> str | None:
    try:
        return urlsplit(f"//{netloc}").hostname
    except ValueError:
        return None


def _refusal(headers: Headers, unsafe: bool, allowed: frozenset[str]) -> tuple[int, str] | None:
    host = headers.get("host", "")
    if _hostname(host) not in allowed:
        return HTTP_BAD_REQUEST, "bad_host"
    origin = headers.get("origin")
    if unsafe and origin is not None and urlsplit(origin).netloc != host:
        return HTTP_FORBIDDEN, "cross_origin"
    return None


def _with_headers(send: Send) -> Send:
    async def sending(message: Message) -> None:
        if message["type"] == "http.response.start":
            existing = list(message.get("headers", ()))
            message = {**message, "headers": [*existing, *_SECURITY_HEADERS]}
        await send(message)

    return sending


class RequestGuard:
    """Pure ASGI, so it covers WebSocket handshakes and static files the same as routes."""

    def __init__(self, app: ASGIApp, allowed_hosts: frozenset[str]) -> None:
        self._app = app
        self._allowed = allowed_hosts

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._app(scope, receive, send)
            return
        is_socket = scope["type"] == "websocket"
        unsafe = is_socket or scope["method"] not in _SAFE_METHODS
        refusal = _refusal(Headers(scope=scope), unsafe, self._allowed)
        if refusal is None:
            await self._app(scope, receive, send if is_socket else _with_headers(send))
        elif is_socket:
            await WebSocket(scope, receive, send).close(_WS_POLICY_VIOLATION)
        else:
            status, code = refusal
            response = failure(status, code, "This request was refused.")
            await response(scope, receive, _with_headers(send))
