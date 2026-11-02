"""One response shape for every API answer: ``{success, data, error, meta}``.

An error names a stable ``code`` for programs and a ``message`` for people. Internal detail stays in
the log, because a message that reaches the browser is shown to whoever is watching the demo.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from phalanx.core.errors import NotFoundError, PermanentError, TransientError

logger = logging.getLogger("phalanx.api")

HTTP_BAD_REQUEST = 400
HTTP_FORBIDDEN = 403
HTTP_NOT_FOUND = 404
HTTP_CONFLICT = 409
HTTP_UNPROCESSABLE = 422
HTTP_INTERNAL = 500
HTTP_UNAVAILABLE = 503
HTTP_GATEWAY_TIMEOUT = 504
GENERIC_INTERNAL_MESSAGE = "The server failed to handle this request. See the server log."


class ApiError(Exception):
    """A refusal this API decided on, with what to tell the client."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def ok(data: Any, *, meta: Mapping[str, Any] | None = None) -> dict[str, Any]:
    return {"success": True, "data": data, "error": None, "meta": meta}


def failure(status: int, code: str, message: str) -> JSONResponse:
    error = {"code": code, "message": message}
    body = {"success": False, "data": None, "error": error, "meta": None}
    return JSONResponse(status_code=status, content=jsonable_encoder(body))


def _summarize(error: RequestValidationError) -> str:
    """Field names and reasons only: echoing the input would hand hostile text back to a page."""
    parts = (
        f"{'.'.join(str(part) for part in detail['loc'])}: {detail['msg']}"
        for detail in error.errors()
    )
    return "; ".join(parts)


async def _on_api_error(_: Request, error: ApiError) -> JSONResponse:
    return failure(error.status, error.code, error.message)


async def _on_validation(_: Request, error: RequestValidationError) -> JSONResponse:
    return failure(HTTP_UNPROCESSABLE, "invalid_request", _summarize(error))


async def _on_http(_: Request, error: HTTPException) -> JSONResponse:
    return failure(error.status_code, f"http_{error.status_code}", str(error.detail))


async def _on_not_found(_: Request, __: NotFoundError) -> JSONResponse:
    return failure(HTTP_NOT_FOUND, "not_found", "No such run.")


async def _on_timeout(request: Request, error: TimeoutError) -> JSONResponse:
    logger.warning("%s %s timed out: %s", request.method, request.url.path, error)
    return failure(HTTP_GATEWAY_TIMEOUT, "database_timeout", "The database did not answer in time.")


async def _on_transient(request: Request, error: TransientError) -> JSONResponse:
    logger.warning("%s %s unavailable: %s", request.method, request.url.path, error)
    return failure(HTTP_UNAVAILABLE, "database_unavailable", "The database is unavailable.")


async def _on_internal(request: Request, error: Exception) -> JSONResponse:
    logger.error("%s %s failed", request.method, request.url.path, exc_info=error)
    return failure(HTTP_INTERNAL, "internal_error", GENERIC_INTERNAL_MESSAGE)


def install_error_handlers(app: FastAPI) -> None:
    app.exception_handler(ApiError)(_on_api_error)
    app.exception_handler(RequestValidationError)(_on_validation)
    app.exception_handler(HTTPException)(_on_http)
    app.exception_handler(NotFoundError)(_on_not_found)
    app.exception_handler(TimeoutError)(_on_timeout)
    app.exception_handler(TransientError)(_on_transient)
    app.exception_handler(PermanentError)(_on_internal)
    app.exception_handler(Exception)(_on_internal)
