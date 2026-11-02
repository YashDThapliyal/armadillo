"""A deterministic ``ModelClient`` that replays scripted replies, so runs need no API keys.

A script maps ``(role, script_key)`` to an ordered list of replies. Which reply a request gets is
derived from the request itself: the number of ``assistant`` messages already in the conversation.
There is no shared cursor, so concurrent callers cannot disturb one another, and a retried task
that restarts its conversation replays exactly the same replies. The client holds only read-only
script data and is safe to share across coroutines.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
)
from phalanx.core.types import Frozen
from phalanx.llm.interface import ModelRequest, ModelResponse, ModelRole, Provider, Usage

SCRIPTED_MODEL_NAME = "scripted"
_YAML_SUFFIXES = (".yaml", ".yml")
_JSON_SUFFIX = ".json"

type _ScriptKey = tuple[ModelRole, str]


class InjectedError(StrEnum):
    """Model failures a script can inject, mapped onto the typed errors of the contract."""

    TIMEOUT = "timeout"
    RATE_LIMITED = "rate_limited"
    SERVER_ERROR = "server_error"
    MALFORMED = "malformed"


class ScriptedReply(Frozen):
    """One reply: either an ``output`` object or an injected ``error``, never both."""

    output: dict[str, Any] | None = None
    error: InjectedError | None = None
    usage: Usage = Field(default_factory=Usage)

    @model_validator(mode="after")
    def _exactly_one_of_output_or_error(self) -> Self:
        if (self.output is None) == (self.error is None):
            raise ValueError("a reply needs exactly one of 'output' or 'error'")
        return self


class _ScriptFile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    replies: dict[ModelRole, dict[str, tuple[ScriptedReply, ...]]]


def _parse_script(raw: object, source: str) -> Mapping[_ScriptKey, tuple[ScriptedReply, ...]]:
    if not isinstance(raw, dict):
        raise ModelRequestError(f"invalid script {source}: top level must be a mapping")
    try:
        parsed = _ScriptFile.model_validate({"replies": raw})
    except ValidationError as exc:
        raise ModelRequestError(f"invalid script {source}: {exc}") from exc
    flat = {
        (role, key): replies
        for role, by_key in parsed.replies.items()
        for key, replies in by_key.items()
    }
    empty = [f"{role.value}/{key}" for (role, key), replies in flat.items() if not replies]
    if empty:
        raise ModelRequestError(f"invalid script {source}: empty reply lists for {empty}")
    return MappingProxyType(flat)


def _load_raw(path: Path) -> object:
    suffix = path.suffix.lower()
    if suffix not in (*_YAML_SUFFIXES, _JSON_SUFFIX):
        raise ModelRequestError(f"cannot read script {path}: use .yaml, .yml or .json")
    try:
        text = path.read_text(encoding="utf-8")
        return json.loads(text) if suffix == _JSON_SUFFIX else yaml.safe_load(text)
    except (OSError, yaml.YAMLError, json.JSONDecodeError) as exc:
        raise ModelRequestError(f"cannot read script {path}: {exc}") from exc


class ScriptedModelClient:
    """Replays a validated script. Stateless apart from the read-only script."""

    def __init__(self, script: object, *, source: str = "<mapping>") -> None:
        self._replies = _parse_script(script, source)

    @classmethod
    def from_file(cls, path: Path) -> ScriptedModelClient:
        return cls(_load_raw(path), source=str(path))

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        reply = self._select(request)
        if reply.error is not None:
            _raise_injected(reply.error, request)
        try:
            output = schema.model_validate(reply.output)
        except ValidationError as exc:
            raise MalformedModelOutputError(
                f"scripted reply for {request.role.value}/{request.script_key!r} "
                f"does not match {schema.__name__}: {exc}"
            ) from exc
        return ModelResponse(
            output=output,
            usage=reply.usage,
            provider=Provider.SCRIPTED,
            model=SCRIPTED_MODEL_NAME,
        )

    def _select(self, request: ModelRequest) -> ScriptedReply:
        replies = self._replies.get((request.role, request.script_key))
        if replies is None:
            raise ModelRequestError(
                f"no script entry for role {request.role.value!r}, key {request.script_key!r}"
            )
        position = sum(1 for message in request.messages if message.role == "assistant")
        if position >= len(replies):
            raise ModelRequestError(
                f"script overrun for role {request.role.value!r}, key {request.script_key!r}: "
                f"position {position} but only {len(replies)} replies"
            )
        return replies[position]


def _raise_injected(error: InjectedError, request: ModelRequest) -> None:
    where = f"{request.role.value}/{request.script_key!r}"
    match error:
        case InjectedError.TIMEOUT:
            raise ModelTimeoutError(f"injected timeout for {where}")
        case InjectedError.RATE_LIMITED:
            raise ModelRateLimitedError(f"injected rate limit for {where}")
        case InjectedError.SERVER_ERROR:
            raise ModelServerError(f"injected server error for {where}")
        case InjectedError.MALFORMED:
            raise MalformedModelOutputError(f"injected malformed output for {where}")
