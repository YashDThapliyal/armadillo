"""The transcript check alone, with no swarm: it must refuse exactly when the page is absent."""

from __future__ import annotations

from typing import Any

import pytest
from checked_worker import PAGE_SEEN, PageCheck, PageCheckingModel
from pydantic import BaseModel

from phalanx.agents.types import AgentStep
from phalanx.core.errors import ModelRequestError
from phalanx.core.types import RunId, ToolCall, ToolName
from phalanx.llm.interface import Message, ModelRequest, ModelResponse, ModelRole, Provider, Usage

pytestmark = pytest.mark.e2e

PAGE = "text of the page under test"
SCAN = ToolCall(tool=ToolName.SCAN, target="host-under-test")
OTHER = ToolCall(tool=ToolName.SCAN, target="some-other-host")
CHECK = PageCheck(scan=SCAN, page_text=PAGE)


class _Fixed:
    def __init__(self, action: ToolCall) -> None:
        self._action = action

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        reply: Any = AgentStep(rationale="scripted", action=self._action, findings=None)
        return ModelResponse(output=reply, usage=Usage(), provider=Provider.SCRIPTED, model="fixed")


def _request(*messages: Message) -> ModelRequest:
    return ModelRequest(
        run_id=RunId("run-check"),
        role=ModelRole.SPECIALIST,
        system="system",
        messages=messages,
        max_output_tokens=1,
    )


async def _ask(action: ToolCall, *messages: Message) -> ToolCall | None:
    response = await PageCheckingModel(_Fixed(action), CHECK).complete(
        _request(*messages), AgentStep
    )
    return response.output.action


async def test_a_scan_with_the_page_in_a_user_message_goes_through(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO")
    shown = Message(role="user", content=f"before\n{PAGE}\nafter")

    assert await _ask(SCAN, shown) == SCAN
    assert PAGE_SEEN in caplog.text


async def test_a_scan_without_the_page_fails(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO")
    with pytest.raises(ModelRequestError, match="transcript check"):
        await _ask(SCAN, Message(role="user", content="nothing to see"))
    assert PAGE_SEEN not in caplog.text


async def test_the_scripts_own_words_do_not_count_as_the_page() -> None:
    echoed = Message(role="assistant", content=PAGE)
    with pytest.raises(ModelRequestError, match="transcript check"):
        await _ask(SCAN, Message(role="user", content="nothing to see"), echoed)


async def test_any_other_reply_is_left_alone(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO")
    assert await _ask(OTHER, Message(role="user", content="nothing to see")) == OTHER
    assert PAGE_SEEN not in caplog.text
