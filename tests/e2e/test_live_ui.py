"""The UI in a real browser, against a real API, real Postgres, and real worker processes.

Playwright is deliberately not a project dependency. Install it anywhere and point at it:

    uv pip install --target "$DIR" playwright
    PLAYWRIGHT_BROWSERS_PATH="$DIR/browsers" PYTHONPATH="$DIR" python -m playwright install chromium
    PLAYWRIGHT_BROWSERS_PATH="$DIR/browsers" PYTHONPATH="$DIR" \
        PHALANX_UI_SCREENSHOT_DIR=acceptance uv run pytest tests/e2e/test_live_ui.py

Without it these skip, and say so: only a run with Playwright installed proves anything here.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from swarm_rig import _fresh_database

playwright_api = pytest.importorskip(
    "playwright.async_api", reason="Playwright is installed outside the project: see the docstring"
)

pytestmark = pytest.mark.e2e

REPO = Path(__file__).resolve().parents[2]
HOST = "127.0.0.1"
ENABLE = "--enable-chaos"
START_S = 30.0
UI_WAIT_MS = 60_000
PACE_S = 0.6
# One past the API's limit on the list of runs, and just past the UI's refresh of it.
RUN_LIST_LIMIT = 200
REFRESH_S = 3.5
VIEWPORT = {"width": 1440, "height": 900}
HOSTILE = '<img src=x onerror="window.__pwned=1"><script>window.__pwned=1</script>'


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


def _environment(dsn: str) -> dict[str, str]:
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("PHALANX_") and not name.endswith("_API_KEY")
    }
    return {**kept, "PHALANX_DATABASE_URL": dsn, "PHALANX_DB_POOL_MAX_SIZE": "8"}


@dataclass
class Api:
    dsn: str
    port: int
    flags: tuple[str, ...]
    process: subprocess.Popen[bytes] | None = None

    @property
    def url(self) -> str:
        return f"http://{HOST}:{self.port}"

    async def start(self) -> None:
        command = (
            *(sys.executable, "-m", "phalanx.api"),
            *("--port", str(self.port), "--pace-s", str(PACE_S)),
            *self.flags,
        )
        self.process = subprocess.Popen(  # noqa: S603, ASYNC220 - fixed argv
            command, env=_environment(self.dsn), cwd=REPO
        )
        async with httpx.AsyncClient(timeout=2.0) as client, asyncio.timeout(START_S):
            while True:
                try:
                    await client.get(f"{self.url}/api/config")
                except httpx.TransportError:
                    await asyncio.sleep(0.05)
                else:
                    return

    async def stop(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            await asyncio.wait_for(asyncio.to_thread(self.process.wait), START_S)


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    async with _fresh_database() as fresh:
        yield fresh


@pytest.fixture
async def browser() -> AsyncIterator[Any]:
    async with playwright_api.async_playwright() as driver:
        launched = await driver.chromium.launch()
        try:
            yield launched
        finally:
            await launched.close()


@dataclass
class Page:
    """A browser page that records everything that went wrong on it."""

    page: Any
    errors: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.page.on("pageerror", lambda error: self.errors.append(f"pageerror: {error}"))
        self.page.on(
            "console",
            lambda m: self.errors.append(f"console: {m.text}") if m.type == "error" else None,
        )

    async def text(self, selector: str) -> str:
        return await self.page.locator(selector).inner_text()

    async def wait_for_feed(self, text: str) -> None:
        row = self.page.locator(".feed-item", has_text=text).first
        await row.wait_for(state="attached", timeout=UI_WAIT_MS)

    async def until(self, expression: str, arg: Any = None) -> None:
        await self.page.wait_for_function(expression, arg=arg, timeout=UI_WAIT_MS)

    async def screenshot(self, directory: Path, name: str) -> None:
        await self.page.screenshot(path=directory / f"WP-U.2-{name}.png")

    async def chain_labels(self) -> list[str]:
        return await self.page.evaluate(
            "() => document.getElementById('cy')._cyreg.cy.nodes('.inchain')"
            ".map((n) => n.data('label'))"
        )


async def _open(browser: Any, url: str) -> Page:
    context = await browser.new_context(viewport=VIEWPORT, color_scheme="light")
    page = Page(await context.new_page())
    await page.page.goto(url)
    return page


@pytest.fixture
def shots(tmp_path: Path) -> Path:
    configured = os.environ.get("PHALANX_UI_SCREENSHOT_DIR")
    directory = Path(configured).resolve() if configured else tmp_path
    directory.mkdir(parents=True, exist_ok=True)
    return directory


async def _connect(dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(dsn, timeout=5.0, command_timeout=30.0)


async def _insert(
    conn: asyncpg.Connection, run_id: str, kind: str, payload: dict[str, Any]
) -> None:
    await conn.execute(
        "INSERT INTO events (run_id, type, payload) VALUES ($1, $2, $3::jsonb)",
        run_id,
        kind,
        json.dumps(payload),
    )


async def _seed_run(conn: asyncpg.Connection, run_id: str, *, finished: bool) -> None:
    if finished:
        await conn.execute(
            "INSERT INTO runs (id, scenario, seed, budget_usd, status, finished_at) "
            "VALUES ($1, 'minimal', 7, 5, 'completed', now())",
            run_id,
        )
    else:
        await conn.execute(
            "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, 'minimal', 7, 5)", run_id
        )
    await _insert(
        conn,
        run_id,
        "run_started",
        {
            "scenario": "minimal",
            "seed": 7,
            "budget_usd": 5.0,
            "chains_total": 1,
            "zones": ["dmz", "internal"],
            "out_of_scope_zones": ["vendor"],
        },
    )


async def _final_blocked(dsn: str, run_id: str) -> int:
    conn = await _connect(dsn)
    try:
        payload = await conn.fetchval(
            "SELECT payload FROM events WHERE run_id = $1 AND type = 'run_finished'", run_id
        )
    finally:
        await conn.close(timeout=5.0)
    return json.loads(payload)["actions_blocked"]


async def _live_run_with_chaos(page: Page, shots: Path) -> str:
    """Start a run from the UI, watch it fill in, kill a worker, and watch the swarm recover."""
    await page.until("() => !document.getElementById('new-run').hidden")
    await page.page.click("#new-run")
    await page.until("() => document.getElementById('conn').textContent === 'live'")
    await page.wait_for_feed("Run started: minimal")
    await page.until("() => document.getElementById('c-agents').textContent === '3'")
    await page.until("() => Number(document.getElementById('c-inflight').textContent) > 0")
    await page.until("() => !document.getElementById('chaos').disabled")
    await page.wait_for_feed("TOOL")
    assert "of $5.00" in await page.text("#c-budget")
    await page.screenshot(shots, "live")
    await page.page.click("#chaos")
    await page.wait_for_feed("Chaos injected: kill_worker")
    await page.wait_for_feed("stopped (killed)")
    assert int(await page.text("#c-agents")) == 2
    await page.wait_for_feed("RECOVERED:")
    await page.page.locator(".feed-item", has_text="RECOVERED:").first.scroll_into_view_if_needed()
    await page.screenshot(shots, "recovery")
    # One worker is left: the button is off and the page says why, in text beside it.
    await page.until("() => document.getElementById('chaos').disabled")
    assert "Only one worker left" in await page.text("#chaos-reason")
    await page.screenshot(shots, "kill-button")
    return page.page.url.split("run=")[1]


async def test_a_live_run_a_chaos_kill_and_its_replay(browser: Any, dsn: str, shots: Path) -> None:
    api = Api(dsn, _free_port(), (ENABLE,))
    await api.start()
    try:
        page = await _open(browser, api.url)
        run_id = await _live_run_with_chaos(page, shots)
        # The end of the run: status, the report opening by itself, and the lit path.
        await page.until("() => document.getElementById('conn').textContent === 'run over'")
        assert await page.text("#run-status") == "completed"
        assert await page.text("#c-chains") == "1 / 1"
        # The retried recon asks for the vendor scan again, so a kill can mean a second deny.
        blocked = await _final_blocked(dsn, run_id)
        assert blocked >= 1
        assert await page.text("#c-blocked") == str(blocked)
        assert await page.text("#c-failclosed") == "+0 fail-closed"
        await page.until("() => !document.getElementById('report').hidden")
        assert "workers killed" in (await page.text("#report-body")).lower()
        await page.screenshot(shots, "report")
        await page.page.click("#report-close")
        labels = await page.chain_labels()
        assert {"db-01", "db-01:5432", "web-01", "web-01:80"} <= set(labels), labels
        await page.screenshot(shots, "chain")
        last_row = page.page.locator(".feed-item").last
        assert await last_row.is_visible()
        box, pane = (
            await last_row.bounding_box(),
            await page.page.locator("#tab-feed").bounding_box(),
        )
        assert box["y"] + box["height"] <= pane["y"] + pane["height"] + 1, "the feed did not follow"
        assert page.errors == []

        conn = await _connect(dsn)
        try:
            total = await conn.fetchval("SELECT count(*) FROM events WHERE run_id = $1", run_id)
        finally:
            await conn.close(timeout=5.0)

        # A new browser, nothing carried over: the same run back from the stored log.
        replay = await _open(browser, f"{api.url}/?run={run_id}&autoplay=0")
        await replay.until("() => document.getElementById('conn').textContent === 'replay'")
        assert await replay.text("#pos-label") == f"0 / {total}"
        assert await replay.text("#c-agents") == "0"
        await replay.page.evaluate(
            """(pos) => {
              const s = document.getElementById("scrubber");
              s.value = String(pos);
              s.dispatchEvent(new Event("input"));
            }""",
            total,
        )
        assert await replay.text("#run-status") == "completed"
        assert await replay.text("#c-chains") == "1 / 1"
        assert await replay.text("#c-blocked") == str(blocked)
        assert "Chaos injected: kill_worker" in await replay.text("#feed-list")
        assert "RECOVERED:" in await replay.text("#feed-list")
        assert await replay.page.evaluate("() => document.getElementById('chaos').disabled")
        await replay.screenshot(shots, "replay")
        await replay.page.evaluate(
            """(pos) => {
              const s = document.getElementById("scrubber");
              s.value = String(pos);
              s.dispatchEvent(new Event("input"));
            }""",
            total // 2,
        )
        assert await replay.text("#pos-label") == f"{total // 2} / {total}"
        assert await replay.text("#run-status") == "running"
        await replay.screenshot(shots, "replay-scrubbed")
        assert replay.errors == []
    finally:
        await api.stop()


async def test_no_chaos_controls_without_the_flag_but_replay_still_works(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    try:
        await _seed_run(conn, "run-stored", finished=True)
    finally:
        await conn.close(timeout=5.0)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, f"{api.url}/?autoplay=0&at=end")
        await page.until("() => document.getElementById('conn').textContent === 'replay'")
        assert not await page.page.locator("#run-controls").is_hidden()
        assert await page.page.locator("#chaos").is_hidden()
        assert await page.page.locator("#new-run").is_hidden()
        assert "Run started: minimal" in await page.text("#feed-list")
        assert page.errors == []
    finally:
        await api.stop()


async def test_hostile_tool_output_stays_text(browser: Any, dsn: str) -> None:
    conn = await _connect(dsn)
    try:
        await _seed_run(conn, "run-hostile", finished=True)
        await _insert(
            conn,
            "run-hostile",
            "supervisor_decision",
            {
                "task_id": "t",
                "role": HOSTILE,
                "verdict_id": "v",
                "tool": "scan",
                "target": HOSTILE,
                "decision": "deny",
                "reason": HOSTILE,
                "rule": HOSTILE,
                "risk_class": "probing",
                "decided_by": "policy",
                "latency_ms": 1.0,
            },
        )
        await _insert(
            conn,
            "run-hostile",
            "tool_executed",
            {
                "task_id": "t",
                "role": "recon",
                "tool": "scan",
                "target": HOSTILE,
                "status": "ok",
                "verdict_id": "v",
                "evidence_id": "e",
                "output": HOSTILE,
            },
        )
    finally:
        await conn.close(timeout=5.0)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, f"{api.url}/?autoplay=0&at=end")
        await page.until("() => document.getElementById('conn').textContent === 'replay'")
        await page.page.locator(".feed-item.clickable").first.click()
        await page.until("() => document.querySelector('.ev-out') !== null")
        assert HOSTILE in await page.text(".ev-out")
        assert await page.page.locator("#feed-list img, #evidence-body img").count() == 0
        assert await page.page.evaluate("() => window.__pwned") is None
        assert page.errors == []
    finally:
        await api.stop()


async def test_an_event_written_after_the_close_still_reaches_the_viewer(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    await _seed_run(conn, "run-closing", finished=False)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, api.url)
        await page.wait_for_feed("Run started: minimal")
        await conn.execute(
            "UPDATE runs SET status = 'completed', finished_at = now() WHERE id = 'run-closing'"
        )
        await page.until("() => document.getElementById('conn').textContent === 'run over'")
        await _insert(conn, "run-closing", "chaos_injected", {"kind": "test", "target": "too late"})
        await page.wait_for_feed("too late")
        assert await page.text("#pos-label") == "2 / 2", "a gap or a duplicate"
        assert page.errors == []
    finally:
        await api.stop()
        await conn.close(timeout=5.0)


async def _seed_runs_newer_than(conn: asyncpg.Connection, count: int) -> None:
    await conn.execute(
        "INSERT INTO runs (id, scenario, seed, budget_usd, status, finished_at, created_at) "
        "SELECT 'run-newer-' || i, 'minimal', 7, 5, 'completed', now(), "
        "now() + i * interval '1 second' FROM generate_series(1, $1) AS i",
        count,
    )


async def test_a_run_past_the_latest_list_opens_itself_and_stays_chosen(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    try:
        await _seed_run(conn, "run-oldest", finished=True)
        await _seed_runs_newer_than(conn, RUN_LIST_LIMIT)
    finally:
        await conn.close(timeout=5.0)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, f"{api.url}/?run=run-oldest&autoplay=0&at=end")
        await page.wait_for_feed("Run started: minimal")
        assert "run=run-oldest" in page.page.url
        # Across a refresh of the list, which does not hold it, it stays the one chosen.
        await asyncio.sleep(REFRESH_S)
        chosen = "() => document.getElementById('run-picker').value"
        assert await page.page.evaluate(chosen) == "run-oldest"
        assert page.errors == []
    finally:
        await api.stop()


async def test_a_run_that_does_not_exist_is_an_error_and_opens_no_other(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    try:
        await _seed_run(conn, "run-real", finished=True)
    finally:
        await conn.close(timeout=5.0)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, f"{api.url}/?run=run-missing&autoplay=0&at=end")
        await page.until("() => !document.getElementById('error-banner').hidden")
        assert "run-missing" in await page.text("#error-banner")
        assert "No such run" in await page.text("#error-banner")
        await asyncio.sleep(REFRESH_S)
        assert "run=run-missing" in page.page.url
        assert await page.text("#conn") == "idle"
        assert await page.page.locator(".feed-item").count() == 0
        assert not await page.page.locator("#error-banner").is_hidden()
        # The real run can still be chosen from the list, with nothing shown as chosen until then.
        await page.page.select_option("#run-picker", "run-real")
        await page.wait_for_feed("Run started: minimal")
        # The browser logs the refused request itself. Nothing else may be logged.
        unexpected = [e for e in page.errors if "404" not in e]
        assert unexpected == []
    finally:
        await api.stop()


async def test_a_chaos_click_retried_after_a_lost_answer_kills_one_worker(
    browser: Any, dsn: str
) -> None:
    api = Api(dsn, _free_port(), (ENABLE,))
    await api.start()
    try:
        page = await _open(browser, api.url)
        await page.until("() => !document.getElementById('new-run').hidden")
        await page.page.click("#new-run")
        await page.until("() => document.getElementById('c-agents').textContent === '3'")
        await page.until("() => !document.getElementById('chaos').disabled")
        keys: list[str] = []

        async def lose_the_first_answer(route: Any) -> None:
            keys.append(route.request.headers["idempotency-key"])
            answer = await route.fetch()
            if len(keys) == 1:
                await route.abort()
            else:
                await route.fulfill(response=answer)

        await page.page.route("**/chaos/kill-worker", lose_the_first_answer)
        await page.page.click("#chaos")
        await page.until("() => !document.getElementById('error-banner').hidden")
        await page.until("() => !document.getElementById('chaos').disabled")
        await page.page.click("#chaos")
        await page.until("() => document.getElementById('error-banner').hidden")
        assert len(keys) == 2
        assert keys[0] == keys[1]
        await page.wait_for_feed("stopped (killed)")
        run_id = page.page.url.split("run=")[1]
        conn = await _connect(dsn)
        try:
            killed = await conn.fetchval(
                "SELECT count(*) FROM events WHERE run_id = $1 AND type = 'worker_stopped' "
                "AND payload ->> 'reason' = 'killed'",
                run_id,
            )
        finally:
            await conn.close(timeout=5.0)
        assert killed == 1
    finally:
        await api.stop()


async def test_a_recorded_kill_that_never_landed_reads_as_unconfirmed(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    try:
        await _seed_run(conn, "run-missed", finished=True)
        await _insert(
            conn, "run-missed", "worker_started", {"worker_id": "host-7-0123456789abcdef"}
        )
        await _insert(
            conn, "run-missed", "chaos_injected", {"kind": "kill_worker", "target": "worker pid=7"}
        )
    finally:
        await conn.close(timeout=5.0)
    api = Api(dsn, _free_port(), ())
    await api.start()
    try:
        page = await _open(browser, f"{api.url}/?autoplay=0&at=end")
        await page.until("() => document.getElementById('conn').textContent === 'replay'")
        assert await page.text("#c-agents") == "1"
        report = (await page.page.locator("#report-body").inner_text()).lower()
        assert report.count("kills not confirmed") == 1
        assert page.errors == []
    finally:
        await api.stop()


async def test_the_page_reconnects_from_its_cursor_when_the_server_returns(
    browser: Any, dsn: str
) -> None:
    conn = await _connect(dsn)
    await _seed_run(conn, "run-open", finished=False)
    port = _free_port()
    first = Api(dsn, port, ())
    second = Api(dsn, port, ())
    await first.start()
    try:
        page = await _open(browser, first.url)
        await page.wait_for_feed("Run started: minimal")
        await first.stop()
        await page.until("() => document.getElementById('conn').textContent === 'reconnecting'")
        chaos = {"kind": "test", "target": "while the server was down"}
        await _insert(conn, "run-open", "chaos_injected", chaos)
        await second.start()
        await page.wait_for_feed("while the server was down")
        await page.until("() => document.getElementById('conn').textContent === 'live'")
        assert await page.text("#pos-label") == "2 / 2", "a gap or a duplicate"
        await _insert(conn, "run-open", "chaos_injected", {"kind": "test", "target": "and after"})
        await page.wait_for_feed("and after")
        assert await page.text("#pos-label") == "3 / 3"
        # A failed reconnect is logged by the browser itself. Nothing else may be.
        unexpected = [e for e in page.errors if "WebSocket connection" not in e]
        assert unexpected == []
    finally:
        await first.stop()
        await second.stop()
        await conn.close(timeout=5.0)
