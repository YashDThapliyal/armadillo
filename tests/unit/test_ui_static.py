"""Static and reducer checks for the single-page UI (WP-U.1). The UI has no Python code; these
tests run its Node reducer tests and guard the two properties that are easy to break silently:
pinned scripts and no innerHTML on untrusted text."""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
UI = REPO / "ui"
NODE_TIMEOUT_S = 60
FORBIDDEN_SINKS = ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write")
PINNED_CDN = re.compile(r"^https://cdn\.jsdelivr\.net/npm/[\w.-]+@\d+\.\d+\.\d+/")


def _own_js() -> list[Path]:
    return sorted(p for p in UI.glob("*.js"))


def test_node_reducer_tests_pass() -> None:
    node = shutil.which("node")
    assert node is not None, "node is required for the UI reducer tests and is not on PATH"
    result = subprocess.run(  # noqa: S603 - fixed argv, no untrusted input
        [node, "--test", *map(str, sorted(UI.glob("*.test.js")))],
        capture_output=True,
        text=True,
        timeout=NODE_TIMEOUT_S,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_every_ui_module_parses(tmp_path: Path) -> None:
    """Entry modules such as app.js are imported by no reducer test, so a syntax slip there would
    otherwise reach the browser as a blank page. A .mjs copy makes node read each one as a
    module."""
    node = shutil.which("node")
    assert node is not None
    for path in _own_js():
        copy = tmp_path / f"{path.stem}.mjs"
        copy.write_text(path.read_text())
        result = subprocess.run(  # noqa: S603 - fixed argv, no untrusted input
            [node, "--check", str(copy)],
            capture_output=True,
            text=True,
            timeout=NODE_TIMEOUT_S,
            check=False,
        )
        assert result.returncode == 0, f"{path.name}: {result.stderr}"


def test_index_scripts_are_pinned_or_local() -> None:
    html = (UI / "index.html").read_text()
    sources = re.findall(r"<script[^>]*\bsrc=\"([^\"]+)\"", html)
    assert sources, "index.html loads no scripts"
    for src in sources:
        if src.startswith(("http://", "https://", "//")):
            assert PINNED_CDN.match(src), f"unpinned remote script: {src}"
        else:
            assert (UI / src).is_file(), f"script {src} missing"


def test_no_html_injection_sinks_in_ui_code() -> None:
    files = _own_js()
    assert UI / "app.js" in files
    for path in files:
        text = path.read_text()
        for sink in FORBIDDEN_SINKS:
            assert sink not in text, f"{path.name} uses {sink}"


def test_fixture_copy_matches_contract_fixture() -> None:
    assert (UI / "fixtures" / "events_sample.jsonl").read_bytes() == (
        REPO / "tests" / "fixtures" / "events_sample.jsonl"
    ).read_bytes()
