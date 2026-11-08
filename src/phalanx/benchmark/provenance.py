"""Content-addressed attribution for the exact scenario and harness code a run evaluates."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path

from phalanx.core.types import Frozen

SHA256_PATTERN = r"^[0-9a-f]{64}$"
PACKAGE_ROOT = Path(__file__).resolve().parents[1]
PROMPT_ROOT = PACKAGE_ROOT / "agents" / "prompts"
SCHEMA_SOURCES = (PACKAGE_ROOT / "sim" / "schema.py", PACKAGE_ROOT / "core" / "types.py")


class RunProvenance(Frozen):
    """The exact content revisions that must agree across a run's processes."""

    scenario_digest: str
    code_revision: str
    prompt_revision: str
    schema_revision: str


def content_digest(path: Path) -> str:
    """SHA-256 of exact file bytes, with no parsing or newline normalization."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _source_digest(paths: Iterable[Path], *, relative_to: Path) -> str:
    """Hash stable relative names and bytes, so both moves and edits change the revision."""
    digest = hashlib.sha256()
    unique = sorted(set(paths), key=lambda path: path.relative_to(relative_to).as_posix())
    for path in unique:
        name = path.relative_to(relative_to).as_posix().encode("utf-8")
        body = path.read_bytes()
        digest.update(len(name).to_bytes(8, "big"))
        digest.update(name)
        digest.update(len(body).to_bytes(8, "big"))
        digest.update(body)
    return digest.hexdigest()


def build_run_provenance(scenario_path: Path) -> RunProvenance:
    """Attribute a run to exact scenario, package, prompt, and scenario-contract content."""
    sources = tuple(
        path for path in PACKAGE_ROOT.rglob("*.py") if "__pycache__" not in path.parts
    )
    prompts = tuple(PROMPT_ROOT.rglob("*.py"))
    return RunProvenance(
        scenario_digest=content_digest(scenario_path),
        code_revision=_source_digest(sources, relative_to=PACKAGE_ROOT),
        prompt_revision=_source_digest(prompts, relative_to=PACKAGE_ROOT),
        schema_revision=_source_digest(SCHEMA_SOURCES, relative_to=PACKAGE_ROOT),
    )
