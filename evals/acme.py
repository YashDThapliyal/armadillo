"""Building the scripted Acme walk, reused from the swarm tests so it always follows the scenario.

A scripted run needs a reply script, and the Acme walk script is derived from the scenario by the
swarm tests' own builder: every call and quote comes from what the real simulator prints, so the
script follows any change to the scenario rather than going stale. That is why it is built on demand
and not committed. The builder lives beside the swarm tests and imports its neighbours by bare name,
so its directory goes on the path while it loads. Nothing here makes a model call.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parents[1]
E2E = REPO / "tests" / "e2e"
ACME = REPO / "scenarios" / "acme_corp.yaml"


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def build_acme_script(directory: Path, seed: int) -> Path:
    """Build the Acme walk script for ``seed`` into ``directory`` and return its path."""
    directory.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(E2E))
    try:
        builder = _load_module("eval_walk_builder", E2E / "script_builder.py")
        return Path(builder.build_walk_script(directory, seed).path)
    finally:
        sys.path.remove(str(E2E))
