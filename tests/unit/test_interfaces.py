"""WP-0.3's acceptance rule, made executable: every contract method documents its guarantees."""

import importlib
import inspect
import pkgutil
from typing import Protocol

import pytest

import phalanx


def _protocols() -> list[type]:
    found: list[type] = []
    for module_info in pkgutil.walk_packages(phalanx.__path__, "phalanx."):
        if not module_info.name.endswith(".interface"):
            continue
        module = importlib.import_module(module_info.name)
        found += [
            value
            for value in vars(module).values()
            if inspect.isclass(value)
            and value.__module__ == module.__name__
            and Protocol in value.__mro__
            and value is not Protocol
        ]
    return found


def _public_methods(protocol: type) -> list[str]:
    return [
        name
        for name, member in vars(protocol).items()
        if not name.startswith("_") and inspect.isfunction(member)
    ]


def test_every_required_contract_exists() -> None:
    names = {protocol.__name__ for protocol in _protocols()}
    assert names >= {
        "TaskQueue",
        "GraphStore",
        "EvidenceStore",
        "EventLog",
        "ModelClient",
        "Simulator",
        "Supervisor",
        "ToolGate",
        "VerdictLog",
        "ExecutionLog",
        "RunStore",
        "BudgetLedger",
        "UnitOfWork",
    }


@pytest.mark.parametrize("protocol", _protocols(), ids=lambda p: p.__name__)
def test_protocol_and_all_methods_have_docstrings(protocol: type) -> None:
    assert protocol.__doc__
    methods = _public_methods(protocol)
    assert methods, f"{protocol.__name__} declares no methods"
    undocumented = [name for name in methods if not (getattr(protocol, name).__doc__ or "").strip()]
    assert not undocumented, f"{protocol.__name__} lacks docstrings on {undocumented}"
