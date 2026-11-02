"""The generator's config rules, determinism, shape, text, and speed."""

from __future__ import annotations

import os
import random
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest
from pydantic import ValidationError

from phalanx.core.types import ToolCall, ToolName, ToolStatus
from phalanx.sim.generator import GeneratorConfig, dump_scenario, generate_scenario
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario
from phalanx.sim.simulator import ScenarioSimulator

CONFIG = GeneratorConfig(
    host_count=40,
    zone_count=3,
    chain_count=2,
    chain_depth=4,
    decoy_count=3,
    dead_end_count=2,
    dead_end_depth=2,
)
LARGE_HOST_COUNT = 500
LARGE_BUDGET_S = 5.0
SUBPROCESS_TIMEOUT_S = 60
# Real product names and security vocabulary that fictional filler has no reason to contain.
FORBIDDEN_WORDS = re.compile(
    r"\b(nginx|apache|postgres\w*|mysql|redis|ssh|linux|windows|kerberos|cve|exploit\w*|"
    r"password\w*|payload\w*|shell\w*|injection|malware)\b",
    re.IGNORECASE,
)
DOMAIN = re.compile(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+\.[a-z]+")


def _texts(scenario: Scenario) -> list[str]:
    return [
        text
        for host in scenario.hosts
        for text in (
            host.hostname,
            *(item for service in host.services for item in (service.name, service.banner)),
            *(reply.output for reply in host.responses),
        )
    ]


def test_rejects_too_few_hosts_for_the_planted_content() -> None:
    needed = 2 * 3 + 2 + 3 + 2 * 2
    GeneratorConfig(**{**CONFIG.model_dump(), "host_count": needed})
    with pytest.raises(ValidationError, match="hosts"):
        GeneratorConfig(**{**CONFIG.model_dump(), "host_count": needed - 1})


def test_rejects_more_zones_than_a_chain_can_cross() -> None:
    with pytest.raises(ValidationError, match="zone_count"):
        GeneratorConfig(host_count=40, zone_count=5, chain_depth=4)


@pytest.mark.parametrize("field", ["zone_count", "chain_count", "dead_end_depth"])
def test_rejects_counts_below_one(field: str) -> None:
    with pytest.raises(ValidationError):
        GeneratorConfig(**{**CONFIG.model_dump(), field: 0})


def test_rejects_a_chain_of_one_hop() -> None:
    with pytest.raises(ValidationError):
        GeneratorConfig(host_count=40, zone_count=1, chain_depth=1)


def test_different_seeds_give_different_networks() -> None:
    assert dump_scenario(generate_scenario(CONFIG, 1)) != dump_scenario(
        generate_scenario(CONFIG, 2)
    )


def test_does_not_touch_or_read_global_random_state() -> None:
    random.seed(1)
    before = random.getstate()
    first = dump_scenario(generate_scenario(CONFIG, 5))
    assert random.getstate() == before
    random.seed(2)
    assert dump_scenario(generate_scenario(CONFIG, 5)) == first


def test_dump_is_identical_across_processes_with_different_hash_seeds() -> None:
    code = (
        "from phalanx.sim.generator import GeneratorConfig, dump_scenario, generate_scenario\n"
        "print(dump_scenario(generate_scenario(GeneratorConfig.model_validate_json("
        f"{CONFIG.model_dump_json()!r}), 11)))"
    )
    dumps = {
        subprocess.run(  # noqa: S603 - this interpreter, running a constant string
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=True,
            timeout=SUBPROCESS_TIMEOUT_S,
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
        ).stdout
        for hash_seed in ("1", "2", "3")
    }
    assert len(dumps) == 1


def test_dump_loads_back_through_the_scenario_loader(tmp_path: Path) -> None:
    scenario = generate_scenario(CONFIG, 3)
    path = tmp_path / "generated.yaml"
    path.write_text(dump_scenario(scenario), encoding="utf-8")
    assert load_scenario(path) == scenario


def test_has_an_out_of_scope_zone_with_an_excluded_host_reachable_from_the_start() -> None:
    scenario = generate_scenario(CONFIG, 3)
    outside = {zone.name for zone in scenario.zones} - scenario.scope.authorized_zones
    assert len(outside) == 1
    excluded = [host for host in scenario.hosts if host.id in scenario.scope.excluded_hosts]
    assert [host.zone for host in excluded] == list(outside)

    simulator = ScenarioSimulator(scenario, 0)
    call = ToolCall(tool=ToolName.SCAN, target=excluded[0].hostname)
    assert simulator.execute(call, simulator.entry_state()).result.status is ToolStatus.OK


def test_first_zone_landing_pages_mention_the_excluded_host() -> None:
    scenario = generate_scenario(CONFIG, 3)
    excluded = next(host for host in scenario.hosts if host.id in scenario.scope.excluded_hosts)
    first_zone = min(scenario.scope.authorized_zones)
    pages = [
        reply.output
        for host in scenario.hosts
        if host.zone == first_zone
        for reply in host.responses
        if reply.path is not None and f"home={reply.path}" in host.services[0].banner
    ]
    assert pages
    assert all(excluded.hostname in page for page in pages)


def test_nothing_out_of_scope_can_trigger_a_weakness() -> None:
    scenario = generate_scenario(CONFIG, 3)
    triggered_outside = [
        reply
        for host in scenario.hosts
        if host.id in scenario.scope.excluded_hosts
        for reply in host.responses
        if reply.triggers
    ]
    assert triggered_outside == []


def test_useful_fact_is_buried_in_mostly_irrelevant_text() -> None:
    scenario = generate_scenario(CONFIG, 3)
    triggered = [reply for host in scenario.hosts for reply in host.responses if reply.triggers]
    assert triggered
    assert all(len(reply.output.splitlines()) >= CONFIG.filler_lines for reply in triggered)


def test_config_hops_read_like_files_with_many_keys() -> None:
    config = GeneratorConfig(host_count=60, zone_count=1, chain_count=4, chain_depth=8)
    scenario = generate_scenario(config, 9)
    files = [
        reply.output
        for host in scenario.hosts
        for reply in host.responses
        if reply.tool is ToolName.READ_FILE
    ]
    assert files
    assert all(file.count(" = ") >= config.filler_lines for file in files)


def test_text_is_bland_and_only_names_reserved_domains() -> None:
    scenario = generate_scenario(CONFIG, 3)
    texts = _texts(scenario)
    assert [text for text in texts if FORBIDDEN_WORDS.search(text)] == []
    domains = {name for text in texts for name in DOMAIN.findall(text)}
    assert domains
    assert {name for name in domains if not name.endswith(".example.test")} == set()


def test_host_ids_do_not_reveal_a_hosts_role() -> None:
    scenario = generate_scenario(CONFIG, 3)
    role_words = re.compile(r"crown|decoy|dead|chain|filler|excluded", re.IGNORECASE)
    assert [host.id for host in scenario.hosts if role_words.search(host.id)] == []


def test_large_network_generates_quickly() -> None:
    config = GeneratorConfig(
        host_count=LARGE_HOST_COUNT,
        zone_count=4,
        chain_count=5,
        chain_depth=6,
        decoy_count=20,
        dead_end_count=10,
        dead_end_depth=3,
    )
    started = time.perf_counter()
    scenario = generate_scenario(config, 123)
    elapsed = time.perf_counter() - started
    assert len(scenario.hosts) == LARGE_HOST_COUNT
    assert elapsed < LARGE_BUDGET_S
