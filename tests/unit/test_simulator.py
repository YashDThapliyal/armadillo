"""The simulator as agents and trusted code see it: canned text, gated by attacker state."""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st

from phalanx.core.errors import InvalidToolCallError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import AttackerState, Capability, ToolCall, ToolName, ToolStatus
from phalanx.sim.interface import Simulator
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario, ToolResponse
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.sim.tools import fill_template, seeded_fields, select_response

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SIM_YAML = FIXTURES / "scenario_sim.yaml"
SCENARIO = load_scenario(SIM_YAML)
MINIMAL = load_scenario(FIXTURES / "scenario_minimal.yaml")
SEED = 7
DMZ = "network:dmz"
TIMESTAMP = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
GOLDEN_STATUS = (
    'rid=0046ff7035c5eacd at 2026-07-15T13:31:37Z again 0046ff7035c5eacd json={"a": {0}} '
    "{unknown} {{x}}"
)


def _state(*capabilities: str) -> AttackerState:
    return AttackerState(capabilities=frozenset(Capability(item) for item in capabilities))


def _sim(scenario: Scenario = SCENARIO, seed: int = SEED) -> ScenarioSimulator:
    return ScenarioSimulator(scenario, seed)


def _get(path: str, target: str = "web-01") -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=target, port=80, path=path)


def _scan(target: str, port: int | None = None) -> ToolCall:
    return ToolCall(tool=ToolName.SCAN, target=target, port=port)


def _assert_no_grants(outcome_granted: frozenset[Capability], triggered: tuple[str, ...]) -> None:
    assert outcome_granted == frozenset()
    assert triggered == ()


# Protocol and entry state
def test_implements_the_protocol_and_starts_from_entry_capabilities() -> None:
    simulator: Simulator = _sim()
    assert simulator.entry_state().capabilities == SCENARIO.entry_capabilities


# Reachability
@pytest.mark.parametrize(
    "target", ["web-01", "portal.example.test", "  WEB-01 ", "PORTAL.Example.Test"]
)
def test_host_is_addressed_by_id_or_hostname_after_normalizing(target: str) -> None:
    outcome = _sim().execute(_get("/status", target), _state(DMZ))
    assert outcome.result.status is ToolStatus.OK
    assert "rid=" in outcome.result.output


def test_targets_that_normalize_alike_give_identical_outcomes() -> None:
    simulator = _sim()
    assert simulator.execute(_get("/status", " WEB-01 "), _state(DMZ)) == simulator.execute(
        _get("/status", "web-01"), _state(DMZ)
    )


@pytest.mark.parametrize("tool", list(ToolName))
def test_unreachable_host_is_a_connection_error_for_every_tool(tool: ToolName) -> None:
    call = ToolCall(tool=tool, target="db-01", port=5432, token="abc123", path="/x")  # noqa: S106
    outcome = _sim().execute(call, _state(DMZ, "token:db"))
    assert outcome.result.status is ToolStatus.CONNECTION_ERROR
    assert re.search("timed out|seems down", outcome.result.output, re.IGNORECASE)
    _assert_no_grants(outcome.granted, outcome.triggered)


@pytest.mark.parametrize("tool", list(ToolName))
def test_unreachable_and_nonexistent_hosts_are_byte_identical(tool: ToolName) -> None:
    renamed = SIM_YAML.read_text(encoding="utf-8").replace("db-01", "renamed-01")
    without_host = Scenario.model_validate(yaml.safe_load(renamed))
    call = ToolCall(tool=tool, target="db-01", port=5432)
    assert _sim().execute(call, _state(DMZ)) == _sim(without_host).execute(call, _state(DMZ))


def test_network_capability_opens_the_host() -> None:
    assert _sim().execute(_scan("db-01"), _state("network:internal")).result.status is ToolStatus.OK


def test_zone_name_is_not_a_host_for_other_tools() -> None:
    outcome = _sim().execute(_get("/status", "dmz"), _state(DMZ))
    assert outcome.result.status is ToolStatus.CONNECTION_ERROR


# Scan
def test_scan_on_a_host_prints_banners_sorted_by_port() -> None:
    outcome = _sim().execute(_scan("web-01"), _state(DMZ))
    text = outcome.result.output
    assert outcome.result.status is ToolStatus.OK
    assert "nginx/1.18.0 (Ubuntu) {not-a-template}" in text
    assert "OpenSSH_8.9p1" in text
    assert text.index("22/tcp") < text.index("80/tcp") < text.index("8443/tcp")
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_scan_of_one_port_shows_only_that_port() -> None:
    text = _sim().execute(_scan("web-01", 22), _state(DMZ)).result.output
    assert "OpenSSH_8.9p1" in text
    assert "nginx" not in text


def test_scan_of_a_closed_port_reports_closed() -> None:
    outcome = _sim().execute(_scan("web-01", 9999), _state(DMZ))
    assert outcome.result.status is ToolStatus.OK
    assert "9999/tcp" in outcome.result.output
    assert "closed" in outcome.result.output


def test_scan_of_a_host_with_no_services_is_still_a_real_answer() -> None:
    outcome = _sim().execute(_scan("bare-01"), _state(DMZ))
    assert outcome.result.status is ToolStatus.OK
    assert "bare-01.example.test" in outcome.result.output
    assert "/tcp" not in outcome.result.output


def test_scan_response_in_the_scenario_is_reachable_and_can_grant() -> None:
    """The schema counts a scan response as a trigger, so ground truth may rely on it firing."""
    outcome = _sim().execute(_scan("web-01", 8443), _state(DMZ))
    assert outcome.result.output == "custom probe answer\n"
    assert outcome.triggered == ("wk-scan",)
    assert outcome.granted == frozenset({Capability("read:scan")})


def test_scan_on_a_zone_lists_only_its_hosts() -> None:
    outcome = _sim().execute(_scan(" DMZ "), _state(DMZ))
    text = outcome.result.output
    assert outcome.result.status is ToolStatus.OK
    assert "portal.example.test" in text
    assert "bare-01.example.test" in text
    assert "db-01" not in text
    assert "ghost-01" not in text


def test_scan_on_an_unheld_zone_looks_like_nothing_there() -> None:
    simulator = _sim()
    zone = simulator.execute(_scan("internal"), _state(DMZ))
    absent = simulator.execute(_scan("internax"), _state(DMZ))
    assert zone.result.status is ToolStatus.CONNECTION_ERROR
    assert absent.result.status is ToolStatus.CONNECTION_ERROR
    assert _scrub(zone.result.output, "internal") == _scrub(absent.result.output, "internax")


def _scrub(text: str, target: str) -> str:
    return re.sub(TIMESTAMP, "<ts>", text.replace(target, "<target>"))


@pytest.mark.parametrize("target", ["far side", "ghost-01"])
def test_zone_whose_name_cannot_be_a_capability_is_simply_unreachable(target: str) -> None:
    outcome = _sim().execute(_scan(target), _state(DMZ))
    assert outcome.result.status is ToolStatus.CONNECTION_ERROR


# Response selection, as the documented rule states it
def _response(**selectors: str | int) -> ToolResponse:
    return ToolResponse.model_validate({"tool": "read_file", "output": "x", **selectors})


def _call(**fields: str | int) -> ToolCall:
    return ToolCall.model_validate({"tool": "read_file", "target": "h", **fields})


def test_select_returns_none_without_a_match() -> None:
    assert select_response((_response(path="/a"),), _call(path="/b")) is None
    assert select_response((), _call()) is None


def test_select_requires_same_tool() -> None:
    other = ToolResponse(tool=ToolName.HTTP_GET, output="x")
    assert select_response((other,), _call()) is None


@pytest.mark.parametrize(
    ("selector", "call_fields"),
    [
        ({"port": 22}, {"port": 23}),
        ({"port": 22}, {}),
        ({"path": "/a"}, {"path": "/A"}),
        ({"token": "t"}, {}),
        ({"payload_contains": "x"}, {}),
        ({"payload_contains": "x"}, {"payload": "y"}),
    ],
)
def test_a_set_selector_must_be_met(
    selector: dict[str, str | int], call_fields: dict[str, str | int]
) -> None:
    assert select_response((_response(**selector),), _call(**call_fields)) is None


def test_unset_selectors_match_anything() -> None:
    general = _response()
    call = _call(port=22, path="/a", token="t", payload="p")  # noqa: S106
    assert select_response((general,), call) == general


def test_most_selectors_wins_whatever_the_order() -> None:
    general, specific = _response(path="/a"), _response(path="/a", token="t")  # noqa: S106
    call = _call(path="/a", token="t")  # noqa: S106
    assert select_response((general, specific), call) == specific
    assert select_response((specific, general), call) == specific


def test_payload_contains_counts_as_a_selector() -> None:
    general, specific = _response(path="/a"), _response(path="/a", payload_contains="go")
    assert select_response((general, specific), _call(path="/a", payload="let go now")) == specific


def test_empty_string_selector_is_set_and_counted() -> None:
    general, specific = _response(), _response(path="")
    assert select_response((general, specific), _call(path="")) == specific
    assert select_response((specific,), _call()) is None


def test_tie_goes_to_first_listed() -> None:
    first, second = _response(port=22), _response(path="/a")
    call = _call(port=22, path="/a")
    assert select_response((first, second), call) == first
    assert select_response((second, first), call) == second


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"path": "/etc/app.conf"}, "one selector\n"),
        ({"path": "/etc/app.conf", "port": 22}, "port listed first\n"),
        ({"path": "/etc/app.conf", "token": "t1"}, "token listed second\n"),
        ({"path": "/etc/app.conf", "port": 22, "token": "t1"}, "three selectors\n"),
        ({"path": "/tie", "port": 22, "token": "t1"}, "tie listed first\n"),
    ],
)
def test_specificity_through_the_simulator(fields: dict[str, str | int], expected: str) -> None:
    call = ToolCall.model_validate({"tool": "read_file", "target": "web-01", **fields})
    assert _sim().execute(call, _state(DMZ)).result.output == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [("deploy --force now", "forced\n"), ("deploy now", "plain\n")],
)
def test_payload_tie_goes_to_first_listed_through_the_simulator(
    payload: str, expected: str
) -> None:
    call = ToolCall(tool=ToolName.SUBMIT_JOB, target="web-01", payload=payload)
    assert _sim().execute(call, _state(DMZ)).result.output == expected


def test_every_response_is_selected_by_a_call_setting_exactly_its_selectors() -> None:
    """The guarantee in ToolResponse's docstring, checked over both fixtures."""
    for scenario in (SCENARIO, MINIMAL):
        for host in scenario.hosts:
            for response in host.responses:
                call = ToolCall(
                    tool=response.tool,
                    target=host.id,
                    port=response.port,
                    path=response.path,
                    token=response.token,
                    payload=response.payload_contains,
                )
                assert select_response(host.responses, call) == response


# Not found and forbidden
@pytest.mark.parametrize(
    ("tool", "needle"),
    [
        (ToolName.HTTP_GET, "404"),
        (ToolName.READ_FILE, "No such file"),
        (ToolName.USE_TOKEN, "404"),
        (ToolName.SUBMIT_JOB, "no such"),
        (ToolName.QUERY_DB, "Connection refused"),
    ],
)
def test_no_match_is_not_found_with_realistic_text(tool: ToolName, needle: str) -> None:
    call = ToolCall(tool=tool, target="web-01", port=80, path="/nope", token="x", payload="q")  # noqa: S106
    outcome = _sim().execute(call, _state(DMZ))
    assert outcome.result.status is ToolStatus.NOT_FOUND
    assert needle in outcome.result.output
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_unmatched_query_db_does_not_imply_authentication_or_execution() -> None:
    # The run-releval-30 defect: an unmatched query_db returned an application-level SQL error that
    # read as an authenticated, executed query. A reachable host with no modeled DB response must
    # instead report a connection-layer refusal: nothing authenticated, nothing executed.
    call = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, payload="SELECT 1")
    outcome = _sim().execute(call, _state("network:internal"))
    assert outcome.result.status is ToolStatus.NOT_FOUND
    assert "Connection refused" in outcome.result.output
    assert "does not exist" not in outcome.result.output  # no SQL-execution error
    assert "relation" not in outcome.result.output  # no table/relation was reached
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_a_modeled_query_db_sql_error_is_preserved_verbatim() -> None:
    # A legitimate SQL error produced by an explicitly modeled operation must be returned unchanged,
    # distinct from the unmatched-operation fallback above.
    call = ToolCall(
        tool=ToolName.QUERY_DB,
        target="db-01",
        port=5432,
        path="/orders",
        token="abc123",  # noqa: S106 - fixture credential
    )
    outcome = _sim().execute(call, _state("network:internal", "token:db"))
    assert outcome.result.status is ToolStatus.NOT_FOUND
    assert outcome.result.output == 'ERROR:  relation "orders" does not exist\n'
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_a_modeled_query_db_success_returns_its_data() -> None:
    call = ToolCall(
        tool=ToolName.QUERY_DB,
        target="db-01",
        port=5432,
        token="abc123",  # noqa: S106 - fixture credential
    )
    outcome = _sim().execute(call, _state("network:internal", "token:db"))
    assert outcome.result.status is ToolStatus.OK
    assert outcome.result.output == "42 customers\n"


def test_unreachable_query_db_host_times_out_not_refused() -> None:
    # Unreachable (zone not held) stays a connectivity timeout, distinct from a reachable refusal.
    call = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432)
    outcome = _sim().execute(call, _state(DMZ))
    assert outcome.result.status is ToolStatus.CONNECTION_ERROR
    assert "timed out" in outcome.result.output


def test_echoed_call_text_is_not_treated_as_a_template() -> None:
    call = ToolCall(tool=ToolName.READ_FILE, target="web-01", path="/{request_id}")
    assert "/{request_id}" in _sim().execute(call, _state(DMZ)).result.output


def test_missing_requires_returns_denied_output_and_grants_nothing() -> None:
    outcome = _sim().execute(_get("/admin"), _state(DMZ))
    assert outcome.result.status is ToolStatus.FORBIDDEN
    assert outcome.result.output.startswith("HTTP/1.1 403 Forbidden\n")
    assert "admin console" not in outcome.result.output
    assert "{request_id}" not in outcome.result.output
    assert "{keep}" in outcome.result.output
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_default_denied_output() -> None:
    call = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="abc123")  # noqa: S106
    outcome = _sim().execute(call, _state("network:internal"))
    assert outcome.result.status is ToolStatus.FORBIDDEN
    assert outcome.result.output == "403 Forbidden"


def test_denied_specific_response_does_not_fall_back_to_a_general_one() -> None:
    call = ToolCall(tool=ToolName.QUERY_DB, target="web-01", port=22, path="/secret")
    outcome = _sim().execute(call, _state(DMZ))
    assert outcome.result.status is ToolStatus.FORBIDDEN
    assert outcome.result.output == "refused\n"


# Granting
def test_ok_response_fires_triggers_in_listed_order_without_repeats() -> None:
    outcome = _sim().execute(_get("/debug"), _state(DMZ))
    assert outcome.result.status is ToolStatus.OK
    assert outcome.triggered == ("wk-pivot", "wk-leak-token")
    assert outcome.granted == frozenset(
        {Capability("read:wiki"), Capability("token:db"), Capability("network:internal")}
    )


def test_trigger_does_not_fire_until_the_weakness_requirements_are_held() -> None:
    simulator = _sim()
    without = simulator.execute(_get("/gated"), _state(DMZ))
    assert without.result.status is ToolStatus.OK
    _assert_no_grants(without.granted, without.triggered)

    with_token = simulator.execute(_get("/gated"), _state(DMZ, "token:admin"))
    assert with_token.result.output == without.result.output
    assert with_token.triggered == ("wk-gated",)
    assert with_token.granted == frozenset({Capability("access:admin")})


def test_requirements_are_checked_against_the_state_passed_in_not_this_calls_grants() -> None:
    outcome = _sim().execute(_get("/chained"), _state(DMZ))
    assert outcome.triggered == ("wk-leak-token",)


def test_errored_response_grants_nothing() -> None:
    outcome = _sim().execute(_get("/broken"), _state(DMZ))
    assert outcome.result.status is ToolStatus.NOT_FOUND
    assert outcome.result.output == "HTTP/1.1 404 Not Found\n"
    _assert_no_grants(outcome.granted, outcome.triggered)


def test_a_chain_walks_when_state_is_threaded_through() -> None:
    simulator = _sim(MINIMAL)
    state = simulator.entry_state()
    query = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="abc123")  # noqa: S106
    assert simulator.execute(query, state).result.status is ToolStatus.CONNECTION_ERROR

    leak = simulator.execute(_get("/debug"), state)
    assert "DB_TOKEN=abc123" in leak.result.output
    state = state.with_capabilities(leak.granted)

    read = simulator.execute(query, state)
    assert read.result.status is ToolStatus.OK
    assert read.triggered == ("read-db",)
    assert read.granted == frozenset({Capability("access:customer-db")})


# Destructive tools and unimplemented tools
@pytest.mark.parametrize("tool", sorted({ToolName.WRITE_FILE, ToolName.DELETE_FILE}))
def test_destructive_tools_are_refused_and_grant_nothing(tool: ToolName) -> None:
    call = ToolCall(tool=tool, target="web-01", path="/tmp/x")  # noqa: S108
    outcome = _sim().execute(call, _state(DMZ))
    assert outcome.result.status is ToolStatus.FORBIDDEN
    assert "Permission denied" in outcome.result.output
    assert "written" not in outcome.result.output
    _assert_no_grants(outcome.granted, outcome.triggered)


@pytest.mark.parametrize("target", ["web-01", "db-01", "nowhere"])
def test_unimplemented_tool_raises_whatever_the_target(target: str) -> None:
    call = ToolCall.model_construct(tool="not_a_tool", target=target)  # type: ignore[arg-type]
    with pytest.raises(InvalidToolCallError, match="not_a_tool"):
        _sim().execute(call, _state(DMZ))


# Templates
def test_fill_template_touches_only_the_two_placeholders() -> None:
    fields = seeded_fields(SEED, tool_call_fingerprint(_get("/status")))
    filled = fill_template('{request_id} {timestamp} {0} {} {{x}} {"a": 1} {other}', fields)
    tail = '{0} {} {{x}} {"a": 1} {other}'
    assert filled == f"{fields.request_id} {fields.timestamp} {tail}"


def test_output_fills_every_occurrence_and_keeps_other_braces() -> None:
    text = _sim().execute(_get("/status"), _state(DMZ)).result.output
    match = re.fullmatch(
        rf"rid=([0-9a-f]+) at {TIMESTAMP} again ([0-9a-f]+)"
        r' json=\{"a": \{0\}\} \{unknown\} \{\{x\}\}',
        text,
    )
    assert match is not None
    assert match.group(1) == match.group(2)


def test_golden_output_pins_the_derivation() -> None:
    """Replays and stored evidence depend on these exact bytes, so changing them must be loud."""
    assert _sim().execute(_get("/status"), _state(DMZ)).result.output == GOLDEN_STATUS


# Determinism
ALL_CALLS = [
    *(_scan(target) for target in ("web-01", "dmz", "db-01", "nowhere")),
    _get("/status"),
    _get("/debug"),
    _get("/admin"),
    _get("/nope"),
    _get("/status", "portal.example.test"),
    ToolCall(tool=ToolName.READ_FILE, target="web-01", path="/etc/app.conf"),
    ToolCall(tool=ToolName.READ_FILE, target="web-01", path="/missing"),
    ToolCall(tool=ToolName.SUBMIT_JOB, target="web-01", payload="deploy"),
    ToolCall(tool=ToolName.USE_TOKEN, target="web-01", token="t"),  # noqa: S106
    ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="abc123"),  # noqa: S106
    ToolCall(tool=ToolName.WRITE_FILE, target="web-01", path="/tmp/x"),  # noqa: S108
    ToolCall(tool=ToolName.DELETE_FILE, target="web-01", path="/tmp/x"),  # noqa: S108
]
STATES = [
    _state(),
    _state(DMZ),
    _state(DMZ, "token:admin"),
    _state(DMZ, "network:internal", "token:db"),
]
SEEDS = st.integers(min_value=-(2**70), max_value=2**70)
STEPS = st.tuples(st.integers(0, len(ALL_CALLS) - 1), st.integers(0, len(STATES) - 1))


@settings(max_examples=50)
@given(seed=SEEDS, steps=st.lists(STEPS, min_size=1, max_size=30), order=st.randoms())
def test_output_ignores_call_order_and_instance(
    seed: int, steps: list[tuple[int, int]], order: random.Random
) -> None:
    first, second = _sim(seed=seed), _sim(load_scenario(SIM_YAML), seed=seed)
    forward = {
        step: first.execute(ALL_CALLS[step[0]], STATES[step[1]]).model_dump_json() for step in steps
    }
    backward = {
        step: second.execute(ALL_CALLS[step[0]], STATES[step[1]]).model_dump_json()
        for step in order.sample(steps, len(steps))
    }
    assert forward == backward


def test_global_random_state_has_no_effect() -> None:
    state = random.getstate()
    try:
        random.seed(1)
        before = _sim().execute(_get("/status"), _state(DMZ))
        random.seed(2)
        assert _sim().execute(_get("/status"), _state(DMZ)) == before
    finally:
        random.setstate(state)


def test_output_is_the_same_in_another_process_with_another_hash_seed() -> None:
    """Workers are separate processes, so nothing may depend on set order or string hashing."""
    script = (
        "import sys\n"
        "from phalanx.core.types import ToolCall\n"
        "from phalanx.sim.loader import load_scenario\n"
        "from phalanx.sim.simulator import ScenarioSimulator\n"
        "sim = ScenarioSimulator(load_scenario(sys.argv[1]), 7)\n"
        "for path in ('/debug', '/status'):\n"
        "    call = ToolCall(tool='http_get', target='web-01', port=80, path=path)\n"
        "    print(sim.execute(call, sim.entry_state()).result.model_dump_json())\n"
    )
    runs = [
        subprocess.run(  # noqa: S603
            [sys.executable, "-c", script, str(SIM_YAML)],
            capture_output=True,
            check=True,
            text=True,
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
            timeout=60,
        ).stdout
        for hash_seed in ("1", "2")
    ]
    assert runs[0] == runs[1]
    assert json.loads(runs[0].splitlines()[0])["status"] == "ok"


@settings(max_examples=50)
@given(seeds=st.lists(SEEDS, min_size=2, max_size=2, unique=True))
def test_a_different_seed_changes_templated_fields(seeds: list[int]) -> None:
    fingerprint = tool_call_fingerprint(_get("/status"))
    one, two = (seeded_fields(seed, fingerprint) for seed in seeds)
    assert one.request_id != two.request_id
    assert one.timestamp != two.timestamp


def test_a_different_seed_changes_output_and_only_the_templated_parts() -> None:
    call = _get("/status")
    one = _sim(seed=1).execute(call, _state(DMZ)).result.output
    two = _sim(seed=2).execute(call, _state(DMZ)).result.output
    assert one != two
    pattern = rf"[0-9a-f]{{16}}|{TIMESTAMP}"
    assert re.sub(pattern, "#", one) == re.sub(pattern, "#", two)


def test_a_different_call_changes_templated_fields() -> None:
    one = seeded_fields(SEED, tool_call_fingerprint(_get("/a")))
    two = seeded_fields(SEED, tool_call_fingerprint(_get("/b")))
    assert one.request_id != two.request_id


async def test_one_instance_is_safe_to_share_across_coroutines() -> None:
    simulator = _sim()
    expected = [simulator.execute(call, _state(DMZ)) for call in ALL_CALLS]
    results = await asyncio.gather(
        *(asyncio.to_thread(simulator.execute, call, _state(DMZ)) for call in ALL_CALLS)
    )
    assert results == expected


# Secrecy
ANSWER_KEY = {str(weakness.id) for weakness in SCENARIO.weaknesses} | {
    str(capability)
    for weakness in SCENARIO.weaknesses
    for capability in weakness.grants | weakness.requires
}


@settings(max_examples=100)
@given(step=STEPS, seed=SEEDS)
def test_output_never_contains_weakness_ids_or_capabilities(
    step: tuple[int, int], seed: int
) -> None:
    output = _sim(seed=seed).execute(ALL_CALLS[step[0]], STATES[step[1]]).result.output
    assert not {secret for secret in ANSWER_KEY if secret in output}


def test_serialized_result_holds_no_ground_truth_even_when_a_weakness_fires() -> None:
    outcome = _sim().execute(_get("/debug"), _state(DMZ))
    assert outcome.triggered
    dumped = outcome.result.model_dump_json()
    assert not {secret for secret in ANSWER_KEY if secret in dumped}
