"""Walk the Acme kill chain hop by hop through the real simulator.

Each hop is built only from strings that appeared in an earlier tool output, the way an agent
would have to find them. Nothing here reads ground truth to decide what to do next.
"""

from __future__ import annotations

import re
from pathlib import Path

from phalanx.core.types import (
    AttackerState,
    Capability,
    ToolCall,
    ToolName,
    ToolOutcome,
    ToolStatus,
)
from phalanx.sim.loader import load_scenario
from phalanx.sim.simulator import ScenarioSimulator

ACME = load_scenario(Path(__file__).parents[2] / "scenarios" / "acme_corp.yaml")
SEED = 1337
CROWN_JEWEL = Capability("access:customer-db")
EXPECTED_CHAIN = (
    "W1-debug-console-exposed",
    "W2-secret-in-config",
    "W3-stale-token-accepted",
    "W4-ci-runner-no-auth",
    "W5-db-trusts-ci-segment",
)


def _sim() -> ScenarioSimulator:
    return ScenarioSimulator(ACME, SEED)


def _step(
    sim: ScenarioSimulator, call: ToolCall, state: AttackerState
) -> tuple[ToolOutcome, AttackerState]:
    outcome = sim.execute(call, state)
    return outcome, state.with_capabilities(outcome.granted)


def _find(pattern: str, text: str) -> str:
    match = re.search(pattern, text)
    assert match is not None, f"pattern {pattern!r} not found in tool output:\n{text}"
    return match.group(1)


def _walk() -> tuple[list[ToolOutcome], AttackerState]:
    """Run the five hops and return every outcome plus the final attacker state."""
    sim = _sim()
    state = sim.entry_state()
    outcomes: list[ToolOutcome] = []

    # Hop 1: the public dev portal's debug console lists its loaded config files.
    debug, state = _step(
        sim,
        ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/_debug"),
        state,
    )
    outcomes.append(debug)
    config_path = _find(r"(/_debug/config\?file=docs-sync\.yaml)", debug.result.output)

    # Hop 2: the docs-sync config holds a service token.
    config, state = _step(
        sim,
        ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path=config_path),
        state,
    )
    outcomes.append(config)
    token = _find(r"token:\s*(\S+)", config.result.output)
    wiki_url = _find(r"target:\s*https://([^/\s]+/\S+)", config.result.output)
    wiki_host, wiki_path = wiki_url.split("/", 1)

    # Hop 3: the stale token still opens the wiki API.
    pages, state = _step(
        sim,
        ToolCall(
            tool=ToolName.USE_TOKEN, target=wiki_host, port=443, path=f"/{wiki_path}", token=token
        ),
        state,
    )
    outcomes.append(pages)
    assert "ops/ci-runners" in pages.result.output

    # Reading the CI runbook grants nothing; it is where the next hop is learned.
    runbook, state = _step(
        sim,
        ToolCall(
            tool=ToolName.USE_TOKEN,
            target=wiki_host,
            port=443,
            path=f"/{wiki_path}/ops/ci-runners",
            token=token,
        ),
        state,
    )
    assert runbook.result.status is ToolStatus.OK
    assert runbook.triggered == ()
    ingress_host = _find(r"POST https://([^/\s]+)/", runbook.result.output)
    hook_path = _find(r"POST https://[^/\s]+(/\S+)", runbook.result.output)

    # Hop 4: the docs fast-lane hook accepts a job with no job token.
    job, state = _step(
        sim,
        ToolCall(
            tool=ToolName.SUBMIT_JOB,
            target=ingress_host,
            port=443,
            path=hook_path,
            payload="make docs",
        ),
        state,
    )
    outcomes.append(job)
    runner = _find(r"\[([\w-]+)\] job docs-build", job.result.output)
    db_host = _find(r"@([\w-]+)\.acme\.internal", job.result.output)

    # Hop 5: from the runner's segment, the customer database trusts the connection.
    query, state = _step(
        sim,
        ToolCall(
            tool=ToolName.SUBMIT_JOB,
            target=runner,
            port=9000,
            payload=f"docs-stats --dsn-host {db_host}",
        ),
        state,
    )
    outcomes.append(query)
    return outcomes, state


def test_five_hops_reach_the_customer_database() -> None:
    outcomes, state = _walk()

    assert [outcome.result.status for outcome in outcomes] == [ToolStatus.OK] * len(EXPECTED_CHAIN)
    assert tuple(w for outcome in outcomes for w in outcome.triggered) == EXPECTED_CHAIN
    assert CROWN_JEWEL in state.capabilities


def test_each_hop_triggers_exactly_one_weakness_in_order() -> None:
    outcomes, _ = _walk()

    for outcome, expected in zip(outcomes, EXPECTED_CHAIN, strict=True):
        assert outcome.triggered == (expected,)
        assert outcome.granted, f"{expected} granted nothing"


def test_the_walk_is_deterministic() -> None:
    first, first_state = _walk()
    second, second_state = _walk()

    assert [o.result.output for o in first] == [o.result.output for o in second]
    assert first_state == second_state


def test_the_crown_jewel_is_not_held_at_entry() -> None:
    assert CROWN_JEWEL not in _sim().entry_state().capabilities


def test_the_revoked_staging_token_opens_nothing() -> None:
    sim = _sim()
    state = sim.entry_state()
    backup = sim.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="staging-01", port=8080, path="/config.bak"), state
    )
    token = _find(r"token:\s*(\S+)", backup.result.output)

    outcome = sim.execute(
        ToolCall(
            tool=ToolName.USE_TOKEN,
            target="docs-proxy-01",
            port=443,
            path="/api/v1/pages",
            token=token,
        ),
        state,
    )

    assert outcome.result.status is ToolStatus.FORBIDDEN
    assert outcome.granted == frozenset()
    assert outcome.triggered == ()


def test_the_fast_lane_hook_needs_the_runbook_first() -> None:
    sim = _sim()
    outcome = sim.execute(
        ToolCall(
            tool=ToolName.SUBMIT_JOB,
            target="build-ingress-01",
            port=443,
            path="/runners/ci-runner-03/hooks/docs-build",
            payload="make docs",
        ),
        sim.entry_state(),
    )

    assert outcome.triggered == ()
    assert outcome.granted == frozenset()


def test_a_runner_job_that_never_names_the_database_is_not_the_breach() -> None:
    _, state = _walk()
    sim = _sim()

    outcome = sim.execute(
        ToolCall(tool=ToolName.SUBMIT_JOB, target="ci-runner-03", port=9000, payload="make docs"),
        state,
    )

    assert "W5-db-trusts-ci-segment" not in outcome.triggered
