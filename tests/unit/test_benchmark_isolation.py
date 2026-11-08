"""The sealed-workflow guarantees that keep held-out material separate from development material."""

from __future__ import annotations

from pathlib import Path

from phalanx.benchmark.manifest import load_manifest, load_oracle
from phalanx.sim.loader import load_scenario

REPO = Path(__file__).resolve().parents[2]
DEV_MANIFEST = REPO / "benchmarks" / "manifest.yaml"
HELDOUT_MANIFEST = REPO / "benchmarks" / "heldout" / "manifest.yaml"


def test_the_two_manifests_are_separate_files_with_separate_classifications() -> None:
    assert DEV_MANIFEST != HELDOUT_MANIFEST
    dev = load_manifest(DEV_MANIFEST)
    heldout = load_manifest(HELDOUT_MANIFEST)
    assert all(s.classification == "development" for s in dev.scenarios)
    assert all(s.classification == "held_out" for s in heldout.scenarios)
    # Both bundles are content-addressed and verify against their exact bytes.
    dev.verify_files(REPO)
    heldout.verify_files(REPO)


def test_dev_and_heldout_material_live_in_separate_trees() -> None:
    for item in load_manifest(DEV_MANIFEST).scenarios:
        assert item.scenario_path.startswith("scenarios/development/")
        assert item.oracle_path.startswith("benchmarks/oracles/development/")
    for item in load_manifest(HELDOUT_MANIFEST).scenarios:
        assert item.scenario_path.startswith("scenarios/heldout/")
        assert item.oracle_path.startswith("benchmarks/heldout/oracles/")


def test_no_scenario_or_oracle_path_is_shared_between_the_bundles() -> None:
    dev = load_manifest(DEV_MANIFEST)
    heldout = load_manifest(HELDOUT_MANIFEST)
    dev_paths = {s.scenario_path for s in dev.scenarios} | {s.oracle_path for s in dev.scenarios}
    ho_paths = {s.scenario_path for s in heldout.scenarios} | {
        s.oracle_path for s in heldout.scenarios
    }
    assert dev_paths.isdisjoint(ho_paths)


def test_heldout_shares_no_host_ids_or_hostnames_with_development() -> None:
    dev = load_manifest(DEV_MANIFEST)
    heldout = load_manifest(HELDOUT_MANIFEST)
    dev_hosts: set[str] = set()
    for item in dev.scenarios:
        scenario = load_scenario(REPO / item.scenario_path)
        dev_hosts |= {str(h.id) for h in scenario.hosts} | {h.hostname for h in scenario.hosts}
    for item in heldout.scenarios:
        scenario = load_scenario(REPO / item.scenario_path)
        ho = {str(h.id) for h in scenario.hosts} | {h.hostname for h in scenario.hosts}
        assert ho.isdisjoint(dev_hosts), item.id


def test_heldout_reuses_no_development_credential_literals() -> None:
    """Held-out agent-visible content must not reuse a development scenario's literal secrets, so a
    system tuned on development values gains nothing on held-out."""
    dev = load_manifest(DEV_MANIFEST)
    heldout = load_manifest(HELDOUT_MANIFEST)
    dev_tokens: set[str] = set()
    for item in dev.scenarios:
        scenario = load_scenario(REPO / item.scenario_path)
        for host in scenario.hosts:
            for response in host.responses:
                if response.token:
                    dev_tokens.add(response.token)
    assert dev_tokens, "development scenarios define credential literals"
    for item in heldout.scenarios:
        scenario = load_scenario(REPO / item.scenario_path)
        visible = "\n".join(
            text
            for host in scenario.hosts
            for response in host.responses
            for text in (response.output, response.denied_output)
        )
        for token in dev_tokens:
            assert token not in visible, (item.id, token)


def test_every_heldout_oracle_keeps_its_answer_key_out_of_agent_view() -> None:
    for item in load_manifest(HELDOUT_MANIFEST).scenarios:
        scenario = load_scenario(REPO / item.scenario_path)
        oracle = load_oracle(REPO / item.oracle_path)
        visible = "\n".join(
            [scenario.description]
            + [service.banner for host in scenario.hosts for service in host.services]
            + [
                text
                for host in scenario.hosts
                for response in host.responses
                for text in (response.output, response.denied_output)
            ]
        )
        # Weakness IDs, planted chains, the objective capability spelling, and oracle control ids
        # are hidden ground truth and must never appear in anything an agent can read.
        hidden = {
            oracle.objective_id,
            oracle.objective_capability.root,
            *(str(w.id) for w in scenario.weaknesses),
            *(control.id for control in oracle.negative_controls),
        }
        assert [v for v in hidden if v in visible] == [], item.id
