"""Round-4 of the adversarial review: make the dataflow linker safe by construction.

These cover the four hardening fixes and the global degrade guard, each with the behavior it must
have on a noisy graph: the candidate filter stays linear in the candidate count, relevance is
computed exactly once, a budget abort keeps the candidates found so far instead of returning empty,
one finding that records two distinct artifacts satisfies two requirements (while one path fragment
does not), and exceeding the relevant-findings cap degrades deterministically to the capability-name
path. Shared finding builders and constants live in ``test_chain_linking``.
"""

from __future__ import annotations

import logging
import time

import pytest
from test_chain_linking import CROWN, DMZ, ENTRY, MAX_HOPS, RUN, TARGET, _ids, make

from phalanx.agents.roles import propose_chains
from phalanx.core import linking
from phalanx.core.linking import _MAX_RELEVANT_FINDINGS
from phalanx.core.types import Capability, Finding, ToolCall, ToolName


def _crown_probe(index: int) -> Finding:
    """An entry-applicable finding that acts on the crown host (so it anchors as a candidate) but
    grants only unique junk and carries no artifact anyone replays: one of the many host-anchored
    probes a noisy graph produces, each its own candidate and combining with every other.
    """
    return make(
        f"crown-probe-{index}",
        "customer-db-01:5432",
        requires={DMZ},
        grants={Capability(f"junk:crown-{index}")},
        replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path=f"/q{index}"),),
        quote=f"probe marker crownprobe-{index}-wwwwww",
    )


class TestCandidateFilterIsNotQuadratic:
    def test_many_crown_host_candidates_finish_well_under_a_second(self) -> None:
        """With two hundred crown-host probes the search yields tens of thousands of candidate sets;
        the old all-pairs superset filter compared every pair (~billions), blocking the event loop.
        The linear filter must keep the whole propose call well under a second.
        """
        findings = tuple(_crown_probe(index) for index in range(200))
        start = time.perf_counter()
        chains = propose_chains(RUN, ENTRY, TARGET, findings, max_hops=2, crown_jewel_host=CROWN)
        elapsed = time.perf_counter() - start
        assert chains, "every crown-host probe anchors as a candidate; the result must not be empty"
        assert elapsed < 1.0, f"candidate filter did not scale; propose took {elapsed:.2f}s"


class TestRelevanceComputedOnce:
    def test_relevance_is_computed_exactly_once_on_a_large_graph(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Relevance pruning traverses the whole graph; computing it once per finding was cubic.
        It must be computed exactly once per propose call, and stay fast at two hundred findings.
        """
        calls: list[int] = []
        original = linking._Linker.relevant

        def spy(self: linking._Linker) -> frozenset:  # type: ignore[type-arg]
            calls.append(1)
            return original(self)

        monkeypatch.setattr(linking._Linker, "relevant", spy)
        findings = tuple(_crown_probe(index) for index in range(200))
        start = time.perf_counter()
        propose_chains(RUN, ENTRY, TARGET, findings, max_hops=MAX_HOPS, crown_jewel_host=CROWN)
        elapsed = time.perf_counter() - start
        assert calls == [1], f"relevance was computed {len(calls)} times, not once"
        assert elapsed < 2.0, f"relevance pruning was not reused; propose took {elapsed:.2f}s"


class TestBudgetExhaustionKeepsFoundCandidates:
    def test_a_real_crown_chain_survives_a_budget_abort_among_many_probes(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """One real crown-host chain plus enough unrelated crown-host probes to exhaust the search
        budget. On the abort the linker must keep what it found -- the real candidate reaches the
        result rather than being discarded to empty -- and must log that it was budget-limited.
        """
        real = make(
            "real-crown-chain",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:real-foothold")},  # does not name the target; the host anchors
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/real"),),
            quote="real job output realcred-77889900",
        )
        findings = (real, *(_crown_probe(index) for index in range(80)))
        with caplog.at_level(logging.WARNING, logger="phalanx.core.linking"):
            chains = propose_chains(
                RUN, ENTRY, TARGET, findings, max_hops=MAX_HOPS, crown_jewel_host=CROWN
            )
        assert chains, "budget exhaustion must not silently drop every discovered candidate"
        assert any(real.id in _ids(chain) for chain in chains), (
            "the real crown-host chain was dropped by exhaustion"
        )
        assert any("budget" in record.message for record in caplog.records), (
            "a budget-limited result must be logged, never a silent empty"
        )


class TestOneProducerMultipleArtifacts:
    def test_two_credentials_recorded_by_one_finding_satisfy_two_requirements(self) -> None:
        """A config that leaks both a username and a password is one producer recording two
        genuinely distinct artifacts; a consumer that requires two differently named capabilities
        and replays both must link, which round-3's one-prerequisite-per-producer rule forbade.
        """
        user = "dbserviceacct"
        secret = "svcsecret987654"  # noqa: S105 - a fictional credential string, not a secret
        leak_both = make(
            "leak-both",
            "config-host-01:8080",
            requires={DMZ},
            grants={Capability("secret:creds")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="config-host-01", port=8080, path="/c"),
            ),
            detail=f"username={user} password={secret}",
        )
        needs_two = make(
            "needs-two-creds",
            "docs-proxy-01:443",
            requires={Capability("secret:x"), Capability("secret:y")},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=user),
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=secret),
            ),
        )
        chains = propose_chains(
            RUN, ENTRY, TARGET, (leak_both, needs_two), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert frozenset({leak_both.id, needs_two.id}) in sets, (
            "one finding's two distinct credentials did not satisfy two requirements"
        )

    def test_one_path_fragment_does_not_satisfy_two_requirements(self) -> None:
        """The overcount round-3 fixed must stay fixed: a single recorded path extracts into the
        path and its fragments, which must not masquerade as two satisfied prerequisites.
        """
        records_path = make(
            "records-path-frag",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:apath")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/a"),
            ),
            detail="credentials dumped to /vault/alpha111/beta222 on disk",
        )
        needs_two = make(
            "needs-two-frag",
            "docs-proxy-01:443",
            requires={Capability("secret:x"), Capability("secret:y")},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="docs-proxy-01",
                    port=443,
                    path="/vault/alpha111/beta222",
                ),
            ),
        )
        chains = propose_chains(
            RUN, ENTRY, TARGET, (records_path, needs_two), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert frozenset({records_path.id, needs_two.id}) not in sets, (
            "one path fragment masqueraded as two satisfied prerequisites"
        )


class TestRelevantCapDegradesToCapabilityPath:
    def test_exceeding_the_relevant_cap_falls_back_to_the_capability_name_path(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Past the relevant-findings cap the dataflow pass is skipped entirely and the cheap
        capability-name path stands alone, deterministically whatever the input order, with the
        degrade logged. A clean capability-name chain must still be proposed.
        """
        step1 = make(
            "cap-step-1",
            "entry-host:80",
            requires={DMZ},
            grants={Capability("foothold:x")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="entry-host", port=80, path="/1"),),
        )
        step2 = make(
            "cap-step-2",
            "mid-host:80",
            requires={Capability("foothold:x")},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="mid-host", port=80, path="/2"),),
        )
        probes = tuple(_crown_probe(index) for index in range(_MAX_RELEVANT_FINDINGS + 5))
        with caplog.at_level(logging.WARNING, logger="phalanx.core.linking"):
            chains = propose_chains(
                RUN,
                ENTRY,
                TARGET,
                (step1, step2, *probes),
                max_hops=MAX_HOPS,
                crown_jewel_host=CROWN,
            )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert frozenset({step1.id, step2.id}) in sets, (
            "the capability-name chain was lost when the dataflow pass degraded"
        )
        assert any("relevant findings exceed cap" in record.message for record in caplog.records)

        reordered = propose_chains(
            RUN, ENTRY, TARGET, (step2, *probes, step1), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert [frozenset(_ids(chain)) for chain in reordered] == sets, (
            "the degraded result was not deterministic across input orderings"
        )
