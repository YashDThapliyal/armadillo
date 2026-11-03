"""Round-5 close: the chain proposer is robustness-first, never raising and hard-bounded.

The capability-name chain search is the safe floor and must always be returned; the dataflow pass
is a best-effort layer that can contribute nothing without harming the floor, can never raise past
the proposer, is hard-capped in the hop length it considers, and never lets one bad candidate drop
the rest. Shared finding builders and constants live in ``test_chain_linking``.
"""

from __future__ import annotations

import time

import pytest
from test_chain_linking import CROWN, DMZ, ENTRY, MAX_HOPS, RUN, TARGET, _ids, make

import phalanx.agents.roles.chainer as chainer
from phalanx.agents.roles import propose_chains
from phalanx.core import linking
from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.linking import _MAX_DATAFLOW_HOPS
from phalanx.core.types import Capability, FindingId, ToolCall, ToolName


def _sets(chains: object) -> list[frozenset[FindingId]]:
    return [frozenset(_ids(chain)) for chain in chains]  # type: ignore[attr-defined]


class TestProposerNeverRaises:
    def test_the_non_monotonic_canonicalization_case_does_not_raise(self) -> None:
        """The review's reproduction. A records two short credentials; B, host-anchored, records the
        composite path that contains them; C requires two orphans and replays that composite on the
        crown host, with finding ids A<B<C. The set {A,B,C} is searched as a completion but has no
        greedy ordering (B's composite eliminates A's two fragments once held), which used to raise
        ScenarioInvalidError and kill every chain. It must now never raise; the other candidates and
        the capability-name floor survive, and the bad candidate is simply skipped.
        """
        a = make(
            "two1",
            "dev-01:8080",
            requires={DMZ},
            grants={Capability("secret:a")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="dev-01", port=8080, path="/a"),),
            detail="creds alpha111 and beta222 recorded",
        )
        b = make(
            "comp2",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:ci-b")},
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/qb"),),
            detail="dumped to /alpha111/beta222 path",
        )
        c = make(
            "use0",
            "customer-db-01:5432",
            requires={Capability("secret:x"), Capability("secret:y")},
            grants={Capability("read:rows")},
            replay=(
                ToolCall(
                    tool=ToolName.QUERY_DB,
                    target="customer-db-01",
                    port=5432,
                    path="/alpha111/beta222",
                ),
            ),
        )
        assert a.id < b.id < c.id, "the id order the reproduction depends on no longer holds"
        # Must not raise. Host-anchored hops still anchor, so at least one candidate is returned.
        chains = propose_chains(
            RUN, ENTRY, TARGET, (a, b, c), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert chains, "the proposer returned nothing instead of the host-anchored candidates"

    def test_a_crashing_dataflow_pass_still_returns_the_capability_name_floor(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Inject a dataflow pass that raises. The capability-name chain is the floor and must still
        come back: the dataflow layer is wrapped so any failure contributes nothing rather than
        taking the whole proposal down.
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
            requires={Capability("foothold:x")},  # lines up with step1 by name: a floor chain
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="mid-host", port=80, path="/2"),),
        )

        def boom(*_args: object, **_kwargs: object) -> object:
            raise RuntimeError("adversarial dataflow finding set")

        monkeypatch.setattr(chainer, "link_findings", boom)
        chains = propose_chains(
            RUN, ENTRY, TARGET, (step1, step2), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert frozenset({step1.id, step2.id}) in _sets(chains), (
            "a crashing dataflow pass took the capability-name floor down with it"
        )

    def test_one_failing_candidate_does_not_drop_the_others(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two host-anchored candidates are found, a short one and its longer superset. When the
        longer one has no valid ordering (canonicalization raises for it), it is skipped in
        isolation and the short one is still proposed -- one bad candidate never drops the rest.
        """
        tok = "relay-cred-33bb22"
        reach = make(
            "reach-crown",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:ci-runner")},
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/q"),),
            detail=f"connection string holds {tok}",
        )
        read = make(
            "read-objective",
            "customer-db-01:5432",
            requires={Capability("secret:reader-name")},
            grants={Capability("read:rows")},
            replay=(
                ToolCall(tool=ToolName.QUERY_DB, target="customer-db-01", port=5432, token=tok),
            ),
        )
        original = linking._Linker.canonical

        def flaky(self: linking._Linker, members: frozenset[FindingId]) -> object:
            if len(members) == 2:  # the longer {reach, read} superset
                raise ScenarioInvalidError("forced: no valid ordering for the longer candidate")
            return original(self, members)

        monkeypatch.setattr(linking._Linker, "canonical", flaky)
        chains = propose_chains(
            RUN, ENTRY, TARGET, (reach, read), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = _sets(chains)
        assert frozenset({reach.id}) in sets, "the healthy candidate was dropped with the bad one"
        assert frozenset({reach.id, read.id}) not in sets, "the failing candidate was not skipped"


class TestHardLengthCapIndependentOfConfig:
    def _linear_dataflow_chain(self, length: int) -> list[object]:
        """A linear host-anchored dataflow chain: hop i records a token hop i+1 replays, each acting
        on the crown host so each prefix anchors. Longer than the dataflow hop cap on purpose.
        """
        tokens = [f"linktok{index}aaaaaa" for index in range(length)]
        chain: list[object] = []
        for index in range(length):
            requires = {DMZ} if index == 0 else {Capability(f"secret:need-{index}")}
            reads = tokens[index - 1] if index else "seed"
            chain.append(
                make(
                    f"hop-{index:03d}",
                    "customer-db-01:5432",
                    requires=requires,
                    grants={Capability(f"junk:hop-{index}")},
                    replay=(
                        ToolCall(
                            tool=ToolName.SUBMIT_JOB,
                            target="customer-db-01",
                            path=f"/q{index}",
                            token=reads,
                        ),
                    ),
                    detail=f"job output {tokens[index]}",
                )
            )
        return chain

    def test_a_long_candidate_under_a_large_configured_bound_is_fast(self) -> None:
        """A thirty-hop host-anchored candidate with worker_chain_max_hops set to thirty. The old
        subset-enumerating redundancy filter did ~2**30 work on such a candidate and starved the
        heartbeat; the hard hop cap plus the bounded filter must keep the whole call well under a
        second, and no proposed candidate may exceed the cap.
        """
        name_reacher = make(
            "name-reacher",
            "mid-host:80",
            requires={DMZ},
            grants={TARGET},  # a separate name-reaching candidate, so the filter does not shortcut
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="mid-host", port=80, path="/n"),),
        )
        findings = (*self._linear_dataflow_chain(30), name_reacher)
        start = time.perf_counter()
        chains = propose_chains(RUN, ENTRY, TARGET, findings, max_hops=30, crown_jewel_host=CROWN)
        elapsed = time.perf_counter() - start
        assert elapsed < 1.0, (
            f"the unbounded configured bound was not contained; took {elapsed:.2f}s"
        )
        assert chains, "the capability-name floor and host-anchored prefixes must still be proposed"
        longest = max(len(chain.hops) for chain in chains)  # type: ignore[attr-defined]
        assert longest <= _MAX_DATAFLOW_HOPS, (
            f"a candidate of {longest} hops exceeded the dataflow cap {_MAX_DATAFLOW_HOPS}"
        )


class TestCompositePathFragmentsDoNotDoubleCount:
    def test_a_composite_path_does_not_satisfy_two_fragments_replayed_separately(self) -> None:
        """Chosen fix: correct the counting. A producer that records only the composite path
        ``/vault/alpha111/beta222`` must not satisfy two distinct orphan requirements whose calls
        replay ``alpha111`` and ``beta222`` in separate fields -- the fragments come from one
        recorded value, so they collapse to it and cannot cover two prerequisites. The validator
        would reject the false candidate anyway, but it is no longer proposed.
        """
        producer = make(
            "records-composite-only",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:apath")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/a"),
            ),
            detail="credentials dumped to /vault/alpha111/beta222 on disk",
        )
        needs_two = make(
            "needs-two-fragments",
            "docs-proxy-01:443",
            requires={Capability("secret:x"), Capability("secret:y")},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="docs-proxy-01",
                    port=443,
                    token="alpha111",  # noqa: S106 - a fictional path fragment, not a secret
                ),
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="docs-proxy-01",
                    port=443,
                    token="beta222",  # noqa: S106 - a fictional path fragment, not a secret
                ),
            ),
        )
        chains = propose_chains(
            RUN, ENTRY, TARGET, (producer, needs_two), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert frozenset({producer.id, needs_two.id}) not in _sets(chains), (
            "a composite path's fragments double-counted as two satisfied prerequisites"
        )
