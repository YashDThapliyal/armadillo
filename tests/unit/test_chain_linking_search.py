"""Search bounding, distinct-prerequisite matching, and host-anchor candidate offering.

These extend the dataflow-linking coverage in ``test_chain_linking.py`` (round 3 of the adversarial
review): the search must stay bounded on noisy graphs, two requirements must need two producers, and
a shorter host-anchored candidate must not be withheld for an unvalidated continuation. Shared
finding builders and constants live in that module.
"""

from __future__ import annotations

import time

from test_chain_linking import CROWN, DMZ, ENTRY, MAX_HOPS, RUN, TARGET, _ids, make

from phalanx.agents.roles import propose_chains
from phalanx.core.types import Capability, Finding, ToolCall, ToolName


def _dead_end(index: int) -> Finding:
    """An entry-applicable finding that grants only unique junk, records a token nobody replays, and
    acts on no crown host: it reaches nothing and enables nothing, so it lies on no path to target.
    """
    return make(
        f"dead-end-{index}",
        f"noise-host-{index}:80",
        requires={DMZ},
        grants={Capability(f"junk:dead-{index}")},
        replay=(
            ToolCall(tool=ToolName.HTTP_GET, target=f"noise-host-{index}", port=80, path="/x"),
        ),
        quote=f"unrelated marker deadcode-{index}-wwwwww recorded here",
    )


class TestSearchIsBounded:
    def test_many_dead_ends_with_no_path_to_target_finish_fast_with_no_candidate(self) -> None:
        dead_ends = tuple(_dead_end(i) for i in range(30))
        start = time.perf_counter()
        chains = propose_chains(
            RUN, ENTRY, TARGET, dead_ends, max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        elapsed = time.perf_counter() - start
        assert chains == (), "no dead end reaches the target, so no candidate should be proposed"
        assert elapsed < 2.0, (
            f"relevance pruning failed; search took {elapsed:.2f}s on 30 dead ends"
        )

    def test_a_genuine_chain_is_still_found_quickly_among_many_dead_ends(self) -> None:
        tok_a = "genuine-cred-aa0011"
        tok_b = "genuine-cred-bb0022"
        first = make(
            "genuine-a",
            "entry-host-01:80",
            requires={DMZ},
            grants={Capability("secret:ga")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="entry-host-01", port=80, path="/a"),),
            quote=f"leaked {tok_a}",
        )
        middle = make(
            "genuine-b",
            "mid-host-01:443",
            requires={Capability("secret:gb-orphan")},  # orphan carried from `first` by dataflow
            grants={Capability("secret:gb")},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="mid-host-01", port=443, token=tok_a),
            ),
            quote=f"relays {tok_b}",
        )
        last = make(
            "genuine-c",
            "docs-proxy-01:443",
            requires={Capability("secret:gc-orphan")},  # orphan carried from `middle` by dataflow
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=tok_b),
            ),
        )
        findings = (first, middle, last, *(_dead_end(i) for i in range(25)))
        start = time.perf_counter()
        chains = propose_chains(
            RUN, ENTRY, TARGET, findings, max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        elapsed = time.perf_counter() - start
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert frozenset({first.id, middle.id, last.id}) in sets, "the genuine chain was lost"
        assert elapsed < 2.0, f"dead ends were not pruned; search took {elapsed:.2f}s"


class TestDistinctPrerequisitesFromOneProducer:
    def test_one_producers_many_extracted_strings_do_not_cover_two_requirements(self) -> None:
        """One producer records a path, which extraction turns into several strings; that must not
        satisfy a two-prerequisite consumer on its own. A second, distinct producer is required, so
        the complete chain is A -> B -> C, never A -> C with B dropped.
        """
        token_b = "credbeta-99887766"  # noqa: S105 - a fictional token string, not a secret
        records_path = make(
            "records-path",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:apath")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/a"),
            ),
            detail="credentials cached at /vault/alpha111/beta222 on disk",
        )
        records_token = make(
            "records-token",
            "staging-01:8080",
            requires={DMZ},
            grants={Capability("secret:btoken")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="staging-01", port=8080, path="/b"),),
            quote=f"second credential {token_b}",
        )
        needs_two = make(
            "needs-two",
            "docs-proxy-01:443",
            requires={Capability("secret:x"), Capability("secret:y")},  # two orphans
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="docs-proxy-01",
                    port=443,
                    path="/vault/alpha111/beta222",  # the path the first producer recorded
                    token=token_b,  # the token the second producer recorded
                ),
            ),
        )
        chains = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (records_path, records_token, needs_two),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
        )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert sets == [frozenset({records_path.id, records_token.id, needs_two.id})], (
            "one producer's extracted strings masqueraded as two satisfied prerequisites"
        )


class TestShorterAnchoredCandidateSurvivesSpeculativeContinuation:
    def test_an_unvalidated_continuation_does_not_withhold_the_shorter_valid_chain(self) -> None:
        """A alone, acting on the crown host, is a candidate. Adding a speculative B that also
        touches the crown host carrying A's token with trailing garbage must not withhold [A]: the
        validator, not the linker, decides whether the longer continuation is real.
        """
        token = "crown-flag-445566"  # noqa: S105 - a fictional token string, not a secret
        acts = make(
            "acts-on-crown",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:foothold")},  # does not name the target
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/q"),),
            quote=f"job output holds {token}",
        )
        alone = propose_chains(
            RUN, ENTRY, TARGET, (acts,), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert [frozenset(_ids(chain)) for chain in alone] == [frozenset({acts.id})]

        speculative = make(
            "speculative-continuation",
            "customer-db-01:5432",
            requires={Capability("secret:spec-orphan")},  # orphan carried from `acts` by dataflow
            grants={Capability("junk:spec")},  # grants nothing anyone uses
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="customer-db-01",
                    port=5432,
                    token=f"{token}INVALID",  # consumes A's token, but will fail replay
                ),
            ),
        )
        with_b = propose_chains(
            RUN, ENTRY, TARGET, (acts, speculative), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = [frozenset(_ids(chain)) for chain in with_b]
        assert frozenset({acts.id}) in sets, (
            "the speculative continuation withheld the shorter chain"
        )
