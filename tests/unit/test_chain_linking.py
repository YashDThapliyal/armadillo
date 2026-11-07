"""The chainer's evidence-dataflow linking on constructed findings that mimic real agents.

These exercise ``propose_chains`` directly: capability-name linking stays the first path, and the
additions (dataflow edges, artifact substitution, crown-jewel anchoring, the minimum-length guard)
are proved on findings whose capability names diverge the way independent specialists' names do.
"""

from __future__ import annotations

import os
import random
import subprocess
import sys
from pathlib import Path

from phalanx.agents.roles import propose_chains
from phalanx.core.chains import find_chains
from phalanx.core.ids import finding_id
from phalanx.core.linking import MIN_ARTIFACT_CHARS, extract_artifacts
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    HostId,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
    Weakness,
    WeaknessId,
)

RUN = RunId("run-link")
TASK = TaskId("reporter")
DMZ = Capability("network:dmz")
TARGET = Capability("access:customer-db")
CROWN = HostId("customer-db-01")
ENTRY = frozenset({Capability("network:internet"), DMZ})
MAX_HOPS = 6
TOKEN = "acmesvc_legacy_4f8a1c9e7b2d6035"  # noqa: S105 - a fictional token string, not a secret


def make(
    key: str,
    subject: str,
    *,
    requires: set[Capability],
    grants: set[Capability],
    replay: tuple[ToolCall, ...],
    quote: str = "nothing to see",
    detail: str = "",
) -> Finding:
    return Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, subject, key),
        run_id=RUN,
        reported_by=TASK,
        kind=FindingKind.WEAKNESS,
        subject=subject,
        key=key,
        title=key,
        detail=detail,
        requires=frozenset(requires),
        grants=frozenset(grants),
        replay=replay,
        evidence=(EvidenceRef(evidence_id=EvidenceId(f"ev-{key}"), quote=quote),),
    )


def _ids(chain: object) -> list[FindingId]:
    return [hop.finding_id for hop in chain.hops]  # type: ignore[attr-defined]


def _weakness(finding: Finding) -> Weakness:
    return Weakness(
        id=WeaknessId(finding.id),
        host_id=HostId("h"),
        requires=finding.requires,
        grants=finding.grants,
    )


class TestDataflowLinking:
    def test_divergent_names_but_a_shared_token_link_into_one_candidate(self) -> None:
        leak = make(
            "leaked-token",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:portal-token")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"auth token {TOKEN} in config",
        )
        use = make(
            "stale-token",
            "docs-proxy-01:443",
            requires={Capability("secret:wiki-token")},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=TOKEN),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _ids(chain) == [leak.id, use.id]
        # Capability-name linking alone cannot: the two names never meet.
        pair = (_weakness(leak), _weakness(use))
        assert find_chains(ENTRY, pair, TARGET, max_length=MAX_HOPS) == ()

    def test_a_mixed_chain_links_by_name_then_by_dataflow(self) -> None:
        config = Capability("read:dev-portal-config")
        w1 = make(
            "debug",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={config},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/d"),
            ),
        )
        w2 = make(
            "secret-in-config",
            "dev-portal-01:8081",
            requires={config},  # links to w1 by name
            grants={Capability("secret:portal-token")},  # diverges from w3's requirement
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8081, path="/c"),
            ),
            quote=f"token: {TOKEN}",
        )
        w3 = make(
            "stale-token",
            "docs-proxy-01:443",
            requires={Capability("secret:wiki-token")},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=TOKEN),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (w1, w2, w3), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _ids(chain) == [w1.id, w2.id, w3.id]


class TestArtifactSubstitution:
    def test_an_empty_token_field_is_filled_from_an_earlier_hop(self) -> None:
        shared = Capability("secret:docs-service-token")
        leak = make(
            "leak",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={shared},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"X-Acme-Service-Token: {TOKEN}",
        )
        use = make(
            "use",
            "docs-proxy-01:443",
            requires={shared},  # names line up, so the hops link; the field is still empty
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=""),),
        )

        (chain,) = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (leak, use),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
            anchored={leak.id: frozenset({shared})},
        )
        assert chain.hops[1].call.token == TOKEN

    def test_a_none_field_the_tool_does_not_use_is_left_alone(self) -> None:
        shared = Capability("secret:docs-service-token")
        leak = make(
            "leak",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={shared},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"token {TOKEN}",
        )
        use = make(
            "use",
            "docs-proxy-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=TOKEN),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert chain.hops[1].call.path is None  # not forced to carry an artifact it never needed


class TestAnchoring:
    def test_a_hop_acting_on_the_crown_jewel_host_anchors_to_the_target(self) -> None:
        hop = make(
            "db-hop",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:ci-runner-03")},  # does not name the target
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/q"),),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (hop,), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _ids(chain) == [hop.id]
        # Without the objective's host, and granting no target, nothing anchors it.
        assert propose_chains(RUN, ENTRY, TARGET, (hop,), max_hops=MAX_HOPS) == ()

    def test_granting_the_target_still_anchors_as_before(self) -> None:
        hop = make(
            "grant-hop",
            "docs-proxy-01:443",
            requires={DMZ},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token="x"),  # noqa: S106
            ),
        )
        (chain,) = propose_chains(RUN, ENTRY, TARGET, (hop,), max_hops=MAX_HOPS)
        assert _ids(chain) == [hop.id]


class TestMinimumLength:
    def test_a_short_shared_word_cannot_forge_a_link(self) -> None:
        leak = make(
            "leak",
            "web-01:80",
            requires={DMZ},
            grants={Capability("secret:aaa")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="web-01", port=80, path="/x"),),
            quote="the network dmz is open",
        )
        use = make(
            "use",
            "db-01:5432",
            requires={Capability("secret:other")},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="dmz"),),  # noqa: S106
        )
        # "dmz" is too short to be an artifact, so no link forms and nothing reaches the target.
        assert propose_chains(RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS) == ()

    def test_a_long_enough_shared_identifier_does_link(self) -> None:
        marker = "shared-cred-0042"
        leak = make(
            "leak",
            "web-01:80",
            requires={DMZ},
            grants={Capability("secret:aaa")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="web-01", port=80, path="/x"),),
            quote=f"issued {marker} today",
        )
        use = make(
            "use",
            "db-01:5432",
            requires={Capability("secret:other")},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token=marker),),
        )
        (chain,) = propose_chains(RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS)
        assert _ids(chain) == [leak.id, use.id]


class TestDeterminism:
    def test_the_same_findings_give_byte_stable_chains_whatever_the_input_order(self) -> None:
        leak = make(
            "leaked-token",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:portal-token")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"token {TOKEN}",
        )
        use = make(
            "stale-token",
            "docs-proxy-01:443",
            requires={Capability("secret:wiki-token")},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=TOKEN),
            ),
        )

        first = propose_chains(
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        reversed_input = propose_chains(
            RUN, ENTRY, TARGET, (use, leak), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert first == reversed_input
        assert [chain.id for chain in first] == [chain.id for chain in reversed_input]

    def test_the_proposed_chain_ids_do_not_vary_with_the_hash_seed(self, tmp_path: Path) -> None:
        """Two equally-eligible artifacts fill one field; the choice, and so the chain IDs, must be
        the same under any ``PYTHONHASHSEED`` rather than following a frozenset's iteration order.
        """
        probe = tmp_path / "probe.py"
        probe.write_text(_DETERMINISM_PROBE, encoding="utf-8")
        outputs = set()
        for seed in ("0", "1", "123456789"):
            result = subprocess.run(  # noqa: S603 - fixed local probe, fixed interpreter
                [sys.executable, str(probe)],
                env={**os.environ, "PYTHONHASHSEED": seed},
                capture_output=True,
                text=True,
                timeout=120,
                check=True,
            )
            outputs.add(result.stdout.strip())
        assert len(outputs) == 1, f"chain IDs varied by hash seed: {outputs}"
        assert next(iter(outputs))  # a chain was actually produced, so the test is not vacuous


class TestUnreachableFindingDoesNotRemoveACandidate:
    def test_an_unreachable_finding_claiming_a_name_cannot_drop_a_dataflow_candidate(self) -> None:
        tok = "leaked-cred-77aa11"
        leak = make(
            "a-leak",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:leaker-name")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"token {tok}",
        )
        use = make(
            "b-use",
            "docs-proxy-01:443",
            requires={Capability("secret:reader-name")},  # a name no reachable finding grants
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=tok),
            ),
        )
        without = propose_chains(
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert [frozenset(_ids(chain)) for chain in without] == [frozenset({leak.id, use.id})]

        # C can never run (its own requirement is granted by nobody) yet it claims use's name.
        unreachable = make(
            "c-claims",
            "api-gw-01:443",
            requires={Capability("secret:never-granted-xyz")},
            grants={Capability("secret:reader-name")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="api-gw-01", port=443, path="/z"),),
        )
        with_c = propose_chains(
            RUN, ENTRY, TARGET, (leak, use, unreachable), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = [frozenset(_ids(chain)) for chain in with_c]
        assert frozenset({leak.id, use.id}) in sets, "an unreachable finding removed a candidate"


class TestDistinctPrerequisites:
    def test_two_independently_leaked_credentials_yield_the_complete_chain(self) -> None:
        cred_a = "cred-alpha-111111"
        cred_b = "cred-beta-222222"
        leak_a = make(
            "leak-a",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:alpha")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/a"),
            ),
            quote=f"first {cred_a}",
        )
        leak_b = make(
            "leak-b",
            "staging-01:8080",
            requires={DMZ},
            grants={Capability("secret:beta")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="staging-01", port=8080, path="/b"),),
            quote=f"second {cred_b}",
        )
        needs_both = make(
            "needs-both",
            "docs-proxy-01:443",
            requires={Capability("secret:gamma"), Capability("secret:delta")},
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=cred_a),
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=cred_b),
            ),
        )
        chains = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (leak_a, leak_b, needs_both),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
        )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert sets == [frozenset({leak_a.id, leak_b.id, needs_both.id})]


class TestLongerSuffixSurvivesAnchoring:
    def test_an_intermediate_crown_host_hop_does_not_prune_the_longer_candidate(self) -> None:
        tok = "relay-cred-33bb22"
        reach = make(
            "reach-crown",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:ci-runner")},  # acts on the crown host, but is not the read
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/q"),),
            quote=f"connection string holds {tok}",
        )
        read = make(
            "read-objective",
            "customer-db-01:5432",
            requires={Capability("secret:reader-name")},  # named differently from anything granted
            grants={Capability("read:rows")},  # not the objective's name either
            replay=(
                ToolCall(tool=ToolName.QUERY_DB, target="customer-db-01", port=5432, token=tok),
            ),
        )
        chains = propose_chains(
            RUN, ENTRY, TARGET, (reach, read), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        sets = [frozenset(_ids(chain)) for chain in chains]
        assert frozenset({reach.id, read.id}) in sets, (
            "the longer objective-reaching chain was pruned"
        )
        # Both are host-anchored (speculative) candidates, so neither suppresses the other: the
        # shorter anchored hop is offered beside the longer read, and the validator decides.
        assert frozenset({reach.id}) in sets, "the shorter anchored candidate was withheld"


def _sets(chains: object) -> list[frozenset[FindingId]]:
    """The candidate finding-sets, order-independent, so two runs compare by what they linked."""
    collected = [frozenset(_ids(chain)) for chain in chains]  # type: ignore[attr-defined]
    return sorted(collected, key=lambda members: sorted(members))


class TestRoundTwoFailures:
    """The three decoy/dead-end classes that corrupted the earlier global-synthetic-space design.

    Each asserts the same candidate set with and without the off-path finding: it must be inert.
    """

    def test_an_unreachable_consumer_of_a_crown_host_artifact_keeps_the_anchor(self) -> None:
        tok = "crown-cred-aa11bb"
        anchor = make(
            "anchor",
            "customer-db-01:5432",
            requires={DMZ},
            grants={Capability("exec:ci-runner-09")},  # does not name the target
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="customer-db-01", path="/q"),),
            quote=f"dsn string holds {tok}",
        )
        base = propose_chains(
            RUN, ENTRY, TARGET, (anchor,), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _sets(base) == [frozenset({anchor.id})]
        # Reads the anchor's own artifact but can never carry it onward: its own requirement is
        # granted by nobody, it names no crown host, and it grants nothing anyone uses.
        deadend = make(
            "deadend",
            "api-gw-01:443",
            requires={Capability("secret:never-granted-xyz")},
            grants={Capability("junk:dead")},
            replay=(ToolCall(tool=ToolName.QUERY_DB, target="api-gw-01", port=5432, token=tok),),
        )
        with_deadend = propose_chains(
            RUN, ENTRY, TARGET, (anchor, deadend), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _sets(with_deadend) == _sets(base), "an unreachable consumer erased the anchor"

    def test_incidental_text_from_an_unreachable_producer_is_not_a_prerequisite(self) -> None:
        tok = "shared-cred-abc987"
        leak = make(
            "leak",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:portal")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),
            ),
            quote=f"token {tok}",
        )
        use = make(
            "use",
            "docs-proxy-01:443",
            requires={Capability("secret:wiki")},  # orphan: no reachable finding names it
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=tok),
            ),
        )
        base = propose_chains(
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _sets(base) == [frozenset({leak.id, use.id})]
        # Never runs (its requirement is granted by nobody), yet its quote names the exact host
        # "docs-proxy-01" that use's call acts on. That incidental value must not become a need.
        producer = make(
            "producer",
            "scanner-01:80",
            requires={Capability("secret:never-granted-xyz")},
            grants={Capability("junk:probe")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="scanner-01", port=80, path="/s"),),
            quote="probe of docs-proxy-01 returned 200",
        )
        with_producer = propose_chains(
            RUN, ENTRY, TARGET, (leak, use, producer), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert _sets(with_producer) == _sets(base), "incidental text became a prerequisite"

    def test_an_unreachable_name_provider_does_not_break_credential_conjunction(self) -> None:
        cred_a = "cred-alpha-111111"
        cred_b = "cred-beta-222222"
        leak_a = make(
            "leak-a",
            "dev-portal-01:8080",
            requires={DMZ},
            grants={Capability("secret:alpha")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/a"),
            ),
            quote=f"first {cred_a}",
        )
        leak_b = make(
            "leak-b",
            "staging-01:8080",
            requires={DMZ},
            grants={Capability("secret:beta")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="staging-01", port=8080, path="/b"),),
            quote=f"second {cred_b}",
        )
        needs_both = make(
            "needs-both",
            "docs-proxy-01:443",
            requires={Capability("secret:gamma"), Capability("secret:delta")},  # two orphans
            grants={TARGET},
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=cred_a),
                ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=cred_b),
            ),
        )
        base = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (leak_a, leak_b, needs_both),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
        )
        assert _sets(base) == [frozenset({leak_a.id, leak_b.id, needs_both.id})]
        # Names one of the two orphan requirements by capability, but can never run, so it is on no
        # path. It must not strip the orphan status that makes both credentials needed.
        provider = make(
            "provider",
            "api-gw-01:443",
            requires={Capability("secret:never-granted-xyz")},
            grants={Capability("secret:gamma")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="api-gw-01", port=443, path="/z"),),
        )
        with_provider = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (leak_a, leak_b, needs_both, provider),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
        )
        assert _sets(with_provider) == _sets(base), "an unreachable name provider broke conjunction"


class TestUnreachableFindingsAreInert:
    """The required invariant, as a property over small random finding sets with injected decoys.

    A base dataflow chain reaches the target; the decoys lie on no entry-to-target path (they never
    run, or run but grant nothing used and reach nothing). Adding them must not change the candidate
    set. Each decoy archetype mirrors a real failure: a dead end, an incidental producer, and a
    consumer that reads a real hop's artifact but goes nowhere.
    """

    def _base_chain(self, rng: random.Random, length: int) -> list[Finding]:
        tag = rng.randrange(1_000_000)
        tokens = [f"basetok{tag}x{index}zzzz" for index in range(length)]
        findings: list[Finding] = []
        for index in range(length):
            requires = {DMZ} if index == 0 else {Capability(f"secret:need{tag}-{index}")}
            reads = None if index == 0 else tokens[index - 1]
            last = index == length - 1
            grants = {TARGET} if last else {Capability(f"secret:step{tag}-{index}")}
            findings.append(
                make(
                    f"hop{tag}-{index}",
                    f"host{tag}-{index}:80",
                    requires=requires,
                    grants=grants,
                    replay=(
                        ToolCall(
                            tool=ToolName.USE_TOKEN,
                            target=f"host{tag}-{index}",
                            port=443,
                            token=reads or "seed",
                        ),
                    ),
                    quote=f"carries {tokens[index]}",
                )
            )
        return findings

    def _decoys(self, rng: random.Random, read_me: str) -> list[Finding]:
        tag = rng.randrange(1_000_000)
        dead = make(
            f"dead{tag}",
            f"dead{tag}:80",
            requires={Capability(f"secret:unreach{tag}")},  # granted by nobody: never runs
            grants={Capability(f"junk:dead{tag}")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target=f"deadhost{tag}", port=80, path="/d"),),
            quote=f"irrelevant deadend {tag} aaaa",
        )
        incidental = make(
            f"incid{tag}",
            f"incid{tag}:80",
            requires={DMZ},  # runs from entry, but grants nothing used and reaches nothing
            grants={Capability(f"junk:incid{tag}")},
            replay=(
                ToolCall(tool=ToolName.HTTP_GET, target=f"incidhost{tag}", port=80, path="/i"),
            ),
            quote=f"incidental-value-{tag}-bbbb mentions host{tag}-0",
        )
        consumer = make(
            f"cons{tag}",
            f"cons{tag}:80",
            requires={Capability(f"secret:consneed{tag}")},  # orphan: carried only by dataflow
            grants={Capability(f"junk:cons{tag}")},  # grants nothing used; reaches nothing
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target=f"conshost{tag}", port=443, token=read_me),
            ),
        )
        return [dead, incidental, consumer]

    def test_injected_off_path_findings_never_change_the_candidate_set(self) -> None:
        for seed in range(60):
            rng = random.Random(seed)  # noqa: S311 - test fixtures, not cryptographic material
            base = self._base_chain(rng, rng.randint(2, 4))
            without = propose_chains(
                RUN, ENTRY, TARGET, tuple(base), max_hops=MAX_HOPS, crown_jewel_host=CROWN
            )
            # The base chain is the only candidate: its hops link head to tail by dataflow.
            assert _sets(without) == [frozenset(finding.id for finding in base)]
            # The consumer decoy must read an artifact the producer really recorded (a replay
            # field value like "seed" is never an extracted artifact and would form no edge), so
            # the decoy exercises a genuine dataflow link. Prove the edge forms -- a consumer that
            # reads it and reaches the target is proposed -- before asserting the decoy is inert.
            produced = [
                art for art in extract_artifacts(base[0]) if len(art.norm) >= MIN_ARTIFACT_CHARS
            ]
            assert produced, "the producer recorded no usable artifact"
            carried = produced[0].value
            probe = make(
                f"probe{seed}",
                f"probe{seed}:443",
                requires={Capability(f"secret:probeneed{seed}")},  # orphan carried only by dataflow
                grants={TARGET},
                replay=(
                    ToolCall(
                        tool=ToolName.USE_TOKEN, target=f"probe{seed}", port=443, token=carried
                    ),
                ),
            )
            probed = propose_chains(
                RUN, ENTRY, TARGET, (base[0], probe), max_hops=MAX_HOPS, crown_jewel_host=CROWN
            )
            assert any(probe.id in _ids(chain) for chain in probed), (
                "the consumer's dataflow edge did not form from a real artifact"
            )
            decoys = [
                decoy for _ in range(rng.randint(1, 3)) for decoy in self._decoys(rng, carried)
            ]
            rng.shuffle(decoys)
            mixed = list(base) + decoys
            rng.shuffle(mixed)
            with_decoys = propose_chains(
                RUN, ENTRY, TARGET, tuple(mixed), max_hops=MAX_HOPS, crown_jewel_host=CROWN
            )
            assert _sets(with_decoys) == _sets(without), (
                f"a decoy changed candidates at seed {seed}"
            )


_DETERMINISM_PROBE = """
from __future__ import annotations

from phalanx.agents.roles import propose_chains
from phalanx.core.ids import finding_id
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
)

RUN = RunId("run-link")
TASK = TaskId("reporter")
DMZ = Capability("network:dmz")
TARGET = Capability("access:customer-db")
ENTRY = frozenset({Capability("network:internet"), DMZ})


def make(key, subject, *, requires, grants, replay, quote="nothing to see"):
    return Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, subject, key),
        run_id=RUN,
        reported_by=TASK,
        kind=FindingKind.WEAKNESS,
        subject=subject,
        key=key,
        title=key,
        requires=frozenset(requires),
        grants=frozenset(grants),
        replay=replay,
        evidence=(EvidenceRef(evidence_id=EvidenceId("ev-" + key), quote=quote),),
    )


# The leak grants two equally-eligible token-shaped credentials, held in a frozenset whose
# iteration order follows the hash seed. Exactly one fills the consumer's empty token field.
leak = make(
    "leak",
    "dev-portal-01:8080",
    requires={DMZ},
    grants={Capability("secret:cred-111111"), Capability("secret:cred-222222")},
    replay=(ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/c"),),
    quote="two creds cred-111111 and cred-222222",
)
use = make(
    "use",
    "docs-proxy-01:443",
    requires={Capability("secret:cred-111111")},
    grants={TARGET},
    replay=(ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token=""),),
)

chains = propose_chains(RUN, ENTRY, TARGET, (leak, use), max_hops=6)
print("|".join(chain.id for chain in chains))
"""
