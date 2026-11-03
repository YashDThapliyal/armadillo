"""The chainer's evidence-dataflow linking on constructed findings that mimic real agents.

These exercise ``propose_chains`` directly: capability-name linking stays the first path, and the
additions (dataflow edges, artifact substitution, crown-jewel anchoring, the minimum-length guard)
are proved on findings whose capability names diverge the way independent specialists' names do.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from phalanx.agents.roles import propose_chains
from phalanx.core.chains import find_chains
from phalanx.core.ids import finding_id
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
            RUN, ENTRY, TARGET, (leak, use), max_hops=MAX_HOPS, crown_jewel_host=CROWN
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
        assert frozenset({reach.id}) not in sets, "anchoring cut the chain off at the first hop"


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
