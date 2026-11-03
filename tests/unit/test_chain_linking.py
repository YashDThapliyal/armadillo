"""The chainer's evidence-dataflow linking on constructed findings that mimic real agents.

These exercise ``propose_chains`` directly: capability-name linking stays the first path, and the
additions (dataflow edges, artifact substitution, crown-jewel anchoring, the minimum-length guard)
are proved on findings whose capability names diverge the way independent specialists' names do.
"""

from __future__ import annotations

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
