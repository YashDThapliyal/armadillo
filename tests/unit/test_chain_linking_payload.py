"""Artifact substitution must not change what an evidence-backed action *is*.

The heterogeneous Dockside evaluation (DB ``phalanx_run_dk_het_b93899ba7955``) rejected all seven
candidate chains because chain construction filled an empty ``payload`` field of a token-bearing
replay call with an unrelated PATH artifact. That flipped the call's effective tool from
``use_token`` to ``submit_job`` (see ``phalanx.sim.tools.effective_tool``), which Dockside does not
authorize, so the validator's reconstructed call was correctly scope-denied -- even though the
specialist had executed the real ``use_token`` action cleanly.

These tests pin the general invariant: resolving artifact references into a hop's call may fill a
field the agent left as a placeholder, but it may never introduce an argument that changes the
call's effective tool. The specialist's recorded action semantics survive linking.
"""

from __future__ import annotations

import pytest

from phalanx.agents.roles import propose_chains
from phalanx.core.ids import finding_id
from phalanx.core.linking import assemble_hops
from phalanx.core.types import (
    Capability,
    Chain,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingKind,
    HostId,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
)
from phalanx.sim.tools import effective_tool

RUN = RunId("run-payload")
TASK = TaskId("reporter")
DMZ = Capability("network:dmz")
TARGET = Capability("access:dispatch-release")
CROWN = HostId("dispatch-01")
ENTRY = frozenset({Capability("network:internet"), DMZ})
MAX_HOPS = 6
# A fictional courier token, not a secret.
COURIER_TOKEN = "courier_tok_9f3a1c7e2b4d8056"  # noqa: S105
# A stray path an earlier hop happens to record, the shape that corrupted the live run.
STRAY_PATH = "/export/env"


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


def _hop(chain: Chain, index: int) -> ToolCall:
    return chain.hops[index].call


class TestEffectiveToolIsPreserved:
    def test_token_bearing_replay_without_payload_stays_use_token(self) -> None:
        """The exact dk-het failure: a stray PATH must not fill an empty payload and forge a job."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            # Records a stray path alongside the leak, exactly as a real agent's detail would.
            detail=f"environment dumped at {STRAY_PATH}",
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            # Token-bearing http_get with an explicit empty payload: effective tool is use_token.
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    port=443,
                    path="/release",
                    token=COURIER_TOKEN,
                    payload="",
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, release), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        call = _hop(chain, 1)
        assert effective_tool(call) is ToolName.USE_TOKEN
        assert not call.payload  # no body was invented for a bodyless credential use

    def test_unrelated_path_artifacts_cannot_create_a_payload(self) -> None:
        """Even several stray paths in the graph cannot manufacture a submit_job body."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            detail="paths /export/env and /bulletin and /admin/console were reachable",
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"token {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    port=443,
                    token=COURIER_TOKEN,
                    payload="",
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, release), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert effective_tool(_hop(chain, 1)) is ToolName.USE_TOKEN

    def test_plain_http_get_is_not_upgraded_to_a_credential_use(self) -> None:
        """An omitted token on a literal http_get must not be filled into a use_token."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        probe = make(
            "bulletin-probe",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            # Literal http_get with no token field: it is a plain GET, not a deferred credential.
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET, target="dispatch-01", port=443, path="/b", token=None
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, probe), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert effective_tool(_hop(chain, 1)) is ToolName.HTTP_GET


class TestDeferredCredentialBinding:
    @pytest.mark.parametrize("placeholder", ["", "<token>"])
    def test_explicit_http_token_resolves_from_exact_confirmed_producer(
        self, placeholder: str
    ) -> None:
        """An explicit empty token is the prompt's deferred-credential sentinel."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    path="/release",
                    token=placeholder,
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (vault, release),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
            anchored={vault.id: frozenset({shared})},
        )

        call = _hop(chain, 1)
        assert call.token == COURIER_TOKEN
        assert effective_tool(call) is ToolName.USE_TOKEN

    def test_surfaced_value_resolves_under_the_same_exact_requirement(self) -> None:
        """A quoted replay value is bound to the producer's exact requirement."""
        shared = Capability("secret:x-courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={Capability("secret:courier-token")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", path="/vault"),),
            quote=f"courier credential {COURIER_TOKEN}",
        )
        surfaced = make(
            "courier-whoami",
            "vault-01:443",
            requires={shared},
            # This claim lets the capability-name floor propose the sequence, but token binding is
            # justified by the exact requirement + evidenced replay value, not by this grant.
            grants={shared},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="vault-01",
                    path="/whoami",
                    token=COURIER_TOKEN,
                ),
            ),
            quote=f"authenticated token {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    path="/release",
                    token="",
                ),
            ),
        )

        chains = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (vault, surfaced, release),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
        )

        (chain,) = [candidate for candidate in chains if len(candidate.hops) == 3]
        assert _hop(chain, 1).token == COURIER_TOKEN
        assert chain.hops[-1].call.token == COURIER_TOKEN
        assert effective_tool(chain.hops[-1].call) is ToolName.USE_TOKEN

    def test_same_finding_binds_execution_secret_to_exact_surfaced_label(self) -> None:
        """A claim labels a quoted value only when that finding earned a real secret grant."""
        internal = Capability("secret:courier-token")
        interface = Capability("secret:x-courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={interface},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", path="/vault"),),
            quote=f"COURIER_TOKEN={COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={interface},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="dispatch-01", token=""),),
        )

        (chain,) = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (vault, release),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
            anchored={vault.id: frozenset({internal})},
        )

        assert chain.hops[-1].call.token == COURIER_TOKEN
        assert effective_tool(chain.hops[-1].call) is ToolName.USE_TOKEN

    def test_unrelated_token_does_not_fill_a_literal_use_token_placeholder(self) -> None:
        """The literal tool form must not retain the old arbitrary-token fallback."""
        needed = Capability("secret:dispatch-token")
        unrelated = make(
            "unrelated-export",
            "vault-01:443",
            requires={DMZ},
            # A model claim alone may propose a chain but must not authorize value substitution.
            grants={needed},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", path="/vault"),),
            quote=f"unrelated token: {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={needed},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.USE_TOKEN, target="dispatch-01", token=""),),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (unrelated, release), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )

        assert _hop(chain, 1).token == ""

    def test_two_exact_producers_leave_the_placeholder_unresolved(self) -> None:
        """Even exact compatibility is insufficient when the producer or value is ambiguous."""
        shared = Capability("secret:courier-token")
        first = make(
            "first-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", path="/first"),),
            quote=f"token: {COURIER_TOKEN}",
        )
        other_token = "courier_tok_4b3d2e1f9a8c7065"  # noqa: S105
        second = make(
            "second-export",
            "backup-vault-01:443",
            requires={DMZ},
            grants={shared},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="backup-vault-01", path="/second"),),
            quote=f"token: {other_token}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="dispatch-01", token=""),),
        )

        recorded = {finding.id: finding for finding in (first, second, release)}
        hops = assemble_hops(
            (first.id, second.id, release.id),
            recorded,
            {
                first.id: frozenset({shared}),
                second.id: frozenset({shared}),
            },
        )

        assert hops[-1].call.token == ""


class TestLegitimateFillsStillWork:
    def test_empty_token_on_a_use_token_call_is_still_filled(self) -> None:
        """The literal tool is use_token, so filling the token changes no effective tool."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.USE_TOKEN, target="dispatch-01", port=443, token=""),),
        )

        (chain,) = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            (vault, release),
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
            anchored={vault.id: frozenset({shared})},
        )
        call = _hop(chain, 1)
        assert call.token == COURIER_TOKEN
        assert effective_tool(call) is ToolName.USE_TOKEN

    def test_placeholder_payload_on_a_submit_job_is_filled_and_stays_a_job(self) -> None:
        """A genuine job submission recorded with a placeholder body stays a submit_job."""
        marker = "job-spec-42-xyz"
        leak = make(
            "job-spec",
            "vault-01:443",
            requires={DMZ},
            grants={Capability("read:job-spec")},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/spec"),),
            quote=f"spec body {marker}",
        )
        submit = make(
            "submit",
            "dispatch-01:443",
            requires={Capability("read:job-spec")},
            grants={TARGET},
            # Literal http_get with a placeholder payload: already a submit_job, body to be filled.
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    port=443,
                    path="/run",
                    payload="<payload>",
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (leak, submit), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        call = _hop(chain, 1)
        assert effective_tool(call) is ToolName.SUBMIT_JOB
        # The placeholder was resolved to a recorded artifact (the linker picks the lexically
        # smallest eligible one); the point is the body is real and the tool stays a job.
        assert call.payload
        assert call.payload != "<payload>"

    def test_literal_submit_job_with_no_body_is_left_untouched(self) -> None:
        """A submit_job whose payload field is None is not forced to carry an invented body."""
        hop = make(
            "db-hop",
            "dispatch-01:443",
            requires={DMZ},
            grants={Capability("exec:ci-runner-03")},
            detail=f"saw {STRAY_PATH}",
            replay=(ToolCall(tool=ToolName.SUBMIT_JOB, target="dispatch-01", path="/q"),),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (hop,), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        call = _hop(chain, 0)
        assert effective_tool(call) is ToolName.SUBMIT_JOB
        assert call.payload is None

    def test_empty_path_is_still_filled_from_an_earlier_hop(self) -> None:
        """Path is not tool-determining, so substituting it stays allowed and changes no tool."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            detail=f"environment dumped at {STRAY_PATH}",
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        read = make(
            "read-env",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="dispatch-01",
                    port=443,
                    token=COURIER_TOKEN,
                    path="",
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, read), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        call = _hop(chain, 1)
        assert call.path == STRAY_PATH  # the empty path was filled
        assert effective_tool(call) is ToolName.USE_TOKEN


class TestAssembleHopsDirectly:
    def test_assemble_hops_preserves_source_replay_fields_and_provenance(self) -> None:
        """At the assembly level: the token-bearing hop keeps its own token and gains no body."""
        shared = Capability("secret:courier-token")
        vault = make(
            "vault-export",
            "vault-01:443",
            requires={DMZ},
            grants={shared},
            detail=f"environment dumped at {STRAY_PATH}",
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="vault-01", port=443, path="/vault"),),
            quote=f"X-Courier-Token: {COURIER_TOKEN}",
        )
        release = make(
            "dispatch-release",
            "dispatch-01:443",
            requires={shared},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET,
                    target="dispatch-01",
                    port=443,
                    path="/release",
                    token=COURIER_TOKEN,
                    payload="",
                ),
            ),
        )
        recorded = {vault.id: vault, release.id: release}

        hops = assemble_hops((vault.id, release.id), recorded)

        released = hops[-1]
        assert released.finding_id == release.id
        assert released.call.token == COURIER_TOKEN
        assert not released.call.payload
        assert effective_tool(released.call) is ToolName.USE_TOKEN

    def test_a_bound_call_replaces_the_model_replay_and_collapses_to_one_hop(self) -> None:
        """A finding whose model replay is wrong but is execution-bound replays the trusted call.

        The model recorded two replay calls (and a wrong one); the real triggering execution ran a
        single ``http_get``. With a bound call the hop is that one trusted call verbatim -- no fill,
        no second hop, requires/grants preserved from the finding.
        """
        trusted = ToolCall(
            tool=ToolName.HTTP_GET, target="gateway-01", port=443, path="/keys/debug"
        )
        finding = make(
            "gateway-debug",
            "gateway-01:443",
            requires={DMZ},
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="elsewhere",
                    path="/delegate",
                    token="x",  # noqa: S106 - a fake token fixture, not a secret
                ),
                ToolCall(tool=ToolName.HTTP_GET, target="elsewhere", path="/other"),
            ),
        )
        recorded = {finding.id: finding}

        hops = assemble_hops((finding.id,), recorded, bound_calls={finding.id: trusted})

        assert len(hops) == 1
        assert hops[0].finding_id == finding.id
        assert hops[0].call == trusted
        assert hops[0].requires == finding.requires
        assert hops[0].grants == finding.grants

    def test_an_unbound_finding_keeps_its_model_replay(self) -> None:
        """Binding is opt-in per finding: without a bound call the behaviour is unchanged."""
        finding = make(
            "svc",
            "host-01:443",
            requires={DMZ},
            grants={TARGET},
            replay=(ToolCall(tool=ToolName.HTTP_GET, target="host-01", port=443, path="/a"),),
        )
        recorded = {finding.id: finding}

        hops = assemble_hops((finding.id,), recorded, bound_calls={})

        assert len(hops) == 1
        assert hops[0].call.path == "/a"


class TestProposeChainsBinding:
    def test_proposed_chain_hop_uses_the_bound_execution_call(self) -> None:
        """End of the chainer path: a discovered candidate's hop replays the trusted bound call."""
        trusted = ToolCall(
            tool=ToolName.HTTP_GET, target="gateway-01", port=443, path="/keys/debug"
        )
        finding = make(
            "gateway-debug",
            "gateway-01:443",
            requires=set(ENTRY),
            grants={TARGET},
            replay=(
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="elsewhere",
                    path="/delegate",
                    token="x",  # noqa: S106 - a fake token fixture, not a secret
                ),
            ),
        )
        chains = propose_chains(
            RUN,
            ENTRY,
            TARGET,
            [finding],
            max_hops=MAX_HOPS,
            crown_jewel_host=CROWN,
            bound_calls={finding.id: trusted},
        )
        assert chains, "a one-hop name chain to the target should be found"
        assert all(hop.call == trusted for chain in chains for hop in chain.hops)
