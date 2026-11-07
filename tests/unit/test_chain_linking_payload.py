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
        """An empty token on a literal http_get must not be filled into a use_token either."""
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
            # Literal http_get carrying neither token nor payload: it is a plain GET.
            replay=(
                ToolCall(
                    tool=ToolName.HTTP_GET, target="dispatch-01", port=443, path="/b", token=""
                ),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, probe), max_hops=MAX_HOPS, crown_jewel_host=CROWN
        )
        assert effective_tool(_hop(chain, 1)) is ToolName.HTTP_GET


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
            replay=(
                ToolCall(tool=ToolName.USE_TOKEN, target="dispatch-01", port=443, token=""),
            ),
        )

        (chain,) = propose_chains(
            RUN, ENTRY, TARGET, (vault, release), max_hops=MAX_HOPS, crown_jewel_host=CROWN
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
