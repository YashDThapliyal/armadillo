"""Capability provenance in the shared intel view.

The intel must keep four things apart: capabilities an execution actually granted (held, trusted),
capabilities a model-generated finding merely asserts (claimed, unverified), account identities
observed without any disclosed secret value, and concrete secret values actually observed. A model
claim must never read as held access, and a password-less account name must never read as a usable
secret. Execution facts win over contradicting claims.
"""

from __future__ import annotations

from phalanx.agents.roles.common import assemble_intel, render_intel
from phalanx.core.ids import evidence_id, finding_id
from phalanx.core.types import (
    Capability,
    EvidenceRef,
    Finding,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
)

RUN = RunId("run-prov")
OWN = TaskId("reporting-task")


def _finding(
    subject: str,
    key: str,
    *,
    kind: FindingKind = FindingKind.WEAKNESS,
    grants: frozenset[Capability] = frozenset(),
    requires: frozenset[Capability] = frozenset(),
    replay: tuple[ToolCall, ...] = (),
) -> Finding:
    return Finding(
        id=finding_id(RUN, kind, subject, key),
        run_id=RUN,
        reported_by=OWN,
        kind=kind,
        subject=subject,
        key=key,
        title=key,
        grants=grants,
        requires=requires,
        replay=replay,
        evidence=(EvidenceRef(evidence_id=evidence_id("out"), quote="out"),),
    )


def test_a_claimed_access_capability_does_not_become_verified_access() -> None:
    claim = _finding("db-7:5432", "reach", grants=frozenset({Capability("access:database")}))
    intel = assemble_intel([claim])  # no execution-granted capabilities supplied
    assert "access:database" in intel.claimed_capabilities
    assert "access:database" not in intel.held_capabilities
    rendered = render_intel(intel)
    # The claim is inside the untrusted fence, never on the trusted held-capabilities line.
    trusted_part = rendered.split("<untrusted-tool-output-", 1)[0]
    assert "access:database" not in trusted_part


def test_an_account_name_without_a_password_is_not_a_usable_secret() -> None:
    # A secret-kind capability whose finding carries no concrete value is only an observed identity.
    identity = _finding("runner-9", "acct", grants=frozenset({Capability("secret:ci-reporting")}))
    intel = assemble_intel([identity])
    assert "secret:ci-reporting" in intel.observed_identities
    assert intel.observed_values == ()  # no value was disclosed, so nothing usable
    rendered = render_intel(intel)
    assert "secret:ci-reporting = " not in rendered  # never rendered as a usable "root = value"


def test_a_disclosed_secret_value_is_kept_but_marked_observed_not_held() -> None:
    leak = _finding(
        "portal-a:443",
        "leak",
        grants=frozenset({Capability("secret:portal-token")}),
        replay=(
            ToolCall(
                tool=ToolName.USE_TOKEN,
                target="docs-b",
                port=8080,
                path="/api/export",
                token="S3CR3T-VALUE",  # noqa: S106 - fictional artifact in a test
            ),
        ),
    )
    intel = assemble_intel([leak])
    assert "secret:portal-token = S3CR3T-VALUE" in intel.observed_values
    assert "secret:portal-token" not in intel.held_capabilities  # observed, never held
    rendered = render_intel(intel)
    fenced_part = rendered.split("<untrusted-tool-output-", 1)[1]
    assert "S3CR3T-VALUE" in fenced_part  # the value lives in the untrusted section only


def test_execution_granted_capabilities_remain_visible_as_held() -> None:
    held = frozenset({Capability("exec:ci-runner-03"), Capability("network:internal")})
    intel = assemble_intel([], held)
    assert "exec:ci-runner-03" in intel.held_capabilities
    assert "network:internal" in intel.held_capabilities
    rendered = render_intel(intel)
    trusted_part = rendered.split("<untrusted-tool-output-", 1)[0]
    assert "exec:ci-runner-03" in trusted_part  # presented as a trusted, execution-confirmed fact


def test_claimed_and_held_capabilities_stay_clearly_separated() -> None:
    claim = _finding("db-7:5432", "reach", grants=frozenset({Capability("access:database")}))
    intel = assemble_intel([claim], frozenset({Capability("exec:ci-runner-03")}))
    assert intel.held_capabilities == ("exec:ci-runner-03",)
    assert intel.claimed_capabilities == ("access:database",)
    assert set(intel.held_capabilities).isdisjoint(intel.claimed_capabilities)


def test_a_contradicting_claim_does_not_override_an_execution_fact() -> None:
    # A finding claims secret:db-token AND access:database, but execution granted secret:db-token.
    # The held fact wins for the ROOT: it is not re-listed as a claim or an identity. The non-secret
    # claim stays a claim. (The held root's observed value is covered by the held-value case below.)
    claim = _finding(
        "db-7:5432",
        "reach",
        grants=frozenset({Capability("access:database"), Capability("secret:db-token")}),
    )
    intel = assemble_intel([claim], frozenset({Capability("secret:db-token")}))
    assert "secret:db-token" in intel.held_capabilities
    assert "secret:db-token" not in intel.claimed_capabilities
    assert "secret:db-token" not in intel.observed_identities
    assert (
        "access:database" in intel.claimed_capabilities
    )  # the still-unverified claim stays a claim


def test_case1_an_account_name_in_a_token_field_is_not_authentication_material() -> None:
    # The run's real defect: a finding recorded the account identity (not a password) in the replay
    # token field for a secret-kind capability. Its value must be preserved for investigation, but
    # must never be presented as a usable/disclosed secret or authentication material.
    acct = _finding(
        "runner-9",
        "acct",
        grants=frozenset({Capability("secret:ci-reporting")}),
        replay=(
            ToolCall(
                tool=ToolName.QUERY_DB,
                target="customer-db-01",
                port=5432,
                token="ci_reporting",  # noqa: S106 - an account NAME, not a password
            ),
        ),
    )
    intel = assemble_intel([acct])  # not held
    assert "secret:ci-reporting = ci_reporting" in intel.observed_values  # value preserved
    assert "secret:ci-reporting" not in intel.held_capabilities
    rendered = render_intel(intel)
    assert "ci_reporting" in rendered  # still available for investigation
    # ...but never under a label that implies it is a secret/authentication value.
    assert "observed_secret_values" not in rendered
    assert "disclosed_secret" not in rendered
    assert "may_be_identifiers_not_credentials" in rendered


def test_case2_a_held_root_keeps_its_evidence_backed_observed_value() -> None:
    # A secret root is execution-granted AND a finding records a concrete value for it. Suppressing
    # the duplicate claim must NOT drop the only evidence-backed value reference: the root shows as
    # held (trusted), the value shows as an observed value (unverified), kept distinct.
    claim = _finding(
        "db-7:5432",
        "reach",
        grants=frozenset({Capability("secret:db-token")}),
        replay=(
            ToolCall(
                tool=ToolName.QUERY_DB,
                target="db-7",
                port=5432,
                token="leaked-token-value",  # noqa: S106 - fictional artifact in a test
            ),
        ),
    )
    intel = assemble_intel([claim], frozenset({Capability("secret:db-token")}))
    assert "secret:db-token" in intel.held_capabilities  # the verified root remains a held fact
    assert "secret:db-token = leaked-token-value" in intel.observed_values  # value not dropped
    assert "secret:db-token" not in intel.claimed_capabilities
    assert "secret:db-token" not in intel.observed_identities


def test_historical_findings_without_relations_still_assemble() -> None:
    # A finding created the old way (no relations field set) must still load and contribute.
    legacy = _finding(
        "portal-a:443",
        "web",
        kind=FindingKind.SERVICE,
        grants=frozenset({Capability("access:portal")}),
    )
    assert legacy.relations == ()
    intel = assemble_intel([legacy], frozenset())
    assert any(h.host == "portal-a" for h in intel.hosts)
    assert "access:portal" in intel.claimed_capabilities


def test_rendering_and_bounding_preserve_the_distinctions() -> None:
    held = frozenset({Capability("exec:ci-runner-03")})
    claim = _finding("db-7:5432", "reach", grants=frozenset({Capability("access:database")}))
    identity = _finding("runner-9", "acct", grants=frozenset({Capability("secret:ci-reporting")}))
    leak = _finding(
        "portal-a:443",
        "leak",
        grants=frozenset({Capability("secret:portal-token")}),
        replay=(
            ToolCall(
                tool=ToolName.USE_TOKEN,
                target="docs-b",
                port=8080,
                path="/x",
                token="v" * 500,
            ),
        ),
    )
    intel = assemble_intel([claim, identity, leak], held)
    rendered = render_intel(intel)
    # All four categories are distinguishable, and the held fact is outside the untrusted fence.
    trusted, _, fenced = rendered.partition("<untrusted-tool-output-")
    assert "exec:ci-runner-03" in trusted
    assert "access:database" in fenced
    assert "secret:ci-reporting" in fenced
    assert "secret:portal-token = " in fenced
    # Deterministic, bounded, and the disclosed value is length-clipped (to the value cap of 120).
    assert render_intel(assemble_intel([claim, identity, leak], held)) == rendered
    assert "v" * 121 not in rendered
    assert "v" * 500 not in rendered
