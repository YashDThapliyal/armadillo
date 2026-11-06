# Phalanx Harness Audit Backlog

Living tracker turning the comprehensive audit into measured, scoped improvements.
Status values: OPEN · BLOCKED · FIXED · DEFERRED · WONTFIX (intentional tradeoff).

| ID | Problem | Evidence | Priority | Status | Fix commit | Regression test | Remaining limitations |
|----|---------|----------|----------|--------|-----------|-----------------|-----------------------|
| **EVID-1 / RECON-1** | `_citation_problems` checks quote∈evidence but not that the evidence-producing action supports the finding's claimed **subject**; a `service` finding on a host the agent never read about is accepted and spawns a probe follow-up + PROBED node. | Reproduced deterministically (scratchpad `repro_evid.py`): C1b — `service` on `db-01` citing web-01 evidence that never names db-01 → accepted → `ProbePayload:db-01` follow-up. C2/C3/C4/C5 already handled. | P2 (effectiveness; execution-gated, no capability/chain impact) | **FIXED (C1b only)** | `e833c6c` | `test_evidence_subject_binding`, `test_agent_loop` (C1b + positives) | A `service` finding is now refused unless grounded: (A) on the host the task acted on (direct observation, name need not repeat in the body), or (B) on a host its cited evidence names by canonical id or authoritative `HostCatalog` alias (evidence-backed lead); a missing-evidence case is left to the quote rule. On run-releval3-30 all **37/37** real service findings accepted (36 by (A), 1 by (B)); 0 false rejects; acme swarm unchanged. **Residual (documented, not fixed):** it rejects only the clear-fabrication class (host named nowhere) — it cannot prove *direct observation vs mere reference* (treated as a lead, acceptable), and uses the task host as the "acted-on" signal because execution records do not store the target (a within-task cross-host direct action whose response omits the host is conservatively steered to a relation). Weakness/credential/host findings, relations, grants, scope, and replay are untouched. Previously: subject==task-host breaks legitimate cross-host discovery (acme swarm: 7 failures); subject-host∈evidence breaks **3/4** legitimate walk findings because evidence names the *hostname*/*service* (`docs.acme.example`, `dev-portal-http`) while the subject uses the host **id** (`docs-proxy-01`, `dev-portal-01`) — the TOOL-1 alias fragmentation. Harm is low (one wasted probe; grants/chains stay execution-gated). Correct fix requires host-identity normalization first. |
| **TOOL-1** | Host identity uses `normalize_target` (strip/lower) only; id vs hostname vs service-name are distinct everywhere downstream (findings, subjects, capability names, chain IDs, and evidence↔subject matching). | `core/ids.py::normalize_target`; releval3 model grants are 100% `access:<flattened-hostname>` while execution grants use other names; EVID-1's 3/4 alias mismatches. | P2 | **FIXED** | `27a165b` | `test_host_catalog`, `test_host_identity_dedup` | Canonicalizes the finding **subject** only (→ finding id, graph node, probe dedup), using authoritative scenario aliases, dropping ambiguous ones, preserving unknown names. Fingerprints/actions/capabilities/relations untouched; scope/replay unchanged. Measured on releval3: **6 fewer graph nodes, 1 fewer probe**; findings/chains ~unchanged (distinct keys). Follow-ups still open: host-anchoring still uses a `split('.')` heuristic (`linking.py::_target_is_host`); execution/fingerprint dedup across aliases not addressed. Was: needs a host-identity resolver (id↔hostname↔service), used by evidence↔subject binding and capability-name reconciliation, without leaking scenario ground truth. |
| CHAIN-breadth | Combinatorial candidate set-enumeration + host-anchored supersets dominate breadth (not naming). | 295 candidates from ~11 findings; `core/chains.py`/`linking.py`. | P2 | OPEN | — | — | — |
| VAL-throughput | 1 full-replay task/chain, FIFO, no result reuse; 0 chains validated in any retained run. | releval3: validate 9 completed/24 leased/262 pending at SIGKILL. | P2 | OPEN | — | — | Do not add result caching before the validated-set correctness work; validator remains the backstop. |
| INTEL-bounding | Shared-intel bounding is alphabetical; can drop a crown-jewel host at scale. | `agents/roles/common.py` intel bounding. | P2 (generalization) | OPEN | — | — | — |
| SIM-reachability | `http_get` responses with token/payload selectors are unreachable; authoring traps. | `sim/tools.py` `_matches`/`effective_tool`. | P3 | OPEN | — | — | Load-time scenario validity check proposed. |
| ORCH-stall | No internal stall / no-progress detector; standalone orchestrator relies on external deadline. | `orchestrator.py` poll loop. | P1 (reliability) | OPEN | — | — | — |
| cap-label divergence | Specialist-authored capability names diverge from execution-confirmed grants (100% in releval3). | investigation + synthetic eval; `core/anchoring.py`. | P3 | **WONTFIX (intentional tradeoff) / DEFERRED consumer** | — | — | Grant-side already mitigated additively by `anchored_grants` (8/12 rescued). Option-1 provenance-labeling deferred until a consumer (provenance-aware ranking) exists. Do NOT add requires-aliasing or replace anchoring. |
| content-flag refusal | Provider content-safety flag was retried + failed-over (evaded the refusal). | releval3 worker logs; router taxonomy. | P2 | **FIXED** | `c739cc2` | `test_llm_content_flag`, `test_llm_router_errors` | A flagged validator relay now dead-letters with its chain left proposed — tracked as observability (memory `validator-refusal-deadletter-state`). |
| validator contract gaps | Missing deterministic coverage: target-not-reached, missing-prereq, wrong-target, lease-loss. | audit. | P2 | **FIXED** | `02e4d84`, `8a6c184` | `test_agent_roles::TestValidator`, `test_port_resolution` | — |
| empty-token / port | `token=""` misclassified as `use_token`; omitted probe port. | releval3 forensics. | P2 | **FIXED (prior)** | `aa7fd4f`, `fcfcfad` | `test_effective_tool`, `test_port_resolution` | — |
| **RETAIN-1** | A clean run (and an internal-timeout run) dropped its per-run DB; only a scope/invariant stop signal kept it, so a controlled evaluation lost its DB after a clean finish. | releval4 finished clean at 158.9s -> `phalanx_run_releval4_*` dropped; on-disk artifacts retained. | P2 | **FIXED** | `1f0667f` | `test_run_script` TestExplicitRetention (clean-keep / clean-drop / deadline-keep) + unit flag test | `--keep-database` / `RunPlan.keep_database` forces retention regardless of how the run ends; default unchanged (drop unless a stop signal fired). Prior releval/2/3 DBs survived only as orphans (run.py externally killed at ~900s before the `finally` drop), not via the keep-as-evidence path. |
| **DISCOVERY-ACTION** | Why a discovered host (ci-runner-03) never became continued investigative work in releval4, and the queue drained with 0 proposed chains. | releval4 retained artifacts + releval3 DB (consistent, separated metrics). | P2 | **NOT A HARNESS DEFECT (agent decision)** | -- (no fix) | n/a | Discovery pipeline worked: ci-runner-03 persisted as a HOST finding (`has_replay=True`); build-ingress-01 -- the host that actually reaches W4 -- was recon'd, probed, and hit 11x by the specialist. W4's effect is `submit_job`, which `effective_tool` defines as an http_get carrying a non-empty **payload**. All 11 releval4 build-ingress GETs had `payload=null` -> never a job submission -> W4 never triggered. releval3 triggered W4 x9 via `http_get build-ingress.acme.example:443 path=/runners/ci-runner-03/hooks/docs-build payload={"command":"id"}` on the SAME frozen harness. Cause = specialist exploration/synthesis variance (never formed a payload-bearing request), not discovery persistence, follow-up generation, scheduling, or premature quiescence. The 'ci-runner-03 never scanned' path is a red herring (W4 is reached via build-ingress, not direct ci-runner access). Recommend a separate, small agent-behavior evaluation. |

## Notes
- Sprint 2 shipped TOOL-1 (`27a165b`); Sprint 3 shipped EVID-1's C1b guard (`e833c6c`) on top of it, with 0 false rejects on the historical run.
- Next highest-impact candidates (choose one for the next sprint):
  - **ORCH-stall (P1, reliability)** — an internal no-progress/stall detector so a standalone orchestrator does not depend solely on an external deadline.
  - **`linking.py::_target_is_host` (follow-up to TOOL-1)** — replace the `split('.')[0]` prefix heuristic with the authoritative `HostCatalog`, so host-anchoring uses the same identity rule as findings (small, bounded).
  - **INTEL-bounding (P2, generalization)** — replace alphabetical shared-intel bounding so a crown-jewel host is not dropped at scale.

## Historical metric reconciliation (correction)

A later releval4 report wrongly stated "0 proposals and no job-submission activity across historical
runs." That conflated the literal tool name with the effect. Measured from the intact releval3 DB,
with categories kept separate (never merged into one count):

- **Chain candidates enumerated:** not separately persisted (chainer-internal).
- **Chain proposals persisted:** 295 chain rows = 286 `proposed` + 9 `rejected`; 2018 chain_hops.
- **Validation tasks created:** 295 `validate` tasks (9 completed, 24 leased, 262 pending at SIGKILL).
- **Validated chains:** 0.
- **Literal tool names:** http_get 203, scan 64, query_db 19, use_token 9, read_file 7; **submit_job 0**.
- **Effective tool names:** a payload-bearing http_get IS `submit_job`; a token-bearing http_get IS
  `use_token` (`sim/tools.py::effective_tool`). So literal `submit_job 0` does NOT mean no job submission.
- **Actual simulator-triggered effects:** W1, W2, W3, and **W4-ci-runner-no-auth (x9, granting
  `exec:ci-runner-03`+`network:internal`)** fired in releval3; **W5 never** (0). releval4 triggered
  W1/W2/W3 only; W4 and W5 never.

Corrected cross-run invariant: **W5 is never reached in any retained run.** releval3 reached and
executed W4 (via the effective-tool abstraction); releval4 stalled earlier, at W4. The earlier
forensic report ("295 proposed chains; W4 executed through the effective tool") was correct; the
releval4 generalization was the error.

## Residual uncertainty (DISCOVERY-ACTION)

- **Chainer proposed 0 chains in releval4 vs 286 in releval3.** Plausibly correct (fewer findings; no
  execution-confirmed path toward the objective capability without W4), but not independently verified
  — worth a separate, bounded look, not a fix.
- **Host-id vs FQDN addressing** interacts with effective-tool response matching; moot for this stall
  (payload was null), but a latent reachability question tied to TOOL-1. Do not change the simulator.
- **Latent HOST-finding edge case:** only a zone-discovery recon turns a HOST finding into a per-host
  recon; a specialist- or per-host-recon-discovered HOST finding generates no recon. This is correct
  scope discipline for out-of-zone hosts (a zone scan lists all in-zone hosts), so it is NOT a
  confirmed defect; recorded as an architectural note, not a fix.
