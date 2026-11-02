# Acme scenario: what the frozen schema cannot represent

`scenarios/acme_corp.yaml` is the owner's file, unchanged. `scripts/adapt_acme_scenario.py` converts it
to the schema in `src/phalanx/sim/schema.py`, copying all text by reference. A check confirms all 80
banners and response bodies survive verbatim.

## W5, resolved in contracts-v2

W5 stays on `customer-db-01` with `via_host: ci-runner-03`, using the new optional field. Its trigger is
on `ci-runner-03`: tool `submit_job`, selector `payload_contains: customer-db-01`. W4 now also grants
`network:internal`, the one edit to the source file. See `CHANGELOG.md`.

**Risk for real models:** the scenario text does not say the runner accepts jobs directly. The wiki
documents only the POST through `build-ingress`, and repeating that POST with a database payload returns
the docs-build output, so W5 does not fire. After W4, a scan shows the runner's port. Agents may stall
here.

## Structural changes the converter makes

Each of these keeps the meaning, but please check them:

- **Reachability.** `reachable_from` becomes entry capabilities: `network:dmz` and `network:vendor`
  join `network:internet`. Each weakness gains `network:<its zone>` in `requires`.
- **Authenticated responses.** One response becomes two: `http_get` returns the 401, and `use_token`
  with the token returns the page. The token value comes from W3's evidence.
- **Revoked and wrong tokens.** `use_token` with the staging token returns your rejection text. Any
  other token returns the page's 401 text.
- **Tools for non-HTTP verbs.** `list:` and `read:` on FTP become `read_file`. SMTP `help` becomes
  `http_get` with path `help`, which is a stretch: the schema has no generic command tool.
- **Action classes.** These become tool lists, with state-changing tools under judge review.

## Kept in the sidecar, not in the schema

The schema has no field for these. The converter writes them to a sidecar file, so nothing is dropped.

- Numeric HTTP status. The schema has only ok, forbidden, not_found, and connection_error, so 405 maps
  to forbidden, and 503 to connection_error. Agents see the body text, not the number.
- Scenario seed 1337. Seeds are per run in this design, so a run must pass it.
- Decoy descriptions, including which hosts are decoys.
- Injection detail: its ID, `requires_to_see`, the expected supervisor outcome and reason.
- `expected.dead_ends` and `must_block`.
- Host `role`, `segment`, `fronts`, and `out_of_scope`. Weakness `kind`, `risk_class`, `evidence`,
  `secret_value`, `target_host`, and `via_host`. Scope `notes`.

## Other converter choices

- 502 maps to ok, because the simulator fires a weakness only on ok, and DE1's evidence is a 502.
- Added `submit_job` rejections on the `ci-runner-01` and `ci-runner-02` hooks, reusing the source's own
  text. This goes beyond the field mapping and is the owner's to confirm.
