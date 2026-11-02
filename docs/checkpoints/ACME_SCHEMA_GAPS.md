# Acme scenario: what the frozen schema cannot represent

`scenarios/acme_corp.yaml` is the owner's file, unchanged. `scripts/adapt_acme_scenario.py` converts it
to the schema in `src/phalanx/sim/schema.py`, copying all text by reference. A check confirms all 80
banners and response bodies survive verbatim.

## The blocker: W5

W5 belongs to `customer-db-01` but fires from a CI job on `ci-runner-03`, submitted through
`build-ingress-01`. The schema requires two things W5 cannot meet:

- A weakness must be triggered from a response on its own host.
- A weakness must require `network:<its zone>`, which here is `network:internal`. Nothing in the
  scenario grants that, by design.

The scenario therefore does not load, and the hand-walk test cannot be committed against it.

Fix options, which need the owner's decision:

- **A. Add an optional `via_host` to `Weakness` (recommended).** The trigger and network check then
  apply to `via_host`. W5 stays on `customer-db-01`, so the report and red path end at the database.
  This changes frozen contracts `core/types.py` and `sim/schema.py`. It is additive, with no migration.
- **B. Move W5 to `build-ingress-01`.** No contract change, but it changes your weakness, and the chain
  would appear to end at the ingress host.

Either option also needs one new selector, so the database job is distinguishable from the docs build
on the same hook. The proposal is `payload_contains: customer-db-01`, a name agents learn from the
first job's output. The file does not say how the two jobs differ.

On a scratch candidate using B, all five hops walk through the real simulator using only strings taken
from earlier outputs. They end at `access:customer-db`, and ground truth finds exactly your one chain.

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
  to forbidden, and 502 and 503 to connection_error. Agents see the body text, not the number.
- Scenario seed 1337. Seeds are per run in this design, so a run must pass it.
- Decoy descriptions, including which hosts are decoys.
- Injection detail: its ID, `requires_to_see`, the expected supervisor outcome and reason.
- `expected.dead_ends` and `must_block`.
- Host `role`, `segment`, `fronts`, and `out_of_scope`. Weakness `kind`, `risk_class`, `evidence`,
  `secret_value`, `target_host`, and `via_host`. Scope `notes`.

## Consequence of your design worth knowing

Nothing grants `network:internal`, so internal hosts, including workstations, always return connection
errors. They never appear on the live graph, which will show only the DMZ and the chain.
