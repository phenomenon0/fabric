# Store-backed authority — durable grants + lease records (schema rev 3)

Wave-9 packet A. Repo `@ 4627a6d`; ownership store/ only
(schema.sql, migrate.go, journal.go, schema_revision.go, new authority files +
tests). No git ops. Closes the F10-composition audit gap: the fabric store now
has durable, journaled grant/revocation rows and lease records instead of only
BLOCKED task_events.

## Gap closed

`docs/evidence/phase5/composition/README.md` recorded: "the fabric store has NO
durable grant/revocation rows … approvals exist only as BLOCKED task_events rows
naming a task, not a scoped grant (no audience/operation/object/generation
vocabulary)"; `dev` authority was DEV, `store-backed` refused at boot. This
packet ships the rows + a coordinator issuance surface whose shapes carry the
frozen semantics (scoped-grants-v1.md §2, compound-lease-v1.md §2,
contracts-v0.1.md §4, operator decision D9) and match the
`adapters/halgw.ScopedGrant` / `GrantAuthority` consumer contract.

## Schema rev 3 (2 → 3)

- New journal tables `grants` and `leases` (schema.sql + migrate.go idempotent
  CREATE IF NOT EXISTS). Both are appended to `store/journal.go` `journalTables`,
  so every row is captured by the same journal triggers, replays, rides
  checkpoints and StateDigest, and no unprotected write path exists (all
  authority methods refuse on a local, journal-less store with
  `ErrAuthorityLocal`).
- `grants`: grant_id (PK), issuer_id, subject_principal_id, audience_json,
  parent_grant_id + parent_scope_json (narrowing snapshot), entity_id,
  capability_id, generation, operations_json, session_id, action_digest,
  destination_entity_ids_json, data_classes_json, not_before_ms,
  expires_at_ms, revocation_epoch, revoked_at_ms/revocation_reason, lease
  scope (lease_id/lease_term/lease_epoch for lease-scoped grants), proof_ref,
  created_at_ms.
- `leases`: lease_id (PK), entity_id, capability_id, holder_principal_id,
  grant_ids_json, authority_term, resource_epoch, expires_at_ms, state
  (active|released|revoked), revocation_epoch, created/renewed/released_at_ms,
  revocation_reason. released/revoked are permanent terminal states; expiry is
  temporal.
- `CurrentSchemaRevision` 2 → 3 (migrate seeds 3; genesis/adopt stamp 3). The
  FNDW4-01 shape gate moved to the very top of `EnableJournal`
  (`journalShapeIsCurrentSchema` over sqlite_master/table_info, before any
  journalTables introspection): protected projections whose shape predates the
  rev-2 columns or the rev-3 tables are refused with
  `ErrSchemaMigrationRequired` (message names the not-yet-shipped joint
  migration tool) before any replay or write — rev-2 projections refuse
  consistently with rev-1.

## Store API (journaled; one journal transition per operation)

- `IssueGrant(now, Grant)` — validates issuer/audience/object/operation pins
  (operations ⊆ frozen vocabulary), duplicate grant id → `ErrGrantConflict`;
  delegated grants: parent must exist, be live, same issuer, same object
  incarnation, and the child must narrow operations/destinations/data
  classes/lifetime (parent-scope snapshot stored); lease-scoped grants must
  pin an active lease at matching term/epoch. Parent/lease references are
  re-confirmed inside the serialized transaction.
- `RevokeGrant(now, id, reason)` — durable epoch bump (0→1 first), journaled;
  double revoke → `ErrGrantRevoked`.
- `ResolveGrant(id)` — grant + current revocation epoch + derived revoked.
- `IssueLease(now, Lease)` / `RenewLease(now, id, until)` (authority term
  increments; refuses released/revoked/expired — no revival) /
  `ReleaseLease(now, id)` / `RevokeLease(now, id, reason)` /
  `ResolveLease(now, id) (term, epoch, held, error)` — the
  `GrantAuthority.Lease` shape the halgw send boundary consumes.

## Tests (store/authority_test.go, 7 functions)

Issue/resolve/revoke lifecycle incl. duplicate-id conflict and epoch bump
visible to ResolveGrant; parent-narrowing validation (widening ops/dest/life,
different issuer/object, revoked parent all refused); lease issue/renew/
release/revoke fencing (stale-epoch pin refused, expiry honored, no revival
after release, duplicate lease id conflict, missing/revoked grant refs
refused); lease-scoped grants pin term/epoch; journaled recovery — fresh-DB
full replay AND checkpoint `RecoverToStore` reconstruct grants/leases with
identical StateDigest, revoked grants stay revoked at epoch 1, live leases stay
held (mirror of the revocation-survival test); schema rev-3 opens clean and a
built-in-test rev-2 canonical-shape projection (schema truncated at the rev-3
marker, revision row 2) is refused with `ErrSchemaMigrationRequired` naming the
joint tool, journal head untouched; local-store refusals for every write.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | exit 0 | store-authority-store-full-test.{stdout,stderr,exit} |
| `GOTOOLCHAIN=auto go vet ./store/` | exit 0 | store-authority-vet.{stdout,stderr,exit} |
| `go test -count=1 -v -run 'TestAuthority\|TestGrant\|TestLease\|TestSchemaRevision3' ./store/` | exit 0 (7/7) | store-authority-new-tests.{stdout,stderr,exit} |
| `go test -race -count=1 -run 'TestAuthority\|TestGrant\|TestLease\|TestSchemaRevision3\|TestRecover\|TestCheckpoint' ./store/` | exit 0 | store-authority-race.{stdout,stderr,exit} |

## Required changes elsewhere (coordinator + halgw consumption)

- Coordinator issuance: `IssueGrant`/`RevokeGrant` are the store surface a
  future coordinator authority uses to issue grants under the coordinator
  credential and to distribute revocations; `ResolveGrant` maps row → the
  halgw.ScopedGrant shape (fields align; IssuerKind is fixed to coordinator
  issuance by construction — worker paths cannot reach these methods).
  `ResolveLease` already returns the exact `GrantAuthority.Lease` signature.
- A store-backed `GrantAuthority` adapter (cmd/fabricd/gateway.go or
  adapters/halgw) can then satisfy the composition's `store-backed` mode; the
  `dev` file authority remains for operator-granted DEV flows.
- Joint schema-migration tooling (journaled DDL + revision advance) is still
  required to open pre-rev-3 projections; until it ships the shape gate fails
  closed (FNDW4-01 pattern extended to rev 3).

## FNDW9-04 repairs — shape-gate refusal names the missing elements

The protected-open shape gate (schema rev 3) now reports precisely which
schema elements a pre-rev-3 projection is missing instead of a bare sentinel:
`journalSchemaShapeGaps` (store/journal.go) enumerates "missing revision-3
tables: grants, leases" and/or "missing revision-2 columns:
tasks.cancellation_policy, task_dependencies.ownership,
task_dependencies.cancel_policy", and `EnableJournal` returns
`ErrSchemaMigrationRequired: <gaps>` (sentinel unchanged, so `errors.Is` and
message checks for the joint-migration-tool wording still hold) before any
introspection, replay or write.

Tests (store/fndw9_gate_test.go): a canonical rev-2-shape DB (rev-2 columns
present, no grants/leases tables) refuses with a message naming exactly the
missing rev-3 tables and never mentioning rev-2 columns; journal head,
projection marker and task rows unchanged (nothing replayed/written). A
rev-1-shape DB (rev-2 fixture minus the three columns) refuses naming both
groups and each exact column. Rev-3 clean opens and same-shape legacy
adoption are unchanged (full suite).

| Command | Exit | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 | store-authority-fndw9-full-test.* |
| `GOTOOLCHAIN=auto go vet ./store/` | 0 | store-authority-fndw9-vet.* |
| `go test -count=1 -v -run 'TestFNDW9' ./store/` | 0 (2/2) | store-authority-fndw9-new-tests.* |
| `go test -race -count=1 -run 'TestFNDW9' ./store/` | 0 | store-authority-fndw9-race.* |
