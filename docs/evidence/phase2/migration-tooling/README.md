# Phase 2 — joint schema-migration tooling: every revision boundary

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `e7b6fca`
(worktree clean at start; no git commits by this packet). Ownership:
`cmd/fabricd/` only (new `cmd/fabricd/migration_schema_e2e_test.go`, this
directory). `store/` READ-ONLY: `migrate()` +
`journalSchemaShapeGaps`/`ErrSchemaMigrationRequired` + `schema.sql` are the
engine under test; nothing in store/ was changed. Other agents edit `sched/`,
`scripts/`, `./` concurrently; `./cmd/fabricd` runs below were clean at
capture time.

The plan's named gap was joint tooling: an executable path that upgrades a
legacy-shaped DB (pre-rev-2, rev-2-shape, … rev-5-shape) to the current
revision-6 shape and verifies each boundary. Schema revision history:
rev-2 = `tasks.cancellation_policy` / `task_dependencies.ownership` +
`cancel_policy`; rev-3 = `grants`/`leases` tables; rev-4 = `evidence_events`;
rev-5 = `onnode_sessions`; rev-6 = `node_drains`.

## Boundary matrix (cmd/fabricd/migration_schema_e2e_test.go)

Two fixture families per boundary, built by offline surgery on a canonical
store (drop every table/column introduced after the era; record the era's
revision):

| Era → 6 | Pre-tool protected-open refusal (names exactly the missing groups; head + recorded revision untouched) | Joint upgrade (local ledger: open/migrate heal → rev 6, re-run no-op) → genesis import digest == fresh DB after replay |
|---|---|---|
| pre-rev-2 | `TestMigrationSchemaEveryBoundaryRefusalNamesExactMissingGroups/pre-rev-2…`: rev-2 columns (exact 3), rev-3 tables, rev-4/5/6 tables | `…JointUpgradeEveryBoundary/pre-rev-2…` |
| rev-2 | same test /rev-2…: rev-3, rev-4, rev-5, rev-6 tables | same /rev-2… |
| rev-3 | …/rev-3…: rev-4, rev-5, rev-6 tables | …/rev-3… |
| rev-4 | …/rev-4…: rev-5, rev-6 tables | …/rev-4… |
| rev-5 | …/rev-5…: rev-6 tables | …/rev-5… |

Each test also asserts the phrases the message must NOT name (groups the
fixture still has), so the wording is exact; refusal asserts journal head
sequence and the recorded revision row are untouched. The upgrade leg asserts:
a direct genesis import of the untracked legacy ledger refuses first
("explicit canonical migration required" — the pre-tool guard), heal #1 lands
revision 6, heal #2 is a no-op heal (revision 6 again), the healed ledger then
imports as genesis (protected open no longer refuses), and its StateDigest
equals a fresh local DB imported through the identical path.

## Store seams named (store/ read-only; not changed)

1. **`store/migrate.go` cannot heal a pre-rev-2 column shape by itself.**
   `schema.sql` creates the `task_dependencies_cancel` index (which references
   `cancel_policy`) before `migrate()`'s ALTER list re-adds that column, so
   `migrate()` fails with "no such column: cancel_policy" on a ledger whose
   `task_dependencies` predates the rev-2 columns. The joint tool pre-adds the
   one column (same default migrate's ALTER uses) ahead of the open.
2. **In-place column-append heals cannot canonicalize column order.**
   `journalSchemaFingerprint` is column-order/DDL-sensitive and genesis import
   requires the canonical layout, while `migrate()` heals an existing table by
   appending columns — so a pre-rev-2-shape ledger healed in place is refused
   at import ("explicit canonical migration required"). The upgrade fixture
   for the pre-rev-2 boundary therefore removes the two tables so the
   canonical heal recreates them at canonical positions; the refusal fixture
   keeps the faithful in-place column-drop shape (that is where the exact
   rev-2-columns wording is proven). A real fix would rebuild old-layout
   tables (or canonicalize layout) during migrate.
3. **Recorded legacy revisions are not re-stamped by local heal.**
   `migrate()` writes the revision stamp with `ON CONFLICT … DO NOTHING`
   (store/migrate.go), so a legacy local DB recorded under rev 2..5 keeps its
   stale stamp after the shape heals. The joint tool clears the stale stamp
   before the canonical heal (the heal then records rev 6 like a fresh DB).
   The precise seam: make migrate() upsert the revision to
   `CurrentSchemaRevision` on local open (or expose a local advance path).

## Verification (recorded in this directory)

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `go test -count=1 -timeout=600s ./cmd/fabricd/...` | exit 0 — fabricd 60/60 (58 pre-existing + 2 new) | `migration-suite.log` |
| `go vet ./cmd/fabricd/` | exit 0, no findings | `migration-vet.log` |
| `go test -count=1 -run 'Migration\|Migrate\|Shape\|Rev' -v ./cmd/fabricd/` | exit 0 — targeted -v run | `migration-targeted.log` |
| `go test -race -count=1 -run 'TestMigrationSchema' -v ./cmd/fabricd/` | exit 0 — both new tests PASS under race | `migration-race.log` |

`gofmt -l cmd/fabricd/` clean. `./store` and `./...` tests not run (store
read-only / concurrently owned).
