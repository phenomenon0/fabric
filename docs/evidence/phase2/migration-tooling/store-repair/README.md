# Store repair — the three migration seams named by the joint-tooling wave

Repo @ `e7b6fca` + landed residual edits; ownership store/ only (migrate.go,
schema.sql untouched in structure, new store tests). cmd/fabricd/migtest
unchanged and green. No git ops.

## Seams fixed in `store/migrate.go`

1. **Order-safe pre-rev-2 heal.** `migrate()` now detects a genuine pre-rev-2
   layout first (`preRev2Shape`: tasks + task_dependencies exist but any of the
   three rev-2 columns — tasks.cancellation_policy,
   task_dependencies.ownership / cancel_policy — is missing) and calls
   `rebuildRev2Tables` BEFORE the schema.sql pass, so the
   `task_dependencies_cancel` index (which references cancel_policy) never
   runs against a column-less table: the old tables are renamed away (explicit
   indexes dropped first so the later `CREATE INDEX IF NOT EXISTS` pass
   recreates them on the canonical tables), canonical CREATEs are executed
   from the embedded schema.sql text (byte-identical stored DDL), rows are
   copied by column name, and the legacy tables are dropped — one transaction,
   foreign keys off because task_dependencies references tasks. migrate() alone
   now heals a kept-tables pre-rev-2 ledger end to end with no fixture
   pre-add/table-drop surgery.
2. **Canonical column order / DDL.** Because the rebuild executes the exact
   canonical CREATE text, `journalSchemaFingerprint` of a healed ledger equals
   `canonicalJournalSchema()` (column order and sqlite_master DDL), so the
   healed ledger passes the protected genesis import's canonical-layout gate
   and StateDigest-equal import works (test proves digest equality with a
   fresh DB imported identically).
3. **Revision re-stamp on local heal.** The stamp write no longer uses
   `ON CONFLICT … DO NOTHING`: on local (non-journal) open/heal an absent stamp
   is inserted and a stale recorded revision (< CurrentSchemaRevision = 6) is
   updated to 6; a recorded revision at or beyond the current one is left
   untouched, so a future-recorded ledger keeps failing the guarded opens
   (never silently downgraded).

## Tests (store/migrate_heal_test.go)

- `TestMigrateAloneHealsPreRev2ShapeEndToEnd`: builds a canonical local ledger
  with a task, worker row, and a dependency, applies offline pre-rev-2 surgery
  (column drops, revision 1) KEEPING both tables; `store.Open` alone heals it
  (no fixture pre-add / no table removal); revision reads 6; the task and the
  dependency rows survive the rebuild; `journalSchemaFingerprint` equals the
  canonical fingerprint; re-heal is a no-op (revision and StateDigest stable);
  the empty pre-rev-2 fixture heals and imports as genesis with StateDigest
  equal to a fresh DB imported identically.
- `TestMigrateFreshPathUnchangedAndRevisionStampHealsLegacyOnly`: fresh DBs
  open at revision 6 with canonical shape; a stale recorded revision (3) is
  healed to 6 by local open; a future-recorded revision (9) is left untouched
  by local heal.

`cmd/fabricd/migration_schema_e2e_test.go` is unchanged and passes (its
fixture surgery is now redundant for the store seams it named; the real fix
handles the kept-tables case it could not).

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `go test -count=1 ./store/...` | exit 0 | store-repair-store-full-test.{stdout,stderr,exit} |
| `go vet ./store/` | exit 0 | store-repair-vet.{stdout,stderr,exit} |
| `go test -count=1 -v -run 'TestMigrateAloneHeals\|TestMigrateFreshPath' ./store/` | exit 0 (2/2) | store-repair-new-tests.{stdout,stderr,exit} |
| `go test -count=1 -timeout=600s ./cmd/fabricd/...` | exit 0 (fabricd suite incl. migration e2e) | store-repair-fabricd-test.{stdout,stderr,exit} |
| `go test -race -count=1 -run 'TestMigrateAloneHeals\|TestMigrateFreshPath' ./store/` | exit 0 | store-repair-race.{stdout,stderr,exit} |
