# W13-02 repair — migration heal edges

Repo @ `bc4f0dd` (clean); ownership store/migrate.go + store/migrate_heal_test.go
+ this directory; cmd/ read-only; no git ops. Closing
docs/evidence/phase13-review/findings-wave13-2026-09-07.md W13-02 (MINOR).

## Fixes

(a) **Constraint-violating legacy row gets a precise heal error.** The rebuild
row-copy in `rebuildRev2Tables` now detects SQLite constraint/DB failures by
driver message (`isHealConstraintErr`: constraint/CHECK/not null/unique/foreign
key/datatype mismatch) and returns
`store.ErrMigrationHealConstraint` (new sentinel) with a hint that names the
legacy shape, the offending table being copied, the current CHECKs involved
(e.g. tasks.cancellation_policy, task_dependencies.ownership / cancel_policy)
and the operator action (repair/quarantine the rows and re-run; migrate never
guesses legacy semantics). The heal still rolls back atomically; mechanical
errors stay plain.

(b) **Tasks-only legacy layout asserted refused.** A legacy layout with
`tasks` but no `task_dependencies` is the pre-contract era: it is not rebuilt
(no `task_dependencies` to pair with), it is refused by the pre-contract /
explicit-canonical-migration gate instead of being silently migrated out of
canonical order. The refusal path is documented in the `rebuildRev2Tables`
comment and pinned by a test.

## Tests (store/migrate_heal_test.go)

- `TestMigrationHealConstraintIsWrappedWithHint` — reconstructs the historical
  partial heal (a `tasks.cancellation_policy` column appended WITHOUT the
  canonical CHECK, carrying an illegal token; deps at the rev-1 shape);
  `Open` fails with `ErrMigrationHealConstraint` whose message names "tasks",
  "canonical rebuild" and "cancellation_policy"; the rollback leaves no
  `__mig_*` table behind.
- `TestTasksOnlyLegacyLayoutIsRefused` — a minimal pre-contract tasks-only DB
  (no contract_fp, no rev-2 columns, no task_dependencies) refuses genesis
  import with a pre-contract/canonical error; the journal head is untouched.
- Existing seam tests unchanged and green.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `go test -count=1 ./store/...` | exit 0 | w13-store-full-test.{stdout,stderr,exit} |
| `go vet ./store/` | exit 0 | w13-vet.{stdout,stderr,exit} |
| `go test -count=1 -v -run 'TestMigrateAloneHeals\|TestMigrateFreshPath\|TestMigrationHealConstraintIsWrappedWithHint\|TestTasksOnlyLegacyLayoutIsRefused' ./store/` | exit 0 (4/4) | w13-new-tests.{stdout,stderr,exit} |
| `go test -race -count=1 -run 'TestMigrationHealConstraint\|TestTasksOnlyLegacy\|TestMigrateAloneHeals\|TestMigrateFreshPath' ./store/` | exit 0 | w13-race.{stdout,stderr,exit} |
| sanity: `go test -count=1 -run 'TestMigrationSchema' -timeout=600s ./cmd/fabricd/` | exit 0 | w13-fabricd-migration.{stdout,stderr,exit} |
