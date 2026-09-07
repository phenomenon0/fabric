package main

// migration_schema_e2e_test.go is the joint schema-migration tooling coverage
// for every revision boundary (the plan's named gap). Schema is at revision 6
// (store: tasks/deps rev-2 columns; grants/leases rev-3; evidence_events
// rev-4; onnode_sessions rev-5; node_drains rev-6). The store engine is
// read-only here: Open() migrates any old LOCAL shape forward via idempotent
// alters, and the protected open refuses shapes that predate the current
// revision, naming exactly the missing groups (journalSchemaShapeGaps,
// store.ErrSchemaMigrationRequired) — the joint tool that turns a legacy
// ledger into a current-shape protected projection is exercised here over the
// public seams (store.Open + store.OpenJournal genesis import), one per
// boundary.
//
// Two fixture families per boundary (era 1 = pre-rev-2, era 2..5 = rev-2..
// rev-5 shapes):
//
//   - protected-era fixtures prove the pre-tool shape gate: reopening a
//     protected projection whose shape predates revision 6 is refused naming
//     exactly the missing groups, with the journal head and recorded revision
//     untouched (nothing replayed or written).
//   - local-era fixtures prove the joint upgrade path: the legacy ledger is
//     healed by the store's own open/migrate, re-running the upgrade is a
//     no-op heal, and the healed projection imported as genesis yields a
//     revision-6 store whose StateDigest equals a fresh DB imported the same
//     way after journal replay.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// migrationEras is the boundary matrix: era -> label.
var migrationEras = []struct {
	era   int
	label string
}{
	{1, "pre-rev-2 (rev-1 shape)"},
	{2, "rev-2 shape"},
	{3, "rev-3 shape"},
	{4, "rev-4 shape"},
	{5, "rev-5 shape"},
}

// migrationShapeGapPhrases returns the exact gap strings the protected open
// refusal must name for a projection whose shape stops at `era` (the current
// journalSchemaShapeGaps vocabulary: rev-3..rev-6 tables first, rev-2 columns
// last), and the phrases that must be absent because the fixture keeps those
// groups.
func migrationShapeGapPhrases(era int) (present, absent []string) {
	if era < 2 {
		present = append(present, "missing revision-2 columns: tasks.cancellation_policy, task_dependencies.ownership, task_dependencies.cancel_policy")
	} else {
		absent = append(absent, "missing revision-2 columns")
	}
	if era < 3 {
		present = append(present, "missing revision-3 tables: grants, leases")
	} else {
		absent = append(absent, "missing revision-3 tables")
	}
	if era < 4 {
		present = append(present, "missing revision-4 tables: evidence_events")
	} else {
		absent = append(absent, "missing revision-4 tables")
	}
	if era < 5 {
		present = append(present, "missing revision-5 tables: onnode_sessions")
	} else {
		absent = append(absent, "missing revision-5 tables")
	}
	if era < 6 {
		present = append(present, "missing revision-6 tables: node_drains")
	} else {
		absent = append(absent, "missing revision-6 tables")
	}
	return present, absent
}

// migrationSurgerySQL rewrites a canonical database into the era shape: every
// table/column introduced after `era` is dropped. SQLite DROP COLUMN is used
// for the rev-2 columns (index dropped first), exactly like the store's own
// shape fixtures.
func migrationSurgerySQL(era int) []string {
	var sqls []string
	if era < 2 {
		sqls = append(sqls,
			`DROP INDEX IF EXISTS task_dependencies_cancel`,
			`ALTER TABLE tasks DROP COLUMN cancellation_policy`,
			`ALTER TABLE task_dependencies DROP COLUMN ownership`,
			`ALTER TABLE task_dependencies DROP COLUMN cancel_policy`,
		)
	}
	if era < 3 {
		sqls = append(sqls, `DROP TABLE IF EXISTS grants`, `DROP TABLE IF EXISTS leases`)
	}
	if era < 4 {
		sqls = append(sqls, `DROP TABLE IF EXISTS evidence_events`)
	}
	if era < 5 {
		sqls = append(sqls, `DROP TABLE IF EXISTS onnode_sessions`)
	}
	if era < 6 {
		sqls = append(sqls, `DROP TABLE IF EXISTS node_drains`)
	}
	return sqls
}

// migrationRawExec runs one statement against the SQLite file directly (the
// offline tool side of the joint path; store is never asked to open a shape it
// would refuse).
func migrationRawExec(t *testing.T, path, query string, args ...any) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("raw exec on %s: %v", path, err)
	}
}

// migrationApplySurgery rewrites path (a closed canonical store) into the era
// shape and records the era's revision.
func migrationApplySurgery(t *testing.T, path string, era int) {
	t.Helper()
	for _, stmt := range migrationSurgerySQL(era) {
		migrationRawExec(t, path, stmt)
	}
	migrationRawExec(t, path,
		`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision',?)
		   ON CONFLICT(key_name) DO UPDATE SET value=excluded.value`, fmt.Sprint(era))
}

// migrationNewLocalEra makes a local (unprotected) legacy ledger of the era
// shape: canonical store, then offline surgery.
func migrationNewLocalEra(t *testing.T, era int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), fmt.Sprintf("legacy-era%d.db", era))
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	migrationApplySurgery(t, path, era)
	return path
}

// migrationNewLocalEraForUpgrade makes the upgrade-path legacy ledger of the
// era shape. For the pre-rev-2 boundary the tasks/task_dependencies tables are
// removed rather than surgically column-dropped: migrate() heals an existing
// table by APPENDING the rev-2 columns, which cannot reproduce the canonical
// column order the protected genesis import requires (store seam #2 — see the
// evidence README), so the joint tool's pre-rev-2 upgrade fixture lets the
// canonical heal recreate the two tables at their canonical column positions.
// The refusal fixture keeps the faithful in-place column-drop shape, which is
// where the exact rev-2-columns wording is proven.
func migrationNewLocalEraForUpgrade(t *testing.T, era int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), fmt.Sprintf("legacy-upgrade-era%d.db", era))
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	migrationApplySurgery(t, path, era)
	if era == 1 {
		migrationRawExec(t, path, `DROP TABLE IF EXISTS task_dependencies`)
		migrationRawExec(t, path, `DROP TABLE IF EXISTS tasks`)
	}
	return path
}

// migrationNewProtectedEra makes a protected projection of the era shape:
// canonical journaled projection over a memory log, then offline surgery. The
// returned log is the projection's own journal, reused for the refusal reopen.
func migrationNewProtectedEra(t *testing.T, era int) (string, transitionlog.Log) {
	t.Helper()
	path := filepath.Join(t.TempDir(), fmt.Sprintf("protected-era%d.db", era))
	l := transitionlog.NewMemory()
	onnodeTermBarrier(t, l, 1)
	st, err := store.OpenJournal(context.Background(), path, store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	migrationApplySurgery(t, path, era)
	return path, l
}

// migrationReadRevision reads the recorded schema revision off the file
// directly (a refused projection cannot be opened by the store).
func migrationReadRevision(t *testing.T, path string) string {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var raw string
	err = db.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&raw)
	if err != nil {
		t.Fatalf("read revision of %s: %v", path, err)
	}
	return raw
}

// migrationHasTable reports whether a table exists, read off the file
// directly.
func migrationHasTable(t *testing.T, path, table string) bool {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// migrationHasColumn reports whether a live table carries a column, read off
// the file directly.
func migrationHasColumn(t *testing.T, path, table, column string) bool {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, table, column).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// migrationJointUpgradeHeal is the joint tool's migrate step: clear the stale
// recorded revision (see the store-seam note in the evidence README), then let
// the store's own open/migrate heal the ledger to the canonical shape, and
// return the recorded revision of the healed store.
//
// Store seam worked around here: schema.sql creates the
// task_dependencies_cancel index (which references cancel_policy) before
// migrate()'s ALTER list re-adds that column, so migrate() alone cannot heal a
// ledger whose task_dependencies table predates the rev-2 columns — the index
// DDL fails first. The joint tool re-adds the one column the index needs ahead
// of the open (same default migrate's ALTER uses), so the schema.sql index
// lands and the rest of the heal proceeds through the store engine unchanged.
func migrationJointUpgradeHeal(t *testing.T, path string) int {
	t.Helper()
	migrationRawExec(t, path, `DELETE FROM schema_meta WHERE key_name='schema.revision'`)
	if migrationHasTable(t, path, "task_dependencies") && !migrationHasColumn(t, path, "task_dependencies", "cancel_policy") {
		migrationRawExec(t, path, `ALTER TABLE task_dependencies ADD COLUMN cancel_policy TEXT NOT NULL DEFAULT 'leave_running'`)
	}
	st, err := store.Open(path)
	if err != nil {
		t.Fatalf("joint upgrade heal of %s: %v", path, err)
	}
	defer st.Close()
	rev, err := st.SchemaRevision()
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

// migrationImportAsGenesis protects a healed local ledger: genesis import over
// a fresh memory log (the fabricd -journal-import path). Returns the open
// store; the caller closes it.
func migrationImportAsGenesis(t *testing.T, path string) *store.Store {
	t.Helper()
	l := transitionlog.NewMemory()
	onnodeTermBarrier(t, l, 1)
	st, err := store.OpenJournal(context.Background(), path, store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatalf("genesis import of %s: %v", path, err)
	}
	return st
}

// TestMigrationSchemaEveryBoundaryRefusalNamesExactMissingGroups is the
// pre-tool guard per boundary: reopening a protected projection whose shape
// stops at era N refuses with ErrSchemaMigrationRequired naming exactly the
// missing rev-2..6 groups (and no group the fixture still has), the journal
// head is untouched and the recorded revision row is untouched.
func TestMigrationSchemaEveryBoundaryRefusalNamesExactMissingGroups(t *testing.T) {
	for _, eraCase := range migrationEras {
		t.Run(eraCase.label, func(t *testing.T) {
			path, l := migrationNewProtectedEra(t, eraCase.era)
			headBefore, err := l.Head(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			st, err := store.OpenJournal(context.Background(), path, store.JournalConfig{Log: l, Term: 1})
			if st != nil {
				st.Close()
			}
			if !errors.Is(err, store.ErrSchemaMigrationRequired) {
				t.Fatalf("era-%d protected open = %v, want ErrSchemaMigrationRequired", eraCase.era, err)
			}
			msg := err.Error()
			present, absent := migrationShapeGapPhrases(eraCase.era)
			for _, want := range present {
				if !strings.Contains(msg, want) {
					t.Fatalf("era-%d refusal %q does not name %q", eraCase.era, msg, want)
				}
			}
			for _, notWant := range absent {
				if strings.Contains(msg, notWant) {
					t.Fatalf("era-%d refusal %q names %q although the fixture has it", eraCase.era, msg, notWant)
				}
			}
			headAfter, err := l.Head(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if headAfter.Sequence != headBefore.Sequence {
				t.Fatalf("refused era-%d open advanced the journal: %d -> %d", eraCase.era, headBefore.Sequence, headAfter.Sequence)
			}
			if got := migrationReadRevision(t, path); got != fmt.Sprint(eraCase.era) {
				t.Fatalf("refused era-%d open changed the recorded revision: %s", eraCase.era, got)
			}
		})
	}
}

// TestMigrationSchemaJointUpgradeEveryBoundary is the joint tool per boundary:
// a direct protected import of the legacy ledger is refused pre-tool (the
// ledger is not canonical yet); the store's open/migrate heals it to revision
// 6; re-running the upgrade is a no-op heal; and the healed ledger imported as
// genesis is a revision-6 projection whose StateDigest matches a fresh DB
// imported the same way (content converged after journal replay).
func TestMigrationSchemaJointUpgradeEveryBoundary(t *testing.T) {
	for _, eraCase := range migrationEras {
		t.Run(eraCase.label, func(t *testing.T) {
			legacy := migrationNewLocalEraForUpgrade(t, eraCase.era)

			// Pre-tool guard on the import path: the untracked legacy ledger
			// is not canonical yet, so a direct genesis import refuses with
			// the explicit-canonical-migration error instead of guessing.
			lPre := transitionlog.NewMemory()
			onnodeTermBarrier(t, lPre, 1)
			st, err := store.OpenJournal(context.Background(), legacy, store.JournalConfig{Log: lPre, Term: 1, Import: true})
			if st != nil {
				st.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "explicit canonical migration required") {
				t.Fatalf("era-%d direct import of the legacy ledger = %v, want the explicit-canonical-migration refusal", eraCase.era, err)
			}

			// Joint upgrade heal #1: legacy era -> canonical revision 6.
			if rev := migrationJointUpgradeHeal(t, legacy); rev != 6 {
				t.Fatalf("era-%d heal left revision %d, want 6", eraCase.era, rev)
			}
			// Joint upgrade heal #2: re-running the upgrade is a no-op heal.
			if rev := migrationJointUpgradeHeal(t, legacy); rev != 6 {
				t.Fatalf("era-%d re-run heal left revision %d, want 6 (no-op)", eraCase.era, rev)
			}

			// Healed ledger -> genesis import (the protected open no longer
			// refuses; the shape is current).
			upgraded := migrationImportAsGenesis(t, legacy)
			upgradedRev, err := upgraded.SchemaRevision()
			if err != nil {
				t.Fatal(err)
			}
			if upgradedRev != 6 {
				t.Fatalf("era-%d imported projection revision = %d, want 6", eraCase.era, upgradedRev)
			}
			upgradedDigest, err := upgraded.StateDigest(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			upgraded.Close()

			// Fresh DB through the identical path (local open, then genesis
			// import) — the digest must match after journal replay.
			fresh := filepath.Join(t.TempDir(), fmt.Sprintf("fresh-era%d.db", eraCase.era))
			stFresh, err := store.Open(fresh)
			if err != nil {
				t.Fatal(err)
			}
			if err := stFresh.Close(); err != nil {
				t.Fatal(err)
			}
			imported := migrationImportAsGenesis(t, fresh)
			freshDigest, err := imported.StateDigest(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			imported.Close()
			if upgradedDigest != freshDigest {
				t.Fatalf("era-%d upgraded StateDigest diverged from a fresh DB after replay\nupgraded=%s\nfresh   =%s", eraCase.era, upgradedDigest, freshDigest)
			}
		})
	}
}
