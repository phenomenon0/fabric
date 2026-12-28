package store

// FNDW4-01 tests: a genuine pre-revision-2 (pre-column) protected projection —
// tasks without cancellation_policy, task_dependencies without ownership /
// cancel_policy — must be refused at protected open with the dedicated
// ErrSchemaMigrationRequired sentinel, before any replay or write, because
// rev-2 code writes those columns unconditionally and migrate() ALTERs never
// run on protected databases. Same-shape legacy (columns present, no recorded
// revision) must still adopt on open (FNDW3-02 regression).

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// buildPreColumnProjection creates a protected, genuinely pre-column (rev-1
// shape) projection database with one committed journal record, exactly as a
// pre-revision-2 coordinator would have left it: fabric_projection at applied
// sequence 1, recorded schema.revision 1 (or none when stamp=false). The
// old-shape database is built in the test from the canonical schema by
// removing the three revision-2 columns — schema.sql itself is never mutated.
func buildPreColumnProjection(t *testing.T, path string, l transitionlog.Log, stamp bool) {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if _, err := db.Exec(schemaSQL); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DROP INDEX IF EXISTS task_dependencies_cancel`); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`ALTER TABLE tasks DROP COLUMN cancellation_policy`,
		`ALTER TABLE task_dependencies DROP COLUMN ownership`,
		`ALTER TABLE task_dependencies DROP COLUMN cancel_policy`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for _, probe := range []struct{ table, column string }{
		{"tasks", "cancellation_policy"},
		{"task_dependencies", "ownership"},
		{"task_dependencies", "cancel_policy"},
	} {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, probe.table, probe.column).Scan(&n); err != nil || n != 0 {
			t.Fatalf("rev-1 fixture still has %s.%s: %d %v", probe.table, probe.column, n, err)
		}
	}
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('contract_origin','current')`); err != nil {
		t.Fatal(err)
	}
	if stamp {
		if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision','1')`); err != nil {
			t.Fatal(err)
		}
	}
	shapeFP, err := journalSchemaFingerprint(db)
	if err != nil {
		t.Fatal(err)
	}
	if canonical, err := canonicalJournalSchema(); err != nil || canonical == shapeFP {
		t.Fatalf("rev-1 fixture fingerprint equals canonical (rev-2): %v", err)
	}
	entries, err := l.Read(t.Context(), 1, 1)
	if err != nil || len(entries) != 1 {
		t.Fatalf("barrier read: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE fabric_projection (singleton INTEGER PRIMARY KEY CHECK(singleton=1), applied_seq INTEGER NOT NULL, schema_hash TEXT NOT NULL, origin_hash TEXT NOT NULL, applied_hash TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO fabric_projection VALUES(1,1,?,?,?)`, shapeFP, entries[0].Receipt.Digest, entries[0].Receipt.Digest); err != nil {
		t.Fatal(err)
	}
}

func TestFNDW4PreColumnProjectionRefusedBeforeReplayOrWrite(t *testing.T) {
	for _, stamp := range []bool{true, false} {
		name := "recorded-revision-1"
		if !stamp {
			name = "no-recorded-revision"
		}
		t.Run(name, func(t *testing.T) {
			l := transitionlog.NewMemory()
			startJournalTerm(t, l, 1)
			path := filepath.Join(t.TempDir(), "precolumn.db")
			buildPreColumnProjection(t, path, l, stamp)

			got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
			if got != nil {
				got.Close()
			}
			if !errors.Is(err, ErrSchemaMigrationRequired) {
				t.Fatalf("pre-column protected open = %v, want ErrSchemaMigrationRequired", err)
			}
			if !strings.Contains(err.Error(), "joint schema-migration tool") {
				t.Fatalf("refusal message %q does not name the missing joint migration tool", err)
			}
			// Nothing was replayed, adopted or partially migrated.
			if h, _ := l.Head(t.Context()); h.Sequence != 1 {
				t.Fatalf("refused open advanced the journal to %d", h.Sequence)
			}
			db, err := sql.Open("sqlite", dsn(path, true))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var applied int64
			if err := db.QueryRow(`SELECT applied_seq FROM fabric_projection WHERE singleton=1`).Scan(&applied); err != nil || applied != 1 {
				t.Fatalf("projection marker changed by refused open: %d %v", applied, err)
			}
			var tasks int
			if err := db.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&tasks); err != nil || tasks != 0 {
				t.Fatalf("refused open wrote task rows: %d %v", tasks, err)
			}
			var rev string
			rowErr := db.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&rev)
			if stamp {
				if rowErr != nil || rev != "1" {
					t.Fatalf("recorded revision changed by refused open: %q %v", rev, rowErr)
				}
			} else if rowErr == nil {
				t.Fatalf("refused open recorded a revision on an unstamped pre-column projection: %q", rev)
			}
		})
	}
}

// TestFNDW4SameShapeLegacyStillAdopts is the FNDW3-02 regression under
// revision 2: a same-shape projection (current canonical columns present) with
// no recorded revision still adopts at open — one journaled 0->2 record — and
// is not caught by the pre-column gate.
func TestFNDW4SameShapeLegacyStillAdopts(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, path, `DELETE FROM schema_meta WHERE key_name='schema.revision'`)
	headBefore, _ := l.Head(t.Context())
	legacy, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if rev, _ := legacy.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("same-shape legacy revision after open = %d, want %d", rev, CurrentSchemaRevision)
	}
	history, err := legacy.SchemaAdvanceHistory()
	if err != nil || len(history) != 1 || history[0].From != 0 || history[0].To != CurrentSchemaRevision {
		t.Fatalf("same-shape legacy history = %+v, %v", history, err)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != headBefore.Sequence+1 {
		t.Fatalf("same-shape legacy adoption appended %d records", h.Sequence-headBefore.Sequence)
	}
	// Rev-2 writes work on the adopted projection (the columns exist).
	if _, _, err := legacy.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("x"), Idempotent: true}); err != nil {
		t.Fatalf("rev-2 submit on same-shape adopted projection failed: %v", err)
	}
}
