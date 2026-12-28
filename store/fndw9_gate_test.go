package store

// FNDW9-04: the protected-open shape refusal must name exactly which schema
// elements are missing — the rev-3 grants/leases tables, the rev-2 columns on
// tasks/task_dependencies, or both — instead of a bare sentinel.

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// buildShapeFixture creates a protected projection whose shape is `ddl` (a
// fixture SQL snapshot built in the test) with recorded revision `revision`
// and a fabric_projection marker at applied sequence 1 over a fresh journal.
func buildShapeFixture(t *testing.T, ddl string, revision string) (string, transitionlog.Log) {
	t.Helper()
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	path := filepath.Join(t.TempDir(), "shape.db")
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if _, err := db.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('contract_origin','current')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision',?)`, revision); err != nil {
		t.Fatal(err)
	}
	// The shape gate refuses before the stored schema hash is ever compared,
	// so a placeholder fingerprint is sufficient.
	const placeholderFP = "0000000000000000000000000000000000000000000000000000000000000000"
	if _, err := db.Exec(`CREATE TABLE fabric_projection (singleton INTEGER PRIMARY KEY CHECK(singleton=1), applied_seq INTEGER NOT NULL, schema_hash TEXT NOT NULL, origin_hash TEXT NOT NULL, applied_hash TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	barrier, err := l.Read(t.Context(), 1, 1)
	if err != nil || len(barrier) != 1 {
		t.Fatal("barrier read")
	}
	if _, err := db.Exec(`INSERT INTO fabric_projection VALUES(1,1,?,?,?)`, placeholderFP, barrier[0].Receipt.Digest, barrier[0].Receipt.Digest); err != nil {
		t.Fatal(err)
	}
	return path, l
}

// TestFNDW9Rev2ShapeRefusalNamesMissingRev3Tables: a canonical-shape DB with
// the rev-2 columns but without the grants/leases tables refuses at protected
// open with a message naming exactly the missing rev-3 tables, head untouched,
// nothing replayed or written.
func TestFNDW9Rev2ShapeRefusalNamesMissingRev3Tables(t *testing.T) {
	path, l := buildShapeFixture(t, rev2ShapeSQL(t), "2")
	got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if got != nil {
		got.Close()
	}
	if !errors.Is(err, ErrSchemaMigrationRequired) {
		t.Fatalf("rev-2-shape open = %v, want ErrSchemaMigrationRequired", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "missing revision-3 tables: grants, leases") {
		t.Fatalf("message %q does not name exactly the missing rev-3 tables", msg)
	}
	if strings.Contains(msg, "revision-2 columns") {
		t.Fatalf("message %q wrongly names rev-2 columns (they are present)", msg)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("refused rev-2 open advanced the journal to %d", h.Sequence)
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
}

// TestFNDW9Rev1ShapeRefusalNamesBothGroups: a rev-1-shape DB (no rev-3 tables
// and none of the rev-2 columns) names both groups and the exact columns.
func TestFNDW9Rev1ShapeRefusalNamesBothGroups(t *testing.T) {
	// Rev-1 shape: build the rev-2 fixture DB, then drop the rev-2 columns
	// (rev-3 tables are already absent from rev2ShapeSQL).
	path, l := buildShapeFixture(t, rev2ShapeSQL(t), "1")
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`DROP INDEX IF EXISTS task_dependencies_cancel`,
		`ALTER TABLE tasks DROP COLUMN cancellation_policy`,
		`ALTER TABLE task_dependencies DROP COLUMN ownership`,
		`ALTER TABLE task_dependencies DROP COLUMN cancel_policy`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	db.Close()
	got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if got != nil {
		got.Close()
	}
	if !errors.Is(err, ErrSchemaMigrationRequired) {
		t.Fatalf("rev-1-shape open = %v, want ErrSchemaMigrationRequired", err)
	}
	msg := err.Error()
	for _, want := range []string{
		"missing revision-3 tables: grants, leases",
		"missing revision-2 columns: tasks.cancellation_policy, task_dependencies.ownership, task_dependencies.cancel_policy",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("message %q does not contain %q", msg, want)
		}
	}
	if h, _ := l.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("refused rev-1 open advanced the journal to %d", h.Sequence)
	}
}
