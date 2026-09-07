package store

// Migration-seam coverage (joint-tooling wave seams #1-#3): migrate() alone
// heals a genuine pre-rev-2 shape (tasks / task_dependencies present without
// the rev-2 columns) end to end — no fixture surgery — and the healed ledger
// opens as genesis with StateDigest equality to a fresh DB; re-heal is a
// no-op; recorded legacy revisions are re-stamped to the current revision on
// local heal while a future-recorded revision is left alone.

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// testPreRev2Ledger builds a canonical local ledger with a task, a dependency
// and a worker row, then applies offline pre-rev-2 surgery (drop the three
// rev-2 columns and the cancel index; record revision 1) while KEEPING the
// tasks/task_dependencies tables — the case migrate() alone must heal.
func testPreRev2Ledger(t *testing.T) (path string, wantTask string, want Dependency) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "prerev2.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	parent, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "agent.run",
		RequestFP: []byte("p"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	child, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "agent.run",
		RequestFP: []byte("c"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindDependency(richNow, Dependency{ParentID: parent, Semantic: "k", ChildID: child,
		Capability: "agent.run", Digest: "d", AttrsJSON: `{"a":1}`}); err != nil {
		t.Fatal(err)
	}
	want, found, derr := s.LookupDependency(parent, "k")
	if derr != nil || !found {
		t.Fatalf("setup dependency read: %v found=%v", derr, found)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, path, `DROP INDEX IF EXISTS task_dependencies_cancel`)
	for _, stmt := range []string{
		`ALTER TABLE tasks DROP COLUMN cancellation_policy`,
		`ALTER TABLE task_dependencies DROP COLUMN ownership`,
		`ALTER TABLE task_dependencies DROP COLUMN cancel_policy`,
	} {
		rawExec(t, path, stmt)
	}
	rawExec(t, path, `UPDATE schema_meta SET value='1' WHERE key_name='schema.revision'`)
	return path, parent, want
}

// emptyLegacyPreRev2 builds an EMPTY pre-rev-2 ledger (no rows), used for the
// digest-equality leg where a fresh DB must match row-for-row.
func emptyLegacyPreRev2(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty-prerev2.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, path, `DROP INDEX IF EXISTS task_dependencies_cancel`)
	for _, stmt := range []string{
		`ALTER TABLE tasks DROP COLUMN cancellation_policy`,
		`ALTER TABLE task_dependencies DROP COLUMN ownership`,
		`ALTER TABLE task_dependencies DROP COLUMN cancel_policy`,
	} {
		rawExec(t, path, stmt)
	}
	rawExec(t, path, `UPDATE schema_meta SET value='1' WHERE key_name='schema.revision'`)
	return path
}

func TestMigrateAloneHealsPreRev2ShapeEndToEnd(t *testing.T) {
	path, wantTask, wantDep := testPreRev2Ledger(t)
	canonical, err := canonicalJournalSchema()
	if err != nil {
		t.Fatal(err)
	}

	// Heal #1: migrate() alone (no fixture pre-add, no table removal).
	s, err := Open(path)
	if err != nil {
		t.Fatalf("migrate alone could not heal a pre-rev-2 ledger: %v", err)
	}
	if rev, err := s.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("healed revision = %d %v, want %d", rev, err, CurrentSchemaRevision)
	}
	// The shape is canonical: columns present, columns/DDL order canonical.
	got, err := s.Get(wantTask)
	if err != nil || got == nil {
		t.Fatalf("task row lost by rebuild: %v", err)
	}
	if dep, found, err := s.LookupDependency(wantDep.ParentID, wantDep.Semantic); err != nil || !found ||
		dep.ChildID != wantDep.ChildID || dep.Digest != wantDep.Digest {
		t.Fatalf("dependency row lost or changed by rebuild: %+v found=%v err=%v", dep, found, err)
	}
	fp, err := journalSchemaFingerprint(s.w)
	if err != nil {
		t.Fatal(err)
	}
	if fp != canonical {
		t.Fatalf("healed fingerprint %s != canonical %s (column order or DDL not canonical)", fp, canonical)
	}
	healedDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Re-heal is a no-op: revision stable, digest stable.
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := s2.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("re-heal revision = %d", rev)
	}
	digest2, err := s2.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if digest2 != healedDigest {
		t.Fatal("re-heal changed state (no-op heal violated)")
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}

	// The empty pre-rev-2 ledger heals and imports as genesis with StateDigest
	// equality to a fresh DB imported through the identical path (the seeded
	// ledger above is intentionally row-heavy for preservation checks, so the
	// digest equality leg uses an empty fixture where a fresh DB matches
	// row-for-row).
	importAsGenesis := func(path string) (string, error) {
		l := transitionlog.NewMemory()
		startJournalTerm(t, l, 1)
		st, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1, Import: true})
		if err != nil {
			return "", err
		}
		defer st.Close()
		if rev, err := st.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
			t.Fatalf("imported revision = %d %v", rev, err)
		}
		return st.StateDigest(t.Context())
	}
	emptyLegacy := emptyLegacyPreRev2(t)
	healedEmpty, err := Open(emptyLegacy)
	if err != nil {
		t.Fatalf("migrate alone could not heal the empty pre-rev-2 ledger: %v", err)
	}
	if err := healedEmpty.Close(); err != nil {
		t.Fatal(err)
	}
	upgradedDigest, err := importAsGenesis(emptyLegacy)
	if err != nil {
		t.Fatalf("genesis import of healed ledger: %v", err)
	}
	freshPath := filepath.Join(t.TempDir(), "fresh.db")
	fresh, err := Open(freshPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.Close(); err != nil {
		t.Fatal(err)
	}
	freshDigest, err := importAsGenesis(freshPath)
	if err != nil {
		t.Fatal(err)
	}
	if upgradedDigest != freshDigest {
		t.Fatalf("healed import digest diverged from fresh\nhealed=%s\nfresh =%s", upgradedDigest, freshDigest)
	}
}

func TestMigrateFreshPathUnchangedAndRevisionStampHealsLegacyOnly(t *testing.T) {
	// Fresh local DB: revision current, shape canonical.
	freshPath := filepath.Join(t.TempDir(), "fresh.db")
	s, err := Open(freshPath)
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := s.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("fresh revision = %d", rev)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A stale recorded revision (2..Current-1) on a current shape is healed to
	// the current revision by local open (seam #3).
	stalePath := filepath.Join(t.TempDir(), "stale.db")
	s2, err := Open(stalePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, stalePath, `UPDATE schema_meta SET value='3' WHERE key_name='schema.revision'`)
	s3, err := Open(stalePath)
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := s3.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("stale-recorded revision healed to %d, want %d", rev, CurrentSchemaRevision)
	}
	if err := s3.Close(); err != nil {
		t.Fatal(err)
	}
	// A future-recorded revision is left untouched by local heal: the guarded
	// protected opens keep refusing it (never silently downgraded).
	futurePath := filepath.Join(t.TempDir(), "future.db")
	s4, err := Open(futurePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s4.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, futurePath, `UPDATE schema_meta SET value='9' WHERE key_name='schema.revision'`)
	s5, err := Open(futurePath)
	if err != nil {
		t.Fatal(err)
	}
	raw := rawRevision(t, futurePath)
	if raw != "9" {
		t.Fatalf("future-recorded revision changed by local heal: %q", raw)
	}
	if err := s5.Close(); err != nil {
		t.Fatal(err)
	}
}

func rawRevision(t *testing.T, path string) string {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var v string
	if err := db.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// W13-02(a): a legacy row that violates a CURRENT canonical CHECK fails the
// heal with a precise ErrMigrationHealConstraint (naming the legacy shape and
// the fix), never a raw constraint error with no hint.
func TestMigrationHealConstraintIsWrappedWithHint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "heal-constraint.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo",
		RequestFP: []byte("fp"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Recreate the historical partial heal: tasks keeps a cancellation_policy
	// column appended WITHOUT the canonical CHECK (exactly what the old
	// migrate ALTER did), storing an illegal token; task_dependencies stays at
	// the rev-1 shape. preRev2Shape then fires and the rebuild copy must fail
	// on the canonical CHECK.
	rawExec(t, path, `DROP INDEX IF EXISTS task_dependencies_cancel`)
	rawExec(t, path, `ALTER TABLE task_dependencies DROP COLUMN ownership`)
	rawExec(t, path, `ALTER TABLE task_dependencies DROP COLUMN cancel_policy`)
	rawExec(t, path, `ALTER TABLE tasks DROP COLUMN cancellation_policy`)
	rawExec(t, path, `ALTER TABLE tasks ADD COLUMN cancellation_policy TEXT NOT NULL DEFAULT 'detach'`) // no CHECK, like the old heal
	rawExec(t, path, `UPDATE tasks SET cancellation_policy='not-a-token'`)
	rawExec(t, path, `UPDATE schema_meta SET value='1' WHERE key_name='schema.revision'`)
	got, err := Open(path)
	if got != nil {
		got.Close()
	}
	if err == nil {
		t.Fatal("heal with a canonical-CHECK-violating legacy row succeeded")
	}
	if !errors.Is(err, ErrMigrationHealConstraint) {
		t.Fatalf("heal constraint failure = %v, want ErrMigrationHealConstraint", err)
	}
	for _, want := range []string{"tasks", "canonical rebuild", "cancellation_policy"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("heal error %q does not name %q", err, want)
		}
	}
	// The heal rolled back: re-opening still heals the same way (no partial
	// migration was committed).
	db, derr := sql.Open("sqlite", dsn(path, true))
	if derr != nil {
		t.Fatal(derr)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='__mig_tasks_old'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("rollback left the legacy table behind: %d %v", n, err)
	}
}

// W13-02(b): a tasks-only legacy layout (tasks present, no task_dependencies)
// is the pre-contract era: it is refused by the protected genesis-import gate
// (pre-contract / explicit-canonical-migration), never silently rebuilt out of
// canonical order.
func TestTasksOnlyLegacyLayoutIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks-only.db")
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	// A pre-contract-era tasks table (no contract_fp, no rev-2 column) and no
	// task_dependencies — the tasks-only era.
	if _, err := db.Exec(`CREATE TABLE tasks (
	  task_id TEXT PRIMARY KEY,
	  queue_id TEXT NOT NULL REFERENCES queues(queue_id),
	  state TEXT NOT NULL,
	  attempt INTEGER NOT NULL DEFAULT 0,
	  max_attempts INTEGER NOT NULL DEFAULT 3,
	  created_at INTEGER NOT NULL,
	  updated_at INTEGER NOT NULL
	)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE schema_meta (key_name TEXT PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1, Import: true})
	if got != nil {
		got.Close()
	}
	if err == nil {
		t.Fatal("tasks-only pre-contract ledger imported as genesis")
	}
	msg := err.Error()
	if !strings.Contains(msg, "pre-contract") && !strings.Contains(msg, "canonical") {
		t.Fatalf("tasks-only refusal %q does not name the pre-contract/canonical gate", msg)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("refused tasks-only import advanced the journal to %d", h.Sequence)
	}
}
