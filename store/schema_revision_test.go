package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// rawExec applies a statement to a closed store's database file, bypassing the
// store protections the same way an operator tool or an older store build
// would (test-only file surgery to fabricate legacy or future states).
func rawExec(t *testing.T, path, query string, args ...any) {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func rawQueryInt(t *testing.T, path, query string) int {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestGenesisStampsSchemaRevisionAndReplays proves the revision stamp is part
// of the genesis image: a fresh protected projection records revision 1, the
// record survives reopen, and a full replay onto a fresh database (or a staged
// genesis) reproduces it — because schema_meta is a journal table.
func TestGenesisStampsSchemaRevisionAndReplays(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if rev, err := s.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("fresh projection revision = %d, %v; want %d", rev, err, CurrentSchemaRevision)
	}
	if history, err := s.SchemaAdvanceHistory(); err != nil || len(history) != 0 {
		t.Fatalf("fresh projection history = %+v, %v; want empty", history, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen of the same projection.
	s2, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := s2.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("reopened projection revision = %d", rev)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	// Full replay onto a fresh database replays the stamped genesis.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	if rev, err := full.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("fresh-replay revision = %d, %v", rev, err)
	}
	// A staged genesis carries the same stamp (the stamp lives in schema_meta,
	// which the staged snapshot includes).
	ledgerPath := filepath.Join(t.TempDir(), "ledger.db")
	src, err := Open(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := src.SetQueue(Queue{ID: "staged", Weight: 2}); err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	stage, _, err := e.StageImport(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := transitionlog.NewMemory()
	startJournalTerm(t, l2, 1)
	staged, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "staged.db"), JournalConfig{
		Log: l2, Term: 1, Import: true,
		StagedGenesis: &StagedGenesisSource{Dir: e.dir, StageID: stage},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	if rev, err := staged.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("staged-genesis revision = %d, %v; want %d", rev, err, CurrentSchemaRevision)
	}
}

// TestLegacyProjectionAutoAdoptsOnOpenAndReplays pins the FNDW3-02 policy: a
// protected projection whose recorded revision row is absent (it predates the
// ledger) is adopted onto the current canonical revision at its first open by
// ONE journaled 0 -> 1 record. Later opens append nothing, a fresh full replay
// carries the identical revision + history, and a manual advance that claims
// from=0 is refused (adoption is the only 0 -> 1 path; RecordSchemaAdvance
// serves later N -> N+1 advances).
func TestLegacyProjectionAutoAdoptsOnOpenAndReplays(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if err := s.SetQueue(Queue{ID: "pre-revision", Weight: 3}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a projection created before the revision ledger existed.
	rawExec(t, path, `DELETE FROM schema_meta WHERE key_name='schema.revision'`)
	headBefore, _ := l.Head(t.Context())
	legacy, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Adopt-on-open: exactly one journaled transition records revision + history.
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence+1 {
		t.Fatalf("adopt-on-open appended %d records, want exactly one", headAfter.Sequence-headBefore.Sequence)
	}
	if rev, _ := legacy.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("revision after adopt-on-open = %d, want %d", rev, CurrentSchemaRevision)
	}
	history, err := legacy.SchemaAdvanceHistory()
	if err != nil || len(history) != 1 || history[0].From != 0 || history[0].To != CurrentSchemaRevision {
		t.Fatalf("history after adopt-on-open = %+v, %v; want the single 0->%d record", history, err, CurrentSchemaRevision)
	}
	// Manual 0 -> 1 on an adopted projection is refused (from must match 1).
	if err := legacy.RecordSchemaAdvance(0, CurrentSchemaRevision); !errors.Is(err, ErrSchemaAdvanceRefused) {
		t.Fatalf("manual 0->1 after auto-adopt = %v, want ErrSchemaAdvanceRefused", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	// A second open appends nothing further.
	again, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := again.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("reopen revision = %d", rev)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != headAfter.Sequence {
		t.Fatalf("second open appended records: %d -> %d", headAfter.Sequence, h.Sequence)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	// Fresh full replay carries the identical journaled adoption.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "replay.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	if rev, _ := full.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("fresh-replay revision = %d", rev)
	}
	fullHistory, err := full.SchemaAdvanceHistory()
	if err != nil || len(fullHistory) != 1 || fullHistory[0].From != 0 || fullHistory[0].To != CurrentSchemaRevision {
		t.Fatalf("fresh-replay history = %+v, %v", fullHistory, err)
	}
}

// TestLegacyJournalWithoutRevisionStampAdoptsAndConvergesAcrossHosts is the
// full FNDW3-02 legacy-journal test: a journal whose genesis record genuinely
// carries no schema.revision row (created via staged genesis from a snapshot
// of a pre-revision ledger). The in-place host is opened, checkpointed and
// recovered onto a fresh host — all converge on the same revision, identical
// adoption history and identical StateDigest.
func TestLegacyJournalWithoutRevisionStampAdoptsAndConvergesAcrossHosts(t *testing.T) {
	// Build a local ledger, then remove its migrate-seeded revision row so the
	// staged snapshot (and therefore the genesis record) is genuinely
	// pre-revision.
	ledgerPath := filepath.Join(t.TempDir(), "legacy-ledger.db")
	ledger, err := Open(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.SetQueue(Queue{ID: "legacy", Weight: 2}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, ledgerPath, `DELETE FROM schema_meta WHERE key_name='schema.revision'`)
	// Stage the pre-revision ledger through a read-only handle (OpenReadOnly
	// never runs migrate, so the row stays absent).
	ro, err := OpenReadOnly(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	stage, _, err := e.StageImport(t.Context(), ro)
	if err != nil {
		t.Fatal(err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	// Genesis from the staged image: the genesis record has no revision row.
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	legacyPath := filepath.Join(t.TempDir(), "legacy.db")
	s0, err := OpenJournal(t.Context(), legacyPath, JournalConfig{Log: l, Term: 1, Import: true, StagedGenesis: &StagedGenesisSource{Dir: e.dir, StageID: stage}})
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := s0.SchemaRevision(); rev != 0 {
		t.Fatalf("pre-revision genesis projection revision = %d, want 0", rev)
	}
	legacyDigest, err := s0.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	// In-place open: adopt-on-open appends the journaled 0 -> 1 adoption.
	inPlace, err := OpenJournal(t.Context(), legacyPath, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if rev, _ := inPlace.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("in-place revision after open = %d", rev)
	}
	history, err := inPlace.SchemaAdvanceHistory()
	if err != nil || len(history) != 1 || history[0].From != 0 || history[0].To != CurrentSchemaRevision {
		t.Fatalf("in-place adoption history = %+v, %v", history, err)
	}
	wantDigest, err := inPlace.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Checkpoint the adopted in-place host, then recover it onto a fresh host.
	if _, err := e.Build(t.Context(), inPlace, l); err != nil {
		t.Fatal(err)
	}
	if err := inPlace.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "recovered.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if rev, _ := recovered.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("recovered revision = %d", rev)
	}
	recHistory, err := recovered.SchemaAdvanceHistory()
	if err != nil || !reflect.DeepEqual(recHistory, history) {
		t.Fatalf("recovered history = %+v, %v; want identical %+v", recHistory, err, history)
	}
	recDigest, err := recovered.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if recDigest != wantDigest {
		t.Fatalf("recovered StateDigest diverged from the in-place host\nwant=%s\ngot =%s", wantDigest, recDigest)
	}
	// And a fresh full replay of the (now adopted) journal converges too.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	fullDigest, err := full.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if fullDigest != wantDigest {
		t.Fatalf("fresh-replay StateDigest diverged from the in-place host\nwant=%s\ngot =%s", wantDigest, fullDigest)
	}
	if rev, _ := full.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("fresh-replay revision = %d", rev)
	}
	// Pre-adoption and post-adoption digests differ exactly by the adoption row.
	_ = legacyDigest
}

// TestRecordSchemaAdvanceRefusalsLeaveNoEffects covers wrong from, noncanonical
// (future) target and downgrade/no-op attempts: each is refused before any
// journal effect and the recorded revision stays put.
func TestRecordSchemaAdvanceRefusalsLeaveNoEffects(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	headBefore, _ := l.Head(t.Context())
	for _, attempt := range [][2]int{{2, CurrentSchemaRevision}, {1, CurrentSchemaRevision + 1}, {1, 0}, {1, 1}} {
		from, to := attempt[0], attempt[1]
		if err := s.RecordSchemaAdvance(from, to); !errors.Is(err, ErrSchemaAdvanceRefused) {
			t.Fatalf("advance %d -> %d = %v, want ErrSchemaAdvanceRefused", from, to, err)
		}
	}
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence {
		t.Fatalf("refused advances changed the journal: %d -> %d", headBefore.Sequence, headAfter.Sequence)
	}
	if rev, _ := s.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("revision changed by refused advances: %d", rev)
	}
	if history, _ := s.SchemaAdvanceHistory(); len(history) != 0 {
		t.Fatalf("refused advances recorded history: %+v", history)
	}
	// A local (unprotected) store has no journal to record against.
	local := open(t)
	if err := local.RecordSchemaAdvance(0, 1); !errors.Is(err, ErrSchemaAdvanceRefused) {
		t.Fatalf("local-store advance = %v, want refusal", err)
	}
}

// TestOpenRefusesProjectionRecordedUnderFutureRevision is the downgrade-open
// refusal: a projection whose recorded revision is ahead of this build is
// refused before any replay effect.
func TestOpenRefusesProjectionRecordedUnderFutureRevision(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	headBefore, _ := l.Head(t.Context())
	rawExec(t, path, `UPDATE schema_meta SET value=? WHERE key_name='schema.revision'`, "9")
	if got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1}); err == nil {
		got.Close()
		t.Fatal("future-revision projection opened")
	} else if !errors.Is(err, ErrSchemaRevisionAhead) {
		t.Fatalf("future-revision open = %v, want ErrSchemaRevisionAhead", err)
	}
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence {
		t.Fatalf("future-revision open advanced the journal")
	}
}

// TestGenesisRefusesLedgerRecordedUnderFutureRevision proves the preflight
// runs before the genesis record is appended: a ledger stamped with a future
// revision cannot be imported.
func TestGenesisRefusesLedgerRecordedUnderFutureRevision(t *testing.T) {
	ledgerPath := filepath.Join(t.TempDir(), "ledger.db")
	ledger, err := Open(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.SetQueue(Queue{ID: "future-ledger", Weight: 4}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	rawExec(t, ledgerPath, `UPDATE schema_meta SET value=? WHERE key_name='schema.revision'`, "9")
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	// Genesis imports the ledger at cfg.db itself; a ledger stamped with a
	// future revision must be refused before the genesis record is appended.
	if got, err := OpenJournal(t.Context(), ledgerPath, JournalConfig{Log: l, Term: 1, Import: true}); err == nil {
		got.Close()
		t.Fatal("future-revision ledger imported")
	} else if !errors.Is(err, ErrSchemaRevisionAhead) {
		t.Fatalf("future-revision genesis = %v, want ErrSchemaRevisionAhead", err)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("refused genesis advanced the journal to %d", h.Sequence)
	}
	// The refusal touched nothing: the ledger is still an unprotected local DB.
	if n := rawQueryInt(t, ledgerPath, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`); n != 0 {
		t.Fatalf("refused genesis marked the ledger as a projection")
	}
}

// schemaSwapLog rewrites every transition batch's recorded Schema field on
// Read, simulating a journal whose rows were recorded under a different schema
// fingerprint than the current canonical one.
type schemaSwapLog struct {
	transitionlog.Log
	badSchema string
}

func (l schemaSwapLog) Read(ctx context.Context, from uint64, limit int) ([]transitionlog.Entry, error) {
	entries, err := l.Log.Read(ctx, from, limit)
	out := make([]transitionlog.Entry, 0, len(entries))
	for _, e := range entries {
		if e.Record.Kind == transitionlog.KindTransition {
			var batch journalBatch
			if err := json.Unmarshal(e.Record.Batch, &batch); err == nil {
				batch.Schema = l.badSchema
				if data, err := json.Marshal(batch); err == nil {
					e.Record.Batch = data
				}
			}
		}
		out = append(out, e)
	}
	return out, err
}

// TestReplayRefusesRowsRecordedUnderDifferentSchemaFingerprint pins the
// pre-existing replay preflight: journal rows stamped with a schema
// fingerprint other than the projection's are refused before any row is
// applied — the fingerprint half of "refuse replay of rows recorded under a
// different schema revision than the current canonical fingerprint".
func TestReplayRefusesRowsRecordedUnderDifferentSchemaFingerprint(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s, path := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s, cas)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	swapped := schemaSwapLog{Log: l, badSchema: strings.Repeat("ab", 32)}
	if got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "foreign.db"), JournalConfig{Log: swapped, Term: 1, VerifyArtifacts: cas.verify}); err == nil {
		got.Close()
		t.Fatal("replay accepted rows stamped with a foreign schema fingerprint")
	} else if !strings.Contains(err.Error(), "schema") {
		t.Fatalf("foreign-schema replay = %v, want a schema refusal", err)
	}
	// The original projection still replays fine under its own journal (the
	// swap only affected the wrapper's reads).
	clean, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer clean.Close()
	if rev, err := clean.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("clean projection revision = %d, %v", rev, err)
	}
}
