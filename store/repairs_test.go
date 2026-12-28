package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// The tests in this file cover the Wave-2 adversarial-review repairs:
// FNDW2-03 (Trim journal awareness + corrupt-set semantics), FNDW2-04 (staged
// genesis schema gate), FNDW2-02 (honest trimmed-journal read semantics at the
// store boundary), FNDW2-09 (engine concurrency controls).

// --- FNDW2-03: Trim keeps the checkpoint the journal can still reproduce ---

func TestTrimKeepsJournalValidFallbackOverNewerContentValid(t *testing.T) {
	// Two checkpoints in one engine root from two different journal
	// generations: an older one the current journal (L1) can recover from, and
	// a newer, content-valid one that belongs to a different journal (L2) and
	// that Recover would reject. Trim(keep=1) must retain the journal-valid
	// fallback, not the newer content-valid one.
	l1 := transitionlog.NewMemory()
	startJournalTerm(t, l1, 1)
	s1, _ := openJournalAt(t, l1, 1, true, nil)
	if _, _, err := s1.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("a"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	oldManifest, err := e.Build(t.Context(), s1, l1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	l2 := transitionlog.NewMemory()
	startJournalTerm(t, l2, 1)
	s2, _ := openJournalAt(t, l2, 1, true, nil)
	for i := 0; i < 3; i++ {
		if _, _, err := s2.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("b"), Idempotent: true}); err != nil {
			t.Fatal(err)
		}
	}
	newManifest, err := e.Build(t.Context(), s2, l2)
	if err != nil {
		t.Fatal(err)
	}
	if newManifest.AppliedSeq <= oldManifest.AppliedSeq {
		t.Fatalf("setup: newer checkpoint %d not beyond older %d", newManifest.AppliedSeq, oldManifest.AppliedSeq)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	// Recover against L1 uses the older journal-valid checkpoint.
	used, err := e.Recover(t.Context(), l1, filepath.Join(t.TempDir(), "rec.db"))
	if err != nil {
		t.Fatal(err)
	}
	if used.AppliedSeq != oldManifest.AppliedSeq {
		t.Fatalf("recover used %d, want the journal-valid %d", used.AppliedSeq, oldManifest.AppliedSeq)
	}
	// Trim against L1 must not delete that fallback to keep the newer
	// content-valid (journal-invalid) checkpoint.
	removed, err := e.Trim(t.Context(), l1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("Trim removed %d dirs, want exactly the journal-invalid newer checkpoint", removed)
	}
	list, err := e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].AppliedSeq != oldManifest.AppliedSeq {
		t.Fatalf("after Trim the root holds %+v, want only the journal-valid fallback at %d", list, oldManifest.AppliedSeq)
	}
	used, err = e.Recover(t.Context(), l1, filepath.Join(t.TempDir(), "rec2.db"))
	if err != nil {
		t.Fatal(err)
	}
	if used.AppliedSeq != oldManifest.AppliedSeq {
		t.Fatalf("recovery after Trim used %d, want the retained fallback %d", used.AppliedSeq, oldManifest.AppliedSeq)
	}
}

// TestBitRottedManifestIsNotAnInterruptedUpload proves a committed checkpoint
// whose manifest.json no longer parses is never treated as an empty or
// interrupted root: Recover fails closed (not ErrNoCheckpoint) and Trim
// removes the garbage only while a usable checkpoint remains.
func TestBitRottedManifestIsNotAnInterruptedUpload(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if list, _ := e.List(); len(list) != 1 {
		t.Fatal("setup: want one usable checkpoint")
	}
	dir := filepath.Join(e.dir, checkpointDirPrefix+"bitrot")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A committed manifest that bit-rotted: manifest.json exists but is not
	// parseable, while its parts are still on disk.
	if err := os.WriteFile(filepath.Join(dir, checkpointManifest), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "part-000001.json"), []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	// With one usable checkpoint plus one bit-rotted one, Trim removes the
	// bit-rotted garbage (Recover would skip it) and keeps the usable one.
	removed, err := e.Trim(t.Context(), l, 1)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("Trim removed %d, want the bit-rotted garbage (usable checkpoint retained)", removed)
	}
	list, _ := e.List()
	if len(list) != 1 {
		t.Fatalf("Trim removed the usable checkpoint too: %d remain", len(list))
	}
}

// TestBitRottedManifestAsSoleRetainedEvidenceKeptForInspection proves that
// when a bit-rotted manifest is the only retained evidence, Recover fails
// closed (it is never reported as ErrNoCheckpoint) and Trim refuses to GC it:
// an all-corrupt set is not an empty root.
func TestBitRottedManifestAsSoleRetainedEvidenceKeptForInspection(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	e := newCkEngine(t, 0, nil)
	dir := filepath.Join(e.dir, checkpointDirPrefix+"solerot")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, checkpointManifest), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "part-000001.json"), []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "never.db"))
	if !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("sole bit-rotted checkpoint recover = %v, want ErrCheckpointCorrupt", err)
	}
	if errors.Is(err, ErrNoCheckpoint) {
		t.Fatal("bit-rotted sole checkpoint reported as ErrNoCheckpoint")
	}
	if _, err := e.Trim(t.Context(), l, 1); !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("Trim over sole bit-rotted checkpoint = %v, want ErrCheckpointCorrupt", err)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointManifest)); err != nil {
		t.Fatal("Trim GC'd the only retained checkpoint evidence")
	}
}

func TestRecoverEmptyOrNeverCommittedRootFallsThrough(t *testing.T) {
	// Brand-new root: ErrNoCheckpoint (the caller may fall through to a full
	// genesis replay).
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "never.db")); !errors.Is(err, ErrNoCheckpoint) {
		t.Fatalf("empty-root recover = %v, want ErrNoCheckpoint", err)
	}
	// A root holding only interrupted (never committed) uploads is equally
	// "never built" — full replay is safe.
	interrupted := filepath.Join(e.dir, checkpointDirPrefix+"interrupted")
	if err := os.MkdirAll(interrupted, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(interrupted, "part-000001.json"), []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "never2.db")); !errors.Is(err, ErrNoCheckpoint) {
		t.Fatalf("interrupted-only root recover = %v, want ErrNoCheckpoint", err)
	}
	// Trim of pure garbage sweeps it without error.
	if removed, err := e.Trim(t.Context(), l, 1); err != nil || removed != 1 {
		t.Fatalf("Trim of interrupted-only root = %d, %v; want sweep of 1", removed, err)
	}
}

// TestAllCorruptRetainedSetFailsClosed pins that a content-corrupt retained
// set is reported as corrupt (never ErrNoCheckpoint), so a caller cannot fall
// through to a full replay when retained checkpoints exist but are broken.
func TestAllCorruptRetainedSetFailsClosed(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	cands, err := e.committed()
	if err != nil {
		t.Fatal(err)
	}
	partPath := filepath.Join(cands[0].dir, cands[0].m.Parts[0].Name)
	data, _ := os.ReadFile(partPath)
	data[len(data)/2] ^= 0xff
	_ = os.WriteFile(partPath, data, 0o600)
	if _, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "never.db")); !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("all-corrupt recover = %v, want ErrCheckpointCorrupt", err)
	}
	if errors.Is(err, ErrNoCheckpoint) {
		t.Fatal("all-corrupt retained set reported as ErrNoCheckpoint")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// --- FNDW2-04: staged genesis schema gate ---

// TestStagedGenesisRefusesNonCanonicalSchemaBeforeAppend covers foreign,
// absent and future-revision staged images: each is refused before the genesis
// record appends (journal head stays at the barrier).
func TestStagedGenesisRefusesNonCanonicalSchemaBeforeAppend(t *testing.T) {
	cas := newCAS()
	foreignPath := filepath.Join(t.TempDir(), "foreign-ledger.db")
	foreign, err := Open(foreignPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := foreign.SetQueue(Queue{ID: "foreign", Weight: 2}); err != nil {
		t.Fatal(err)
	}
	// A non-canonical source schema (extra index) that StageImport snapshots
	// but the staged-genesis gate must refuse.
	if _, err := foreign.w.Exec(`CREATE INDEX foreign_history ON tasks(updated_at)`); err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	stageForeign, mForeign, err := e.StageImport(t.Context(), foreign)
	if err != nil {
		t.Fatal(err)
	}
	if mForeign.SchemaHash == "" {
		t.Fatal("setup: staged image should carry a (non-canonical) schema hash")
	}
	if err := foreign.Close(); err != nil {
		t.Fatal(err)
	}
	openStagedGenesis := func(stageDir, stageID string) error {
		t.Helper()
		l := transitionlog.NewMemory()
		startJournalTerm(t, l, 1)
		got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "genesis.db"), JournalConfig{
			Log: l, Term: 1, Import: true, VerifyArtifacts: cas.verify,
			StagedGenesis: &StagedGenesisSource{Dir: stageDir, StageID: stageID},
		})
		if got != nil {
			got.Close()
		}
		if err != nil {
			if h, _ := l.Head(t.Context()); h.Sequence != 1 {
				t.Fatalf("refused staged genesis still advanced the journal to %d", h.Sequence)
			}
		}
		return err
	}
	// Foreign (non-canonical) schema.
	if err := openStagedGenesis(e.dir, stageForeign); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatalf("foreign-schema staged genesis = %v, want ErrCheckpointConflict", err)
	}
	// Absent schema fingerprint in the staged manifest.
	stagePath := filepath.Join(e.dir, importsDirName, stageForeign)
	pending, err := os.ReadFile(filepath.Join(stagePath, importPendingName))
	if err != nil {
		t.Fatal(err)
	}
	var manifest ImportManifest
	if err := json.Unmarshal(pending, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.SchemaHash = ""
	stripped, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stagePath, importPendingName), stripped, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := openStagedGenesis(e.dir, stageForeign); !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("schema-less staged genesis = %v, want ErrImportIncomplete", err)
	}
	// Future schema revision stamped inside the staged image.
	futurePath := filepath.Join(t.TempDir(), "future-ledger.db")
	future, err := Open(futurePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.w.Exec(`UPDATE schema_meta SET value='9' WHERE key_name='schema.revision'`); err != nil {
		t.Fatal(err)
	}
	stageFuture, _, err := e.StageImport(t.Context(), future)
	if err != nil {
		t.Fatal(err)
	}
	if err := future.Close(); err != nil {
		t.Fatal(err)
	}
	if err := openStagedGenesis(e.dir, stageFuture); !errors.Is(err, ErrSchemaRevisionAhead) {
		t.Fatalf("future-revision staged genesis = %v, want ErrSchemaRevisionAhead", err)
	}
}

// --- FNDW2-02: honest trimmed-journal semantics at the store boundary ---

// trimmedLog simulates a NATS journal whose prefix 1..first-1 was trimmed: the
// head is unchanged, exact reads before the retained prefix return
// ErrJournalTrimmed, and reads from 0 return only retained entries.
type trimmedLog struct {
	transitionlog.Log
	first uint64
}

func (l trimmedLog) Head(ctx context.Context) (transitionlog.Head, error) {
	return l.Log.Head(ctx)
}

func (l trimmedLog) Read(ctx context.Context, from uint64, limit int) ([]transitionlog.Entry, error) {
	if from != 0 && from < l.first {
		return nil, fmt.Errorf("%w: retained from %d", transitionlog.ErrJournalTrimmed, l.first)
	}
	entries, err := l.Log.Read(ctx, from, limit)
	out := entries[:0]
	for _, e := range entries {
		if e.Receipt.Sequence >= l.first {
			out = append(out, e)
		}
	}
	return out, err
}

// TestEnableJournalOnTrimmedJournalFailsClosed proves no store open — fresh or
// existing — can silently skip the trimmed prefix: the origin-barrier read
// surfaces ErrJournalTrimmed and the open fails closed.
func TestEnableJournalOnTrimmedJournalFailsClosed(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	if _, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("x"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	trimmed := trimmedLog{Log: l, first: 3}
	got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "trimmed.db"), JournalConfig{Log: trimmed, Term: 1})
	if got != nil {
		got.Close()
	}
	if !errors.Is(err, transitionlog.ErrJournalTrimmed) {
		t.Fatalf("open on a trimmed journal = %v, want ErrJournalTrimmed (fail closed, no silent skip)", err)
	}
	if !strings.Contains(err.Error(), "retained") {
		t.Fatalf("trimmed-journal error %q lacks a clear retained-prefix message", err)
	}
}

// --- FNDW2-09: engine concurrency controls ---

// TestEngineConcurrentBuildTrimRecoverIsSafe drives Build/Trim/Recover on one
// engine root from several goroutines and asserts that no target is ever
// corrupted: every successful recovery opens and matches the reference state,
// and two racing recoveries onto the SAME target produce exactly one winner
// (never an overwrite).
func TestEngineConcurrentBuildTrimRecoverIsSafe(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s, cas)
	wantDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 4096, nil)
	// Seed one checkpoint so no concurrent Recover can ever observe the root
	// before the first Build lands (Trim keeps at least one usable checkpoint,
	// so the root never empties again).
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				switch (w + i) % 3 {
				case 0:
					if _, err := e.Build(t.Context(), s, l); err != nil {
						errs <- err
						return
					}
				case 1:
					if _, err := e.Trim(t.Context(), l, 2); err != nil {
						errs <- err
						return
					}
				case 2:
					target := filepath.Join(base, fmt.Sprintf("rec-%d-%d.db", w, i))
					if _, err := e.Recover(t.Context(), l, target); err != nil {
						if errors.Is(err, ErrNoCheckpoint) {
							continue // benign: root momentarily empty before a Build lands
						}
						errs <- err
						return
					}
					got, err := OpenJournal(t.Context(), target, JournalConfig{Log: l, Term: 1})
					if err != nil {
						errs <- err
						return
					}
					digest, err := got.StateDigest(t.Context())
					got.Close()
					if err != nil {
						errs <- err
						return
					}
					if digest != wantDigest {
						errs <- errors.New("recovered target state diverged from the reference")
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Two recoveries racing onto the SAME target: exactly one wins, the other
	// fails closed with ErrCheckpointTargetExists — never an overwrite.
	target := filepath.Join(t.TempDir(), "shared.db")
	var firstErr, secondErr error
	var wg2 sync.WaitGroup
	wg2.Add(2)
	go func() { defer wg2.Done(); _, firstErr = e.Recover(t.Context(), l, target) }()
	go func() { defer wg2.Done(); _, secondErr = e.Recover(t.Context(), l, target) }()
	wg2.Wait()
	okCount := 0
	for _, err := range []error{firstErr, secondErr} {
		if err == nil {
			okCount++
			continue
		}
		if !errors.Is(err, ErrCheckpointTargetExists) {
			t.Fatalf("racing recover error = %v, want ErrCheckpointTargetExists for the loser", err)
		}
	}
	if okCount != 1 {
		t.Fatalf("racing recoveries: %d winners, want exactly one", okCount)
	}
	// The winner's target opens and matches.
	got, err := OpenJournal(t.Context(), target, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	digest, err := got.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if digest != wantDigest {
		t.Fatal("winning recovery target state corrupted")
	}
}

// --- FNDW3-03: concurrent RecordSchemaAdvance serialization ---

// TestRecordSchemaAdvanceConcurrentExactlyOneWins races two or more advances
// against a projection whose recorded revision is 0 (pre-adoption). The
// from-check and the write happen inside the journal-serialized transaction,
// so exactly one advance records and the losers refuse with
// ErrSchemaAdvanceRefused — history is never double-recorded.
func TestRecordSchemaAdvanceConcurrentExactlyOneWins(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A recorded revision of 0 models a projection that adoption has not
	// reached yet (row present, so EnableJournal's absent-row adopt-on-open
	// does not fire) — the state RecordSchemaAdvance's from==current guard
	// protects.
	rawExec(t, path, `UPDATE schema_meta SET value='0' WHERE key_name='schema.revision'`)
	legacy, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if rev, _ := legacy.SchemaRevision(); rev != 0 {
		t.Fatalf("setup: revision = %d, want 0", rev)
	}
	headBefore, _ := l.Head(t.Context())
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := legacy.RecordSchemaAdvance(0, CurrentSchemaRevision); err != nil && !errors.Is(err, ErrSchemaAdvanceRefused) {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence+1 {
		t.Fatalf("concurrent advances appended %d records, want exactly one", headAfter.Sequence-headBefore.Sequence)
	}
	history, err := legacy.SchemaAdvanceHistory()
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].From != 0 || history[0].To != CurrentSchemaRevision {
		t.Fatalf("concurrent advances recorded history = %+v, want exactly one 0->%d record", history, CurrentSchemaRevision)
	}
	if rev, _ := legacy.SchemaRevision(); rev != CurrentSchemaRevision {
		t.Fatalf("revision after concurrent advances = %d, want %d", rev, CurrentSchemaRevision)
	}
}

// --- FNDW3-04: List/committed under the engine lock ---

// TestEngineListConcurrentWithBuildAndTrim exercises the read surface while
// Build and Trim mutate the root: List/committed now hold the engine lock, so
// every snapshot is consistent — no torn manifests, no error mid-deletion —
// and the root stays recoverable afterwards.
func TestEngineListConcurrentWithBuildAndTrim(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s, cas)
	e := newCkEngine(t, 4096, nil)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			switch w % 3 {
			case 0:
				for i := 0; i < 8; i++ {
					if _, err := e.Build(t.Context(), s, l); err != nil {
						errs <- err
						return
					}
				}
			case 1:
				for i := 0; i < 8; i++ {
					if _, err := e.Trim(t.Context(), l, 2); err != nil {
						errs <- err
						return
					}
				}
			case 2:
				for i := 0; i < 40; i++ {
					list, err := e.List()
					if err != nil {
						errs <- err
						return
					}
					for _, m := range list {
						if m.AppliedSeq == 0 || m.ContentHash == "" || len(m.Parts) == 0 {
							errs <- fmt.Errorf("List returned an inconsistent manifest: %+v", m)
							return
						}
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// The root stays recoverable after the churn.
	list, err := e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) < 1 {
		t.Fatal("churn left no committed checkpoint")
	}
	if _, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "final.db")); err != nil {
		t.Fatalf("root unrecoverable after concurrent List/Build/Trim: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// --- FNDW3-05: Trim requires the authoritative journal ---

// TestTrimRequiresJournal pins that retention without journal context is
// refused: the FNDW2-03 hazard (content-only retention deleting the
// journal-valid fallback) must not be reachable through a nil log.
func TestTrimRequiresJournal(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	interrupted := filepath.Join(e.dir, checkpointDirPrefix+"interrupted")
	if err := os.MkdirAll(interrupted, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(interrupted, "part-000001.json"), []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if removed, err := e.Trim(t.Context(), nil, 1); err == nil || removed != 0 {
		t.Fatalf("Trim(nil log) = %d, %v; want a refusal that removes nothing", removed, err)
	}
	if _, err := os.Stat(interrupted); err != nil {
		t.Fatal("refused Trim still removed the interrupted directory")
	}
	if list, _ := e.List(); len(list) != 1 {
		t.Fatalf("refused Trim removed committed checkpoints: %d remain", len(list))
	}
}
