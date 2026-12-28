package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

// stageLedger stages a local ledger with a part size small enough that the
// snapshot spans many parts, then returns the engine and stage id.
func stageLedger(t *testing.T, e *CheckpointEngine, src *Store) (string, ImportManifest) {
	t.Helper()
	stage, m, err := e.StageImport(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Parts) < 2 {
		t.Skipf("fixture staged into %d part(s); staged-genesis coverage needs 2+", len(m.Parts))
	}
	return stage, m
}

// TestStagedGenesisOversizedImportCompletes proves the journal.go genesis path
// can source its row image from the operator-staged, verified parts (the
// staged path changes the image's provenance and upload atomicity — it does
// not change the record's size or peak-memory envelope) and that the resulting
// protected projection carries exactly the staged state. The genesis record
// stays a single self-contained record, so replay on a replacement host still
// works from the journal alone.
func TestStagedGenesisOversizedImportCompletes(t *testing.T) {
	cas := newCAS()
	src := localLedger(t, cas)
	wantDigest, err := src.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 96, nil)
	stage, m := stageLedger(t, e, src)

	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	headBefore, _ := l.Head(t.Context())
	imported, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "genesis.db"), JournalConfig{
		Log: l, Term: 1, Import: true, VerifyArtifacts: cas.verify,
		StagedGenesis: &StagedGenesisSource{Dir: e.dir, StageID: stage},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer imported.Close()
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence+1 {
		t.Fatalf("staged genesis appended %d records, want exactly one (barrier %d -> %d)", headAfter.Sequence-headBefore.Sequence, headBefore.Sequence, headAfter.Sequence)
	}
	d, err := imported.Durability()
	if err != nil {
		t.Fatal(err)
	}
	if d.AppliedSequence != headAfter.Sequence {
		t.Fatalf("imported projection applied %d, want journal head %d", d.AppliedSequence, headAfter.Sequence)
	}
	gotDigest, err := imported.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("staged genesis state diverged from the staged ledger\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	// The genesis record itself is self-contained: a fresh full replay over the
	// same journal reproduces the identical state (the parts are not needed).
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "replay.db"), JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	replayDigest, err := full.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if replayDigest != wantDigest {
		t.Fatalf("self-contained genesis diverged on fresh replay: %s vs %s", replayDigest, wantDigest)
	}
	_ = m
}

// TestStagedGenesisPartialOrCorruptNeverCommits proves the opt-in staged path
// fails closed before any journal append when the stage is incomplete or
// corrupt: a partial upload is never a committed import.
func TestStagedGenesisPartialOrCorruptNeverCommits(t *testing.T) {
	cas := newCAS()
	src := localLedger(t, cas)
	e := newCkEngine(t, 96, nil)

	// Missing part: genesis must refuse and leave the journal untouched.
	stage1, m1 := stageLedger(t, e, src)
	stageDir1 := filepath.Join(e.dir, importsDirName, stage1)
	if err := os.Remove(filepath.Join(stageDir1, m1.Parts[0].Name)); err != nil {
		t.Fatal(err)
	}
	l1 := transitionlog.NewMemory()
	startJournalTerm(t, l1, 1)
	if got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "partial.db"), JournalConfig{
		Log: l1, Term: 1, Import: true, VerifyArtifacts: cas.verify,
		StagedGenesis: &StagedGenesisSource{Dir: e.dir, StageID: stage1},
	}); err == nil {
		got.Close()
		t.Fatal("genesis committed from a partial stage")
	} else if !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("partial-stage genesis = %v, want ErrImportIncomplete", err)
	}
	if h, _ := l1.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("partial-stage genesis advanced the journal to %d", h.Sequence)
	}

	// Corrupt part bytes: also refused, before any journal append.
	stage2, m2 := stageLedger(t, e, src)
	partPath := filepath.Join(e.dir, importsDirName, stage2, m2.Parts[0].Name)
	data, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatal(err)
	}
	data[1] ^= 0xff
	if err := os.WriteFile(partPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	l2 := transitionlog.NewMemory()
	startJournalTerm(t, l2, 1)
	if got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "corrupt.db"), JournalConfig{
		Log: l2, Term: 1, Import: true, VerifyArtifacts: cas.verify,
		StagedGenesis: &StagedGenesisSource{Dir: e.dir, StageID: stage2},
	}); err == nil {
		got.Close()
		t.Fatal("genesis committed from a corrupt stage")
	} else if !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("corrupt-stage genesis = %v, want ErrCheckpointCorrupt", err)
	}
	if h, _ := l2.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("corrupt-stage genesis advanced the journal to %d", h.Sequence)
	}
}

// TestStagedGenesisFinalizedImageIsRecoverableByEngine closes the loop the
// integrator asked for: FinalizeImport produces the plain ledger image, that
// image imports as genesis on an empty journal through the existing (small
// import) path, and the resulting protected projection can be checkpointed and
// recovered onto a fresh database with RecoverToStore — byte-identical state.
func TestStagedGenesisFinalizedImageIsRecoverableByEngine(t *testing.T) {
	cas := newCAS()
	src := localLedger(t, cas)
	wantDigest, err := src.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 96, nil)
	stage, _ := stageLedger(t, e, src)
	plainPath := filepath.Join(t.TempDir(), "plain.db")
	if _, err := e.FinalizeImport(t.Context(), stage, plainPath); err != nil {
		t.Fatal(err)
	}
	// The finalized image is a plain (unprotected) ledger with identical rows.
	plain, err := Open(plainPath)
	if err != nil {
		t.Fatal(err)
	}
	plainDigest, err := plain.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if plainDigest != wantDigest {
		t.Fatalf("finalized plain ledger diverged from the staged ledger")
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}

	// Import the plain ledger as genesis on an empty journal (existing path).
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	projection, err := OpenJournal(t.Context(), plainPath, JournalConfig{Log: l, Term: 1, Import: true, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	projDigest, err := projection.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if projDigest != wantDigest {
		t.Fatalf("genesis of the finalized image diverged from the ledger")
	}
	// Checkpoint the protected projection and recover it onto a fresh DB.
	if _, err := e.Build(t.Context(), projection, l); err != nil {
		t.Fatal(err)
	}
	if err := projection.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "recovered.db"), JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	recDigest, err := recovered.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if recDigest != wantDigest {
		t.Fatalf("RecoverToStore after finalized-image genesis diverged\nwant=%s\ngot =%s", wantDigest, recDigest)
	}
}
