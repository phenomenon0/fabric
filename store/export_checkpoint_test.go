package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

func TestTapeRetentionWaitsForDurableExportCursor(t *testing.T) {
	s := open(t)
	if err := s.EnableTapeRetention(); err != nil {
		t.Fatal(err)
	}
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "worker", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(t0, id, epoch, "worker", []byte("result"), "", nil); err != nil {
		t.Fatal(err)
	}
	prune := func(wantRemoved bool) {
		t.Helper()
		n, err := s.PruneEvents(t0.Add(time.Hour))
		if err != nil || (n > 0) != wantRemoved {
			t.Fatalf("prune=%d err=%v want removed=%v", n, err, wantRemoved)
		}
	}
	prune(false)
	if err := s.SaveTapeCursor(ExportCursor{FinalizedMS: t0.UnixMilli(), TaskID: id}); err != nil {
		t.Fatal(err)
	}
	// Keep the boundary timestamp: another task with the same timestamp might
	// not have been exported yet. Advancing past it makes this batch prunable.
	prune(false)
	if err := s.SaveTapeCursor(ExportCursor{FinalizedMS: t0.Add(time.Millisecond).UnixMilli(), TaskID: "next"}); err != nil {
		t.Fatal(err)
	}
	prune(true)
}

func TestTapeCursorSurvivesJournalRecoveryAndCannotRegress(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "source.db"), JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnableTapeRetention(); err != nil {
		t.Fatal(err)
	}
	want := ExportCursor{FinalizedMS: 123, TaskID: "b"}
	if err := s.SaveTapeCursor(want); err != nil {
		t.Fatal(err)
	}
	for _, old := range []ExportCursor{{FinalizedMS: 122, TaskID: "z"}, {FinalizedMS: 123, TaskID: "a"}} {
		if err := s.SaveTapeCursor(old); err == nil {
			t.Fatal("regressing cursor accepted")
		}
	}
	s.Close()
	startJournalTerm(t, l, 2)
	s, err = OpenJournal(t.Context(), filepath.Join(t.TempDir(), "recovered.db"), JournalConfig{Log: l, Term: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.TapeCursor()
	if err != nil || got != want {
		t.Fatalf("cursor=%+v err=%v", got, err)
	}
	var required string
	if err := s.r.QueryRow(`SELECT value FROM schema_meta WHERE key_name='tape.required'`).Scan(&required); err != nil || required != "1" {
		t.Fatalf("retention guard=%q err=%v", required, err)
	}
}
