package store

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpenEscapesQuestionMarksInDatabasePath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fabric?_pragma=journal_mode(TRUNCATE)&mode=memory.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open path with URI punctuation: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("escaped path was not created at %q: %v", path, err)
	}
}

// TestOpenAcceptsARelativePath covers the default, not an edge case: fabricd
// and the CLI both default -db to "fabric.db". The escaping above is what a
// path with URI punctuation needs; this is what every ordinary path needs, and
// the two are one line apart in dsn.
func TestOpenAcceptsARelativePath(t *testing.T) {
	t.Chdir(t.TempDir())
	s, err := Open("fabric.db")
	if err != nil {
		t.Fatalf("open relative path: %v", err)
	}
	defer s.Close()
	if _, err := os.Stat("fabric.db"); err != nil {
		t.Fatalf("relative path was not created: %v", err)
	}
}

func TestMemoryDSNRetainsSQLiteNamedMemorySpelling(t *testing.T) {
	got := dsn(":memory:", false)
	if len(got) < len("file::memory:") || got[:len("file::memory:")] != "file::memory:" {
		t.Fatalf("memory dsn = %q, want file::memory: prefix", got)
	}
}

// TestAReadOnlyHandleAnswersButCannotWrite is the guard cmd/fabric leans on.
// It reads the coordinator's ledger file directly, because going through
// fabricd to ask a question would make asking contend for leadership — and for
// a long time the same handle let it write behind the leader's back, which
// §13.1 rule 3 says the file must never be. Nothing in the type system tells a
// read from a write here; the driver does, and only if the handle is ro.
//
// The read half matters as much as the refusal: a handle that refused
// everything would pass the first assert and be useless.
func TestAReadOnlyHandleAnswersButCannotWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fabric.db")
	rw, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	defer ro.Close()

	qs, err := ro.Queues()
	if err != nil {
		t.Fatalf("a read-only handle could not read: %v", err)
	}
	if len(qs) == 0 {
		t.Fatal("a read-only handle read no queues, so the write refusal below proves nothing")
	}

	if err := ro.SetQueue(Queue{ID: qs[0].ID, Weight: 99}); err == nil {
		t.Fatal("a write through the read-only handle succeeded: the CLI can still edit the ledger " +
			"the coordinator leads, and the next one added will do it silently")
	}
}

// TestOpenReadOnlyRefusesToInventALedger is the other half. Creating on read
// would turn a mistyped -db into a database that exists, is empty, and answers
// every question with "nothing" — an operator reading "no tasks are blocked"
// off the wrong file has been told something false, not something unhelpful.
func TestOpenReadOnlyRefusesToInventALedger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nope.db")
	if s, err := OpenReadOnly(path); err == nil {
		s.Close()
		t.Fatal("read-only open of a missing ledger succeeded")
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("read-only open created the file it was asked to read")
	}
}
