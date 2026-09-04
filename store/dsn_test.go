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
