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

func TestMemoryDSNRetainsSQLiteNamedMemorySpelling(t *testing.T) {
	got := dsn(":memory:", false)
	if len(got) < len("file::memory:") || got[:len("file::memory:")] != "file::memory:" {
		t.Fatalf("memory dsn = %q, want file::memory: prefix", got)
	}
}
