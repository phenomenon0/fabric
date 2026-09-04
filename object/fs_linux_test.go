//go:build linux

package object

import (
	"errors"
	"os"
	"testing"
)

func TestCleanupSkipsALiveLockedPut(t *testing.T) {
	s, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tmp, name, err := createTempAt(s.rootDir, "put-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = tmp.Close()
		_ = removeAt(s.rootDir, name)
	}()
	if err := cleanPutTemps(s.rootDir); err != nil {
		t.Fatal(err)
	}
	if _, err := statAtNoFollow(s.rootDir, name); err != nil {
		t.Fatalf("cleanup removed a live writer's staging file: %v", err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cleanPutTemps(s.rootDir); err != nil {
		t.Fatal(err)
	}
	if _, err := statAtNoFollow(s.rootDir, name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleanup left an unlocked staging file: %v", err)
	}
}
