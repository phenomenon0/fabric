package fabric_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// testStorePath returns a store file path whose directory the test owns and
// removes with a retry-tolerant cleanup.
//
// Root cause of the intermittent "TempDir RemoveAll cleanup: unlinkat …
// directory not empty" flake (TestCancelEndsAwaitWithACodeAndStatusKeepsIt and
// the other Await/store tests, seen in combined ./... runs): SQLite WAL reader
// threads can still recreate the fabric.db-wal / fabric.db-shm sidecars
// (O_RDWR|O_CREAT) while a goroutine that finished a store read just after
// Fabric.Close is drained. The store pool does not wait for an in-use read
// connection, so a strace of the test shows sidecar recreation interleaving
// with os.RemoveAll; when a sidecar lands between RemoveAll's directory
// listing and its final unlink, cleanup fails with ENOTEMPTY. t.TempDir's own
// removal has no retry, so the race surfaces as a test error. This helper
// removes the store directory itself and, on ENOTEMPTY, waits a short grace
// window for the late writer to finish and retries — the connection that is
// draining always completes within milliseconds.
func testStorePath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fabric-store-"+sanitizeTestName(t.Name())+"-")
	if err != nil {
		t.Fatalf("fabric test store dir: %v", err)
	}
	t.Cleanup(func() { removeTestStoreDir(dir) })
	return filepath.Join(dir, "fabric.db")
}

func sanitizeTestName(name string) string {
	var b strings.Builder
	for _, r := range name {
		if r == '/' || r == '\\' || r == ' ' || r == '(' || r == ')' || r == ':' {
			b.WriteByte('_')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// removeTestStoreDir retries RemoveAll while a draining store connection is
// still recreating a WAL sidecar (ENOTEMPTY), then stops. If the grace
// window is exhausted the last error is printed (W13-04): a genuine leak
// must never leave a directory behind with the test silently green.
func removeTestStoreDir(dir string) {
	var last error
	for i := 0; i < 200; i++ {
		if err := os.RemoveAll(dir); err == nil {
			return
		} else if !errors.Is(err, syscall.ENOTEMPTY) {
			fmt.Fprintf(os.Stderr, "fabric test store cleanup: %v (dir %s)\n", err, dir)
			return
		} else {
			last = err
		}
		time.Sleep(5 * time.Millisecond)
	}
	fmt.Fprintf(os.Stderr, "fabric test store cleanup: gave up after retries: %v (dir %s)\n", last, dir)
}
