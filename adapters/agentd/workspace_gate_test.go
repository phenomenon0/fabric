//go:build linux

package agentd

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/phenomenon0/fabric/object"
)

type boundedReadProbe struct {
	r     io.Reader
	max   int
	reads int
}

func (r *boundedReadProbe) Read(p []byte) (int, error) {
	if len(p) > r.max {
		return 0, errors.New("reader received an unbounded buffer")
	}
	r.reads++
	return r.r.Read(p)
}

func TestTaskWorkspaceRootsAreStableAndIsolated(t *testing.T) {
	base := t.TempDir()
	aRoot, err := taskWorkspaceRoot(base, "task-a")
	if err != nil {
		t.Fatal(err)
	}
	aAgain, err := taskWorkspaceRoot(base, "task-a")
	if err != nil || aAgain != aRoot {
		t.Fatalf("task root is not deterministic: %q, %q, %v", aRoot, aAgain, err)
	}
	bRoot, err := taskWorkspaceRoot(base, "task-b")
	if err != nil || bRoot == aRoot {
		t.Fatalf("task roots collide: %q, %q, %v", aRoot, bRoot, err)
	}
	a, err := openSecureWorkspace(aRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	b, err := openSecureWorkspace(bRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	if err := a.writeAtomic("result.txt", []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(bRoot, "result.txt")); !os.IsNotExist(err) {
		t.Fatalf("task B observed task A's file: %v", err)
	}
}

func TestWorkspaceGateRejectsSymlinkSwapAndReconcilesDeletedFiles(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "task")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	// The gate may safely refuse the swap or replace the symlink with an owned
	// directory; either outcome is acceptable. It must never follow it.
	_ = w.writeAtomic("escape/stolen.txt", []byte("no"), 0o600)
	if _, err := os.Stat(filepath.Join(outside, "stolen.txt")); !os.IsNotExist(err) {
		t.Fatalf("symlink swap escaped workspace: %v", err)
	}
	if err := w.writeAtomic("keep.txt", []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := w.writeAtomic("stale.txt", []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	keep := []byte("keep")
	if err := w.reconcile(map[string]manifestFile{
		"keep.txt": {Addr: object.Address(keep), Mode: 0o600, Size: uint64(len(keep))},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("stale file survived exact reconciliation: %v", err)
	}
}

func TestWorkspaceGateConcurrentSymlinkSwapCannotEscape(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "swap-task")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	outside := t.TempDir()
	swap := filepath.Join(root, "swap")
	if err := os.Mkdir(swap, 0o700); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = os.RemoveAll(swap)
			_ = os.Symlink(outside, swap)
			_ = os.Remove(swap)
			_ = os.Mkdir(swap, 0o700)
		}
	}()
	for i := 0; i < 100; i++ {
		// ELOOP/ENOENT is an expected safe refusal while the attacker wins a
		// swap. A successful write goes through an already-open safe parent fd.
		_ = w.writeAtomic("swap/file.txt", []byte("contained"), 0o600)
	}
	close(stop)
	<-done
	if _, err := os.Stat(filepath.Join(outside, "file.txt")); !os.IsNotExist(err) {
		t.Fatalf("concurrent symlink swap wrote outside root: %v", err)
	}
}

func TestWorkspaceGateConcurrentRunsStaySeparate(t *testing.T) {
	base := t.TempDir()
	roots := make([]string, 2)
	for i, id := range []string{"one", "two"} {
		var err error
		roots[i], err = taskWorkspaceRoot(base, id)
		if err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range roots {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w, err := openSecureWorkspace(roots[i])
			if err == nil {
				err = w.writeAtomic("shared-name.txt", []byte{byte('0' + i)}, 0o600)
				_ = w.close()
			}
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, root := range roots {
		got, err := os.ReadFile(filepath.Join(root, "shared-name.txt"))
		if err != nil || len(got) != 1 || got[0] != byte('0'+i) {
			t.Fatalf("run %d root = %q, %v", i, got, err)
		}
	}
}

func TestWorkspaceRepeatedWalkUsesIndependentDirectoryOffsets(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "repeat-walk")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if err := w.writeAtomic("visible.txt", []byte("still-here"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		files, err := w.walk()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := files["visible.txt"]; !ok {
			t.Fatalf("walk %d lost file after a prior ReadDir", i)
		}
	}
}

func TestWorkspaceNestedWritesDoNotLeakParentDescriptors(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "fd-ownership")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	before, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 128; i++ {
		if err := w.writeAtomic("nested/value.txt", []byte("value"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	after, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	if delta := len(after) - len(before); delta > 4 {
		t.Fatalf("nested writes leaked %d file descriptors", delta)
	}
}

func TestWorkspaceWalkBoundsEmptyDirectoryTrees(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "empty-dir-bomb")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	for i := 0; i <= maxWorkspaceEntries; i++ {
		if err := os.Mkdir(filepath.Join(root, "d"+string(rune(0x1000+i))), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.walk(); err == nil {
		t.Fatal("empty-directory entry bomb was accepted")
	}
}

func TestWorkspaceWalkBoundsDirectoryDepth(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "deep-tree")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	deep := root
	for i := 0; i <= maxWorkspaceDepth; i++ {
		deep = filepath.Join(deep, "d")
	}
	if err := os.MkdirAll(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := w.walk(); err == nil {
		t.Fatal("over-deep empty directory tree was accepted")
	}
}

func TestWorkspaceWalkRejectsOversizedFileWithoutReadingIt(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "oversized")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	path := filepath.Join(root, "sparse.bin")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(int64(maxWorkspaceFileBytes + 1)); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.walk(); err == nil {
		t.Fatal("oversized sparse workspace file was accepted")
	}
}

func TestWorkspaceMaterializationStreamsAndVerifies(t *testing.T) {
	root, err := taskWorkspaceRoot(t.TempDir(), "stream")
	if err != nil {
		t.Fatal(err)
	}
	w, err := openSecureWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	payload := bytes.Repeat([]byte("bounded-stream-"), 8192)
	probe := &boundedReadProbe{r: bytes.NewReader(payload), max: 64 << 10}
	if err := w.writeAtomicFrom("large.bin", probe, uint64(len(payload)), 0o600, object.Address(payload)); err != nil {
		t.Fatal(err)
	}
	if probe.reads < 2 {
		t.Fatalf("stream consumed in %d read(s), want incremental reads", probe.reads)
	}
	got, err := os.ReadFile(filepath.Join(root, "large.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("materialized payload mismatch: bytes=%d err=%v", len(got), err)
	}
	if err := w.writeAtomicFrom("bad.bin", bytes.NewReader(append(payload, 'x')), uint64(len(payload)), 0o600, object.Address(payload)); err == nil {
		t.Fatal("reader longer than manifest size was accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "bad.bin")); !os.IsNotExist(err) {
		t.Fatalf("invalid materialization became visible: %v", err)
	}
}

func TestManifestBudgetsAreCheckedAsASet(t *testing.T) {
	addr := object.Address(nil)
	tooMany := make(map[string]manifestFile, maxWorkspaceFiles+1)
	for i := 0; i <= maxWorkspaceFiles; i++ {
		tooMany[filepath.ToSlash(filepath.Join("files", string(rune(0x1000+i))))] = manifestFile{Addr: addr}
	}
	if err := validateManifest(workspaceManifest{Version: 1, RunID: "run", Files: tooMany}, "run"); err == nil {
		t.Fatal("manifest file-count limit was not enforced")
	}
	tooLarge := map[string]manifestFile{}
	for i := 0; i < 5; i++ {
		tooLarge[string(rune('a'+i))] = manifestFile{Addr: addr, Size: maxWorkspaceFileBytes}
	}
	if err := validateManifest(workspaceManifest{Version: 1, RunID: "run", Files: tooLarge}, "run"); err == nil {
		t.Fatal("manifest aggregate byte limit was not enforced")
	}
}
