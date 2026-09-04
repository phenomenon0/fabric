package replica

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/store"
)

// ledger opens a store at dir/fabric.db, submits one task, and returns the
// path and the task id. A real store rather than a hand-written file because
// what this package ships is a live WAL-mode SQLite database — the whole
// reason it uses VACUUM INTO instead of copying bytes — and a fixture with no
// WAL would not exercise that at all.
func ledger(t *testing.T, dir string) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "fabric.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	id, _, err := st.Submit(time.Now(), store.Submission{
		Queue: "batch", Capability: "probe.echo", MaxAttempts: 1, RequestFP: []byte("fp"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return path, id
}

func has(t *testing.T, path, id string) bool {
	t.Helper()
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, err = st.Get(id)
	if errors.Is(err, store.ErrNotFound) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

// The reason §13.1 rule 3 exists: a standby elected by rule 1 has its own empty
// disk, and without this it takes over a cell whose entire task history it
// cannot see — every in-flight task invisible, nothing to REAP, nothing to
// re-place. The assertion is therefore about a row, not about a byte count: the
// standby must be able to *read the leader's tasks* after takeover.
func TestATakeoverInheritsTheLeadersTasks(t *testing.T) {
	ctx := context.Background()
	b := inproc.New()
	leader := t.TempDir()
	path, id := ledger(t, leader)

	if _, err := ship(ctx, b, b, "home", path, 7, 1); err != nil {
		t.Fatalf("ship: %v", err)
	}

	// A different directory, because a standby is a different machine. Sharing
	// the path would be the shared-file topology rule 3 exists to replace.
	standby := filepath.Join(t.TempDir(), "fabric.db")
	p, err := Restore(ctx, b, b, "home", standby, nil)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if p == nil {
		t.Fatal("restore found no replica to follow")
	}
	if p.Epoch != 7 {
		t.Fatalf("restored epoch %d, shipped 7", p.Epoch)
	}
	if !has(t, standby, id) {
		t.Fatalf("task %s submitted on the leader is not in the restored ledger", id)
	}
}

// The failure mode that costs data, and it is not the failover — it is the
// restart. A coordinator that crashes and comes back on its own machine wins
// leadership again and reaches Restore with the pointer *it* wrote. If it
// restores that, it rolls its own complete ledger back to the last tick and
// loses every task accepted since. This is why the marker file exists, and a
// deploy hits this path far more often than a real takeover does.
func TestARestartDoesNotRollBackItsOwnLedger(t *testing.T) {
	ctx := context.Background()
	b := inproc.New()
	dir := t.TempDir()
	path, shipped := ledger(t, dir)

	if _, err := ship(ctx, b, b, "home", path, 7, 1); err != nil {
		t.Fatalf("ship: %v", err)
	}

	// Accepted after the snapshot: exactly the window a wrongly-taken restore
	// would erase.
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	later, _, err := st.Submit(time.Now(), store.Submission{
		Queue: "batch", Capability: "probe.echo", MaxAttempts: 1, RequestFP: []byte("fp"),
	})
	if err != nil {
		t.Fatal(err)
	}
	st.Close()

	p, err := Restore(ctx, b, b, "home", path, nil)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if p != nil {
		t.Fatalf("restored epoch %d over this node's own ledger", p.Epoch)
	}
	if !has(t, path, shipped) || !has(t, path, later) {
		t.Fatalf("restore rolled the ledger back: shipped=%v later=%v",
			has(t, path, shipped), has(t, path, later))
	}
}

// A corrupt replica must leave the node with the ledger it already had. The
// alternative — a half-written file renamed into place — is a coordinator that
// starts, leads, and serves wrong rows, which is worse than one that refuses to
// start. Restore returns the error; fabricd turns it into a non-zero exit.
func TestACorruptReplicaIsRefusedAndChangesNothing(t *testing.T) {
	ctx := context.Background()
	b := inproc.New()
	path, id := ledger(t, t.TempDir())
	if _, err := ship(ctx, b, b, "home", path, 7, 1); err != nil {
		t.Fatalf("ship: %v", err)
	}

	// Overwrite the object the pointer names, keeping the pointer's digest. A
	// truncated or replaced blob is what a half-finished upload or a stale
	// writer leaves behind.
	e, err := b.Get(ctx, Key("home"))
	if err != nil {
		t.Fatal(err)
	}
	var p Pointer
	if err := json.Unmarshal(e.Value, &p); err != nil {
		t.Fatal(err)
	}
	var wrong bytes.Buffer
	zw := gzip.NewWriter(&wrong)
	zw.Write([]byte("a perfectly valid gzip stream of the wrong bytes"))
	zw.Close()
	if err := b.PutObject(ctx, p.Object, &wrong); err != nil {
		t.Fatal(err)
	}

	standby, own := ledger(t, t.TempDir())
	if _, err := Restore(ctx, b, b, "home", standby, nil); err == nil {
		t.Fatal("restored a replica that does not match the pointer's digest")
	}
	if has(t, standby, id) {
		t.Fatal("a refused restore still replaced the ledger")
	}
	if !has(t, standby, own) {
		t.Fatal("a refused restore destroyed the ledger this node already had")
	}
	if _, err := os.Stat(standby + ".restore"); err == nil {
		t.Fatal("a refused restore left its scratch file behind")
	}
}

// A crashed coordinator leaves a -wal beside its ledger, and that WAL belongs
// to the file being replaced. Left in place, SQLite opens the restored database
// and replays a journal from a different one — which does not fail to open, it
// opens and serves rows that are not in either ledger.
func TestARestoreRemovesTheReplacedLedgersSidecars(t *testing.T) {
	ctx := context.Background()
	b := inproc.New()
	path, id := ledger(t, t.TempDir())
	if _, err := ship(ctx, b, b, "home", path, 7, 1); err != nil {
		t.Fatalf("ship: %v", err)
	}

	standby, own := ledger(t, t.TempDir())
	// What a SIGKILL leaves behind. Written by hand because a clean Close
	// checkpoints and unlinks the WAL, so the state this guards against is
	// precisely the one no orderly shutdown produces.
	for _, sfx := range []string{"-wal", "-shm"} {
		if err := os.WriteFile(standby+sfx, []byte("stale sidecar"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Restore(ctx, b, b, "home", standby, nil); err != nil {
		t.Fatalf("restore: %v", err)
	}
	for _, sfx := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(standby + sfx); err == nil {
			t.Fatalf("restore left %s from the replaced ledger in place", standby+sfx)
		}
	}
	if !has(t, standby, id) || has(t, standby, own) {
		t.Fatalf("restored ledger has the wrong rows: leader=%v own=%v",
			has(t, standby, id), has(t, standby, own))
	}
}

// A deposed leader that has not noticed yet must not keep writing the pointer:
// the new leader's standby would follow it back to a ledger from before the
// takeover. The epoch is the only ordering available — a partitioned leader's
// clock is no evidence — so a pointer at a higher epoch ends the ship loop.
func TestAShipperBelowThePointersEpochStops(t *testing.T) {
	ctx := context.Background()
	b := inproc.New()
	path, _ := ledger(t, t.TempDir())

	if _, err := ship(ctx, b, b, "home", path, 8, 1); err != nil {
		t.Fatalf("ship at 8: %v", err)
	}
	_, err := ship(ctx, b, b, "home", path, 7, 1)
	if !errors.Is(err, ErrDeposed) {
		t.Fatalf("epoch 7 shipped over epoch 8's pointer: %v", err)
	}

	// And the pointer still names epoch 8's snapshot.
	e, err := b.Get(ctx, Key("home"))
	if err != nil {
		t.Fatal(err)
	}
	var p Pointer
	if err := json.Unmarshal(e.Value, &p); err != nil {
		t.Fatal(err)
	}
	if p.Epoch != 8 {
		t.Fatalf("pointer moved to epoch %d", p.Epoch)
	}
}

// Ship's loop must survive a bus that is refusing writes: a tick that fails is
// RPO, a loop that exits is a coordinator that silently stops replicating for
// the rest of its leadership.
func TestShippingSurvivesAFailingTick(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := inproc.New()
	path, id := ledger(t, t.TempDir())

	f := &flaky{Bus: b, fail: 2}
	done := make(chan error, 1)
	go func() { done <- Ship(ctx, f, b, "home", path, 3, 5*time.Millisecond, nil) }()

	deadline := time.After(10 * time.Second)
	for {
		if _, err := b.Get(ctx, Key("home")); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("ship loop exited before it ever succeeded: %v", err)
		case <-deadline:
			t.Fatal("no pointer after 10s of ticking")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("a cancelled ship loop reported failure: %v", err)
	}

	standby := filepath.Join(t.TempDir(), "fabric.db")
	if _, err := Restore(ctx, b, b, "home", standby, nil); err != nil {
		t.Fatal(err)
	}
	if !has(t, standby, id) {
		t.Fatal("the snapshot that eventually shipped is not restorable")
	}
}

// flaky fails the first `fail` PutObject calls, standing in for a bus that is
// briefly unwritable.
type flaky struct {
	bus.Bus
	fail int
}

func (f *flaky) PutObject(ctx context.Context, name string, r io.Reader) error {
	if f.fail > 0 {
		f.fail--
		return errors.New("bus is unwritable")
	}
	return f.Bus.PutObject(ctx, name, r)
}
