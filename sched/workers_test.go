package sched_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// watchBus keeps hold of the coordinator's KV watch handler so a test can
// deliver the one event inproc has no way to produce: a key reported gone.
// bus/nats sends it on a delete or a purge of FABRIC_WORKERS.
type watchBus struct {
	*inproc.Bus
	mu sync.Mutex
	hs []func(string, []byte, bool)
}

func (b *watchBus) Watch(prefix string, h func(key string, val []byte, gone bool)) (bus.Sub, error) {
	b.mu.Lock()
	b.hs = append(b.hs, h)
	b.mu.Unlock()
	return b.Bus.Watch(prefix, h)
}

func (b *watchBus) gone(key string) {
	b.mu.Lock()
	hs := make([]func(key string, val []byte, gone bool), len(b.hs))
	copy(hs, b.hs)
	b.mu.Unlock()
	for _, h := range hs {
		h(key, nil, true)
	}
}

// TestWorkerRowsAreForgotten is §5.2's durability class C made real: adverts are
// rebuilt from heartbeats, so the table must be able to forget one. It has two
// halves because the two transports report a departure differently — a delete
// arrives as an event, a TTL expiry arrives as nothing at all — and only the
// second half is what actually happens in production, where a worker is killed
// and its FABRIC_WORKERS key quietly ages out. Without the timed prune every
// process start (each mints a new <node>.<boot> id) leaves a row behind that
// every placement cycle then loads and filters, for the life of the ledger.
func TestWorkerRowsAreForgotten(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	clk := &clock{now: t0}
	b := &watchBus{Bus: inproc.New()}
	ctx, cancel := context.WithCancel(context.Background())
	co := sched.New(sched.Config{Store: st, Bus: b, Cell: "home", Now: clk.Now, Log: quiet()})
	if err := co.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); co.Close() })

	w := worker.New(worker.Config{
		Bus: b, Cell: "home", ID: "omen/boot1", Node: "omen", BootID: "boot1",
		Total: oneCPU, MaxConcurrency: 1, Now: clk.Now, Log: quiet(),
	})
	if err := w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU}, RequestFp: []byte("fp"),
	}, func(_ context.Context, req []byte) ([]byte, error) { return req, nil }); err != nil {
		t.Fatal(err)
	}
	if err := w.Serve(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })

	count := func() int {
		t.Helper()
		ws, err := st.Workers()
		if err != nil {
			t.Fatal(err)
		}
		return len(ws)
	}

	if err := w.Heartbeat(ctx, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 1 {
		t.Fatalf("workers after a heartbeat = %d, want 1", got)
	}

	// Half one: the transport says the key is gone.
	b.gone(bus.KeyWorker("home", "omen/boot1"))
	if got := count(); got != 0 {
		t.Fatalf("workers after the advert was deleted = %d, want 0", got)
	}

	// Half two: the worker stops heartbeating and nothing is ever reported.
	if err := w.Heartbeat(ctx, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 1 {
		t.Fatalf("workers after re-announcing = %d, want 1", got)
	}
	// Still inside the retention window: a worker that missed a few heartbeats
	// keeps its row, and with it the residency score placement leans on (§8).
	clk.Advance(2 * sched.WorkerDeadAfter)
	if err := co.CycleNow(ctx); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 1 {
		t.Fatalf("workers %v after the death mark = %d, want the row kept", 2*sched.WorkerDeadAfter, got)
	}
	clk.Advance(4 * sched.WorkerDeadAfter)
	if err := co.CycleNow(ctx); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 0 {
		t.Fatalf("workers long after the last heartbeat = %d, want 0", got)
	}
}
