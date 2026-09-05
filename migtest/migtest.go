// Package migtest is the cross-worker migration e2e harness (Phase-3
// residual): one coordinator and N worker nodes over one embedded NATS server,
// every clock the fabric reasons about running on one controllable fake clock.
//
// It is the exported, package-usable form of the netFx shape sched's own
// tests use (sched/twonode_test.go), built so cmd/fabricd's migration e2e can
// drive the whole coordinator story — parent delegation, worker loss,
// re-lease onto a second worker, coordinator restart — without wall-clock
// sleeps: leases expire when the harness advances the clock, not when a timer
// fires.
//
// Seam honesty: this harness runs the real coordinator (sched.New) and real
// worker nodes (worker.New) over a real embedded NATS server in one process on
// one host. "Workers A and B" are distinct bus connections with distinct
// identities, not separate operating-system processes; cross-host migration is
// Phase 10. Everything below 20 ms that the fabric reasons about (leases,
// liveness, retry backoff) is judged on the injected clock.
package migtest

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// NetTick is how often the coordinator cycles and the workers heartbeat and
// renew. It is wall clock — the tickers are real — while everything the fabric
// reasons about (§16's 30 s lease, 15 s liveness) runs on the fake clock, so a
// lease expiry is Advance and not a sleep. 20 ms is small enough that the tick
// is never what a test is waiting on.
const NetTick = 20 * time.Millisecond

// LeaseTTL mirrors the fabric's §16 lease the harness grants coordinators.
const LeaseTTL = cell.LeaseTTL

// clock is the injectable now every coordinator and worker shares.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// Time is the harness's initial clock instant. Tests anchor their rows on the
// clock, never on the wall clock.
var Time = time.Date(2026, 9, 2, 9, 30, 0, 0, time.UTC)

// CPU is one whole worker slot (1 core), matching a capability that needs one
// core so concurrency and capacity agree.
var CPU = map[string]int64{"cpu_milli": 1000}

// Options tunes one harness instance.
type Options struct {
	// Cell defaults to "home".
	Cell string
}

// Fx is one running coordinator plus its embedded server.
type Fx struct {
	t *testing.T

	ctx    context.Context
	cancel context.CancelFunc
	clk    *clock
	st     *store.Store
	b      *natsbus.Bus
	co     *sched.Coordinator
	lease  *cell.Lease
	cell   string
	url    string
	objDir string
}

// New starts a coordinator on one embedded NATS server and returns the
// harness. Every resource is cleaned up when the test ends.
func New(t *testing.T, opts Options) *Fx {
	t.Helper()
	if opts.Cell == "" {
		opts.Cell = "home"
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("migtest: store: %v", err)
	}
	// The §7 default caps batch max_running at 2; these tests stage a parent
	// and a child on one queue, so raise it the way netFx does.
	max := int64(64)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &max}); err != nil {
		t.Fatalf("migtest: queue: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	clk := &clock{now: Time}
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: opts.Cell, Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		cancel()
		t.Fatalf("migtest: bus: %v", err)
	}
	lease, err := cell.Claim(ctx, b, bus.KeyCoord(opts.Cell), "migtest-coordinator", LeaseTTL, clk.Now)
	if err != nil {
		cancel()
		t.Fatalf("migtest: coordinator lease: %v", err)
	}
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: opts.Cell, Now: clk.Now,
		Interval: NetTick, CoordEpoch: lease.Epoch(), Log: quiet(),
	})
	if err := co.Start(ctx); err != nil {
		cancel()
		t.Fatalf("migtest: coordinator: %v", err)
	}
	f := &Fx{t: t, ctx: ctx, cancel: cancel, clk: clk, st: st, b: b, co: co, lease: lease, cell: opts.Cell, url: b.URL()}
	t.Cleanup(func() {
		cancel()
		co.Close()
		b.Close()
		st.Close()
	})
	return f
}

// Clock reports the shared fake clock; Advance(d) moves it.
func (f *Fx) Clock() *clock { return f.clk }

// Store is the coordinator's own store handle.
func (f *Fx) Store() *store.Store { return f.st }

// URL is the embedded server's client URL, for extra test connections.
func (f *Fx) URL() string { return f.url }

// CoordEpoch is the lease epoch this coordinator stamps on Assigns.
func (f *Fx) CoordEpoch() uint64 { return f.lease.Epoch() }

// RestartCoordinator stops the coordinator and starts a fresh one over the
// same store, server and KV, claiming the cell lease at a higher epoch — the
// shape a fabricd restart takes (a takeover, not a resume). The old lease
// record is expired by advancing the clock past its until first, exactly as
// claimLeadership waits a dead owner's record out.
func (f *Fx) RestartCoordinator() {
	f.t.Helper()
	f.co.Close()
	// Let the dead lease lapse on the fake clock before the takeover claim.
	f.clk.Advance(LeaseTTL + time.Second)
	lease, err := cell.Claim(f.ctx, f.b, bus.KeyCoord(f.cell), "migtest-coordinator-2", LeaseTTL, f.clk.Now)
	if err != nil {
		f.t.Fatalf("migtest: restart claim: %v", err)
	}
	if lease.Epoch() <= f.lease.Epoch() {
		f.t.Fatalf("migtest: restart epoch %d did not advance past %d", lease.Epoch(), f.lease.Epoch())
	}
	co := sched.New(sched.Config{
		Store: f.st, Bus: f.b, Cell: f.cell, Now: f.clk.Now,
		Interval: NetTick, CoordEpoch: lease.Epoch(), Log: quiet(),
	})
	if err := co.Start(f.ctx); err != nil {
		f.t.Fatalf("migtest: restarted coordinator: %v", err)
	}
	f.co, f.lease = co, lease
}

// WorkerNode is one worker's bus connection and worker instance.
type WorkerNode struct {
	id string
	b  *natsbus.Bus
	w  *worker.Worker
}

// ID is the worker's canonical "<node>.boot" identity.
func (n *WorkerNode) ID() string { return n.id }

// CloseBus severs the worker's connection to the server — the way a worker
// "goes offline" without stopping a process. Its adverts stop refreshing and
// its leases stop renewing; the coordinator discovers the loss on its clock.
func (n *WorkerNode) CloseBus() { _ = n.b.Close() }

// Worker returns the underlying worker (Close etc.).
func (n *WorkerNode) Worker() *worker.Worker { return n.w }

// Registration pairs one advertised capability with its handler on a worker.
type Registration struct {
	Cap     *fabricv0.Capability
	Handler worker.Handler
}

// AddWorker registers one worker node advertising the given capabilities,
// each handled by its own handler. A handler that needs to know which machine
// it runs on closes over the node name; the worker itself knows which node it
// is, and the test records which machine an attempt ran on.
func (f *Fx) AddWorker(node string, regs ...Registration) *WorkerNode {
	f.t.Helper()
	if len(regs) == 0 {
		f.t.Fatalf("migtest: AddWorker(%s) needs at least one registration", node)
	}
	workerID := node + ".boot"
	nb, err := natsbus.Open(f.ctx, natsbus.Config{Cell: f.cell, URL: f.url})
	if err != nil {
		f.t.Fatalf("migtest: dial %s: %v", node, err)
	}
	w := worker.New(worker.Config{
		Bus: nb, Cell: f.cell, ID: workerID, Node: node, BootID: "boot",
		// 8 one-core slots: parents, children and (in the isolation case) a
		// second run all need room at once, and the ledger has to agree with
		// the concurrency cap.
		Total:          map[string]int64{"cpu_milli": 8000},
		MaxConcurrency: 8, Interval: NetTick, Now: f.clk.Now, Log: quiet(),
	})
	for _, r := range regs {
		if err := w.Register(r.Cap, r.Handler); err != nil {
			nb.Close()
			f.t.Fatalf("migtest: register %s on %s: %v", r.Cap.GetName(), node, err)
		}
	}
	if err := w.Serve(f.ctx); err != nil {
		nb.Close()
		f.t.Fatalf("migtest: serve %s: %v", node, err)
	}
	n := &WorkerNode{id: workerID, b: nb, w: w}
	f.t.Cleanup(func() { w.Close(); nb.Close() })
	return n
}

// WaitWorkers blocks until the coordinator's workers table has at least n
// rows. Adverts travel through the KV watch asynchronously; submitting before
// they land would test placement against an empty fleet.
func (f *Fx) WaitWorkers(n int) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		ws, err := f.st.Workers()
		if err != nil {
			f.t.Fatalf("migtest: workers: %v", err)
		}
		if len(ws) >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("migtest: only %d of %d workers registered", len(ws), n)
		}
		time.Sleep(NetTick)
	}
}

// WaitState blocks until a task reaches a state, woken by the store journal.
func (f *Fx) WaitState(id, want string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
	defer cancel()
	evs := f.st.Watch(ctx, id)
	for {
		got, err := f.st.Get(id)
		if err != nil {
			f.t.Fatalf("migtest: get %s: %v", id, err)
		}
		if got.State == want {
			return
		}
		select {
		case _, ok := <-evs:
			if !ok {
				f.t.Fatalf("migtest: task %s never reached %q: journal watch stopped", id, want)
			}
		case <-ctx.Done():
			f.t.Fatalf("migtest: task %s never reached %q; it is %q", id, want, got.State)
		}
	}
}

// AdvancePastLeases moves the fake clock past the latest lease the coordinator
// has granted for the named tasks, so the next coordinator cycle reaps every
// one of them. It loops on the store's own state instead of sleeping a guessed
// interval first: a renewal that was already on the wire when a link died can
// still land and extend a lease, and the loop waits it out (netFx's shape).
func (f *Fx) AdvancePastLeases(ids []string) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		latest := f.clk.Now()
		for _, id := range ids {
			t, err := f.st.Get(id)
			if err != nil {
				f.t.Fatalf("migtest: get %s: %v", id, err)
			}
			if t.LeaseUntil.After(latest) {
				latest = t.LeaseUntil
			}
		}
		if !latest.After(f.clk.Now()) {
			return
		}
		f.clk.Advance(latest.Sub(f.clk.Now()) + time.Second)
		if time.Now().After(deadline) {
			f.t.Fatalf("migtest: leases kept being renewed past the clock; a closed link is still writing")
		}
		time.Sleep(NetTick)
	}
}

// Submit inserts one acknowledged task into the coordinator's store and
// returns its id.
func (f *Fx) Submit(queue string, sub store.Submission) string {
	f.t.Helper()
	if sub.Queue == "" {
		sub.Queue = queue
	}
	id, _, err := f.st.Submit(f.clk.Now(), sub)
	if err != nil {
		f.t.Fatalf("migtest: submit: %v", err)
	}
	return id
}

// Events counts one task's journal events of a type.
func (f *Fx) Events(id, typ string) int {
	f.t.Helper()
	evs, err := f.st.Events(id, 0)
	if err != nil {
		f.t.Fatalf("migtest: events %s: %v", id, err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func quiet() *slog.Logger {
	if os.Getenv("FABRIC_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}
