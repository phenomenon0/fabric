package sched_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// netTick is how often the coordinator cycles and the workers heartbeat and
// renew. It is wall-clock — the tickers are real — while everything the fabric
// reasons about (§16's 30 s lease, 15 s liveness) runs on the fake clock, so a
// lease expiry is clk.Advance and not a sleep. 20 ms is small enough that the
// tick is never what a test is waiting on.
const netTick = 20 * time.Millisecond

// netCPU is a worker's whole capacity: four of oneCPU, matching
// MaxConcurrency, so the resource ledger and the concurrency cap agree instead
// of one of them being the real limit and the other decoration.
var netCPU = map[string]int64{"cpu_milli": 4000}

// netFx is §17 row 2's shape: one coordinator and N workers on one embedded
// NATS server, each on its own connection.
//
// Distinct connections are the point. Everything phase 1 proved was proved on
// the in-process bus, where publisher and subscriber share a map; the failures
// this file has to catch — a worker whose link dies mid-task, a subject that
// only one process subscribes — cannot happen there.
type netFx struct {
	t     *testing.T
	ctx   context.Context
	clk   *clock
	st    *store.Store
	b     *natsbus.Bus
	co    *sched.Coordinator
	lease *cell.Lease
	url   string

	mu  sync.Mutex
	ran map[string]map[string]int // label -> worker id -> times the handler entered
}

func newNetFx(t *testing.T) *netFx {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	// §7's batch queue caps max_running at 2, which is a real production
	// setting and would serialise this test into a check of the queue cap
	// rather than of placement. Raised here, not in DefaultQueues.
	max := int64(64)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &max}); err != nil {
		t.Fatalf("queue: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	clk := &clock{now: t0}
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("bus: %v", err)
	}
	// §13.1 rule 1: leadership is a Cell lease, and the epoch it hands out is
	// the coord_epoch every Assign carries. Taking it here rather than passing
	// a constant is what makes the fence below a test of the real path.
	lease, err := cell.Claim(ctx, b, bus.KeyCoord("home"), "fabricd", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatalf("coord lease: %v", err)
	}
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: "home", Now: clk.Now,
		Interval: netTick, CoordEpoch: lease.Epoch(), Log: quiet(),
	})
	if err := co.Start(ctx); err != nil {
		t.Fatalf("coordinator: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		co.Close()
		b.Close()
		st.Close()
	})
	return &netFx{t: t, ctx: ctx, clk: clk, st: st, b: b, co: co, lease: lease,
		url: b.URL(), ran: map[string]map[string]int{}}
}

type netNode struct {
	id string
	b  *natsbus.Bus
	w  *worker.Worker
}

// addNode starts a worker in its own connection. block, when non-nil, holds
// every handler until it is closed: that is how a worker is "still working"
// when its link dies, without stopping a real process.
func (f *netFx) addNode(id string, attrs map[string]string, block chan struct{}) *netNode {
	f.t.Helper()
	return f.addNodeVia(id, f.url, attrs, block)
}

// addNodeVia is addNode against some other URL than the server's own. The seam
// exists for netfault_test.go, which puts a cuttable TCP forwarder in front of
// the bus: a worker has to dial the forwarder rather than the server for its
// link to be severable without closing the connection from this side.
func (f *netFx) addNodeVia(id, url string, attrs map[string]string, block chan struct{}) *netNode {
	f.t.Helper()
	workerID := testWorkerID(id)
	nb, err := natsbus.Open(f.ctx, natsbus.Config{Cell: "home", URL: url})
	if err != nil {
		f.t.Fatalf("dial %s: %v", id, err)
	}
	w := worker.New(worker.Config{
		Bus: nb, Cell: "home", ID: workerID, Node: id, BootID: "boot", Total: netCPU,
		MaxConcurrency: 4, Interval: netTick, Now: f.clk.Now, Log: quiet(),
	})
	w.Register(&fabricv0.Capability{
		Name: "llm.generate", Attrs: attrs, Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: true, RequestFp: []byte("fp"),
	}, func(ctx context.Context, req []byte) ([]byte, error) {
		label := string(req)
		f.mu.Lock()
		if f.ran[label] == nil {
			f.ran[label] = map[string]int{}
		}
		f.ran[label][id]++
		f.mu.Unlock()
		if block != nil {
			select {
			case <-block:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []byte("done:" + label), nil
	})
	if err := w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve %s: %v", id, err)
	}
	n := &netNode{id: workerID, b: nb, w: w}
	f.t.Cleanup(func() { w.Close(); nb.Close() })
	return n
}

func (f *netFx) submit(label string, attrs map[string]string) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "batch", Capability: "llm.generate", Attrs: attrs, RequestFP: []byte("fp"),
		Request: []byte(label), Requires: oneCPU, Idempotent: true, MaxAttempts: 5,
	})
	if err != nil {
		f.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

// waitWorkers blocks until the coordinator's workers table has n rows. The
// adverts travel through the FABRIC_WORKERS KV watch, which is asynchronous
// over a real connection, so submitting before it lands would test placement
// against an empty fleet.
func (f *netFx) waitWorkers(n int) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		ws, err := f.st.Workers()
		if err != nil {
			f.t.Fatalf("workers: %v", err)
		}
		if len(ws) >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("only %d of %d workers registered", len(ws), n)
		}
		time.Sleep(netTick)
	}
}

// waitState blocks until a task reaches a state, woken by the journal.
func (f *netFx) waitState(id, want string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
	defer cancel()
	evs := f.st.Watch(ctx, id)
	for {
		got, err := f.st.Get(id)
		if err != nil {
			f.t.Fatalf("get %s: %v", id, err)
		}
		if got.State == want {
			return
		}
		select {
		case _, ok := <-evs:
			if !ok {
				f.t.Fatalf("task %s never reached %q: the journal watch stopped", id, want)
			}
		case <-ctx.Done():
			f.t.Fatalf("task %s never reached %q, it is %q", id, want, got.State)
		}
	}
}

func (f *netFx) events(id, typ string) int {
	f.t.Helper()
	evs, err := f.st.Events(id, 0)
	if err != nil {
		f.t.Fatalf("events: %v", err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func (f *netFx) ranBy(label string) map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for k, v := range f.ran[label] {
		out[k] = v
	}
	return out
}

// advancePast moves the fake clock past the latest lease the coordinator has
// granted for these tasks, so REAP is certain to see every one of them expired.
//
// It loops on the store's own state instead of sleeping first. A renew that was
// already on the wire when the link died lands whenever it lands — possibly
// between the Get below and the Advance — and extends the lease past the clock
// we just moved to. REAP would then never fire and the caller's waitState would
// hang to its 30 s deadline: a flake that is silent until it is a timeout. The
// exit condition is the thing the test actually needs ("no task's lease outlives
// the clock"), so a slow machine makes this take another turn rather than fail.
func (f *netFx) advancePast(ids map[string]string) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		latest := f.clk.Now()
		for _, id := range ids {
			t, err := f.st.Get(id)
			if err != nil {
				f.t.Fatalf("get %s: %v", id, err)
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
			f.t.Fatalf("leases kept being renewed past the clock; the link that was closed is still writing")
		}
		// One tick, so a renewal already in flight is applied before the recheck
		// rather than after it.
		time.Sleep(netTick)
	}
}

// TestNATSPlacementIsExclusiveAndTyped is §17 row 2's headline: 100 tasks
// across two workers on a real connection, half of them only runnable on one
// of the two.
//
// Two things have to hold at once, and they pull against each other. Exactly
// one COMPLETED per task is Invariant I over a transport that can duplicate a
// delivery — the count is per task and not a total, because a fabric that runs
// 50 tasks twice and 50 never has the right total. And every task landing on a
// worker whose attrs matched is §8's constraint filter: a task asking for
// model=a on the node that only serves model=b would produce a plausible
// answer computed by the wrong model, which is worse than a failure because
// nothing reports it.
func TestNATSPlacementIsExclusiveAndTyped(t *testing.T) {
	f := newNetFx(t)
	f.addNode("w1", map[string]string{"model": "a"}, nil)
	f.addNode("w2", map[string]string{"model": "b"}, nil)
	f.waitWorkers(2)

	const n = 100
	want := make(map[string]string, n) // label -> the only worker that may run it
	ids := make(map[string]string, n)  // label -> task id
	for i := range n {
		model, node := "a", "w1"
		if i%2 == 1 {
			model, node = "b", "w2"
		}
		label := fmt.Sprintf("t%03d/%s", i, model)
		want[label] = node
		ids[label] = f.submit(label, map[string]string{"model": model})
	}

	for label, id := range ids {
		f.waitState(id, "succeeded")
		if got := f.events(id, "COMPLETED"); got != 1 {
			t.Fatalf("task %s (%s) has %d COMPLETED events, want exactly 1", label, id, got)
		}
		task, err := f.st.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if string(task.Result) != "done:"+label {
			t.Fatalf("task %s result = %q, want %q", label, task.Result, "done:"+label)
		}
		// Exactly once, on exactly the matching node. A handler that entered
		// twice under one COMPLETED is still two side effects (Invariant XII),
		// and counting only the event would not see it.
		ran := f.ranBy(label)
		if len(ran) != 1 || ran[want[label]] != 1 {
			t.Fatalf("task %s ran %v, want exactly one run on %s: the attrs constraint or "+
				"exactly-once was not honoured", label, ran, want[label])
		}
	}
}

// TestNATSResidencyLandsTheWork is §17 row 2's second criterion — "≥ 90 % of
// model=qwen3.6 land on omen while resident" — over the transport the phase
// delivers.
//
// The exclusivity test above cannot say anything about this: there, each task
// had exactly one eligible worker, so the sort never chose. Here BOTH workers
// serve model=a and both fit the task, so the only thing separating them is
// §8's residency term (+50 for `loaded=true`), and §8.1 is why it has to
// dominate: on omen a cold swap is 40-60 s on a 5 s call, so a fabric that
// spreads the work evenly is 10x slower than one that does not, while looking
// perfectly healthy.
//
// The resident worker is named last so it loses every tie-break there is —
// `store.Workers` scans ORDER BY worker_id and §8's sort is stable, so with the
// residency term gone every one of these tasks lands on the cold node instead.
// One at a time, because free capacity is what the FILTER step judges: two
// tasks in flight on a 4-slot worker would let the second land on the cold node
// for a reason that is not the score, and the criterion is about the choice.
func TestNATSResidencyLandsTheWork(t *testing.T) {
	f := newNetFx(t)
	f.addNode("aaa-cold", map[string]string{"model": "a"}, nil)
	f.addNode("zzz-resident", map[string]string{"model": "a", "loaded": "true"}, nil)
	f.waitWorkers(2)

	const n = 20
	landed := map[string]int{}
	for i := range n {
		label := fmt.Sprintf("resident%02d", i)
		f.waitState(f.submit(label, map[string]string{"model": "a"}), "succeeded")
		for id, c := range f.ranBy(label) {
			landed[id] += c
		}
	}
	if got := landed["zzz-resident"]; got*10 < n*9 {
		t.Fatalf("%d of %d tasks landed on the resident worker (%v), want at least 90%%: "+
			"§8's residency term is the whole of §8.1", got, n, landed)
	}
}

// TestNATSWorkerLossIsReaped is the failure the in-process bus cannot stage: a
// worker's link to the fabric dies while it holds leases.
//
// Nothing tells the coordinator. It finds out because the renewals stop, the
// leases expire on its own clock, and REAP puts the tasks back — and the tasks
// then finish on the other worker, once, because the reap moved the epoch and
// the dead worker's leases are unusable even if it came back. A fabric that
// instead waited for the worker to say something would strand the work forever,
// which is exactly what a partition looks like.
func TestNATSWorkerLossIsReaped(t *testing.T) {
	f := newNetFx(t)
	hold := make(chan struct{})
	defer close(hold) // before the workers are closed, so no handler is stuck

	// Only w1 exists to begin with, so the tasks are certainly on the worker
	// that is about to die rather than wherever placement felt like.
	n1 := f.addNode("w1", map[string]string{"model": "a"}, hold)
	f.waitWorkers(1)

	const n = 4 // = MaxConcurrency, so all four are held at once
	ids := make(map[string]string, n)
	for i := range n {
		label := fmt.Sprintf("lost%d", i)
		ids[label] = f.submit(label, map[string]string{"model": "a"})
	}
	for _, id := range ids {
		f.waitState(id, "running")
	}

	// A second worker that can serve the same capability, then the link to the
	// first one goes away mid-task.
	f.addNode("w2", map[string]string{"model": "a"}, nil)
	f.waitWorkers(2)
	n1.b.Close()

	// §16: the lease is 30 s, and past it REAP judges w1's leases expired and
	// its last heartbeat older than the 15 s liveness rule, so it drops out of
	// placement too.
	//
	// The advance is measured against the leases the coordinator actually
	// granted, not against t0. A renew that was already on the wire when the
	// link died still lands, and it extends the lease from whatever the clock
	// said when it was applied — so an advance of exactly LeaseTTL is a race
	// the test loses roughly half the time, and loses silently, by hanging.
	// Reading the granted lease is what a real reaper does anyway, and
	// advancePast rereads until no lease outlives the clock rather than
	// sleeping a guessed interval first.
	f.advancePast(ids)
	for _, id := range ids {
		f.waitState(id, "pending")
	}
	// §5.1's retry backoff is attempt⁴ seconds, and on a frozen clock it never
	// elapses on its own: the reap is one step, becoming admissible again is
	// another, and collapsing them would hide which of the two failed.
	f.clk.Advance(2 * time.Second)

	for label, id := range ids {
		f.waitState(id, "succeeded")
		if got := f.events(id, "COMPLETED"); got != 1 {
			t.Fatalf("task %s has %d COMPLETED events, want exactly 1 after the reap", label, got)
		}
		ran := f.ranBy(label)
		if ran["w2"] != 1 {
			t.Fatalf("task %s ran %v, want w2 to have picked it up exactly once after w1's link "+
				"died; a second run there is the double-execute the lease exists to prevent", label, ran)
		}
	}
}

// TestNATSCoordEpochFence is §13.1 rule 2 end to end: the epoch on the wire
// comes from the CAS lease in FABRIC_CELLS, and once a worker has seen a
// higher one it refuses everything below it.
//
// This is the failover fence with no failover yet. A partitioned old leader can
// still write its own SQLite and still reach the workers; the only thing that
// stops it placing work on top of the new leader's is this comparison, so it
// has to hold before phase 8 rather than be built with it.
func TestNATSCoordEpochFence(t *testing.T) {
	f := newNetFx(t)
	f.addNode("w1", map[string]string{"model": "a"}, nil)
	f.waitWorkers(1)

	if f.co.Epoch() != f.lease.Epoch() {
		t.Fatalf("coordinator epoch = %d, want the lease's %d", f.co.Epoch(), f.lease.Epoch())
	}
	// The ordinary path first: a task placed by the leaseholder runs, which is
	// how the worker learns the current coord_epoch in the first place.
	id := f.submit("fenced", map[string]string{"model": "a"})
	f.waitState(id, "succeeded")

	// A standby takes the lease over once it expires. Same CAS, epoch prev+1.
	f.clk.Advance(cell.LeaseTTL + time.Second)
	next, err := cell.Claim(f.ctx, f.b, bus.KeyCoord("home"), "standby", cell.LeaseTTL, f.clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	if next.Epoch() != f.lease.Epoch()+1 {
		t.Fatalf("standby epoch = %d, want %d", next.Epoch(), f.lease.Epoch()+1)
	}

	// The new leader places something, so the worker's high-water moves.
	if ack := f.assign(t, "w1", map[string]string{"model": "a"}, "ghost-new", next.Epoch()); ack.GetError() != nil {
		t.Fatalf("assign at the current coord_epoch was refused: %v", ack.GetError())
	}
	// The old leader, still convinced it is current, places something else.
	ack := f.assign(t, "w1", map[string]string{"model": "a"}, "ghost-old", f.lease.Epoch())
	if ack.GetError().GetCode() != "STALE_COORDINATOR" {
		t.Fatalf("assign at the superseded coord_epoch = %v, want STALE_COORDINATOR", ack.GetError())
	}
}

// assign hand-sends one Assign, which is how a superseded coordinator is
// staged without running a second one: the message is what the worker judges,
// not who sent it.
//
// attrs names the advertised instance placement chose (§8.2). A worker accepts
// a grant only for an instance it currently advertises, so a hand-sent Assign
// that leaves cap_attrs empty is refused as SCHEMA_MISMATCH before the epoch
// comparison this test is about is ever reached.
func (f *netFx) assign(t *testing.T, node string, attrs map[string]string, task string, coordEpoch uint64) *fabricv0.AssignAck {
	t.Helper()
	node = testWorkerID(node)
	now := f.clk.Now()
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: task, Epoch: 1, CoordEpoch: coordEpoch, CapAttrs: attrs,
		LeaseUntil: timestamppb.New(now.Add(sched.LeaseTTL)),
		LeaseMs:    uint64(sched.LeaseTTL / time.Millisecond),
		Reserve:    &fabricv0.Resources{Units: oneCPU},
		Task: &fabricv0.Envelope{
			Id: task, Kind: fabricv0.Kind_TASK, Capability: "llm.generate",
			Payload: []byte(task), SchemaFp: []byte("fp"), SentAt: timestamppb.New(now),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := f.b.Request(f.ctx, bus.SubjAssign("home", node), b, 2*time.Second)
	if err != nil {
		t.Fatalf("assign %s: %v", task, err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(raw, &ack); err != nil {
		t.Fatal(err)
	}
	return &ack
}

// blackhole registers a worker that is subscribed to its assign subject and
// never answers. Subscribed matters: an unsubscribed id fails instantly with
// ErrNoResponders, which is the cheap case. This is the expensive one — a node
// that went away without its TCP connection noticing, so every Assign to it
// costs the full assignTimeout.
func (f *netFx) blackhole(id string, attrs map[string]string) {
	f.t.Helper()
	workerID := testWorkerID(id)
	nb, err := natsbus.Open(f.ctx, natsbus.Config{Cell: "home", URL: f.url})
	if err != nil {
		f.t.Fatalf("dial %s: %v", id, err)
	}
	f.t.Cleanup(func() { nb.Close() })
	if _, err := nb.Subscribe(bus.SubjAssign("home", workerID), "", func(bus.Msg) {}); err != nil {
		f.t.Fatalf("subscribe %s: %v", id, err)
	}
	ad, err := proto.Marshal(&fabricv0.Advert{
		WorkerId: workerID, Node: id, BootId: "boot",
		Total:          &fabricv0.Resources{Units: netCPU},
		Free:           &fabricv0.Resources{Units: netCPU},
		MaxConcurrency: 4,
		Caps: []*fabricv0.Capability{{
			Name: "llm.generate", Attrs: attrs, Requires: &fabricv0.Resources{Units: oneCPU},
			Idempotent: true, RequestFp: []byte("fp"),
		}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := nb.Announce(f.ctx, bus.KeyWorker("home", workerID), ad, natsbus.WorkerTTL); err != nil {
		f.t.Fatalf("announce %s: %v", id, err)
	}
}

// TestPlacementCannotStarveWorkerCalls: the coordinator is one goroutine, and
// every worker-originated write — START, COMPLETE, and the batched RENEW —
// is funnelled onto it behind whatever placement is doing. A pass that walks
// several queues into a node that answers nothing costs assignTimeout apiece,
// so without a ceiling the goroutine is unavailable for longer than the
// worker's own CallTimeout: every live worker's renewal then times out and the
// coordinator reaps leases on tasks that are running perfectly well.
//
// Four queues, one unplaceable task each, is 8 s of dead assigns against a 5 s
// CallTimeout — this fails without the budget and passes with it.
func TestPlacementCannotStarveWorkerCalls(t *testing.T) {
	f := newNetFx(t)
	n1 := f.addNode("w1", map[string]string{"model": "a"}, nil)
	f.waitWorkers(1)
	f.blackhole("zzz-silent", map[string]string{"model": "z"})
	f.waitWorkers(2)

	for i := range 4 {
		q := fmt.Sprintf("stall%d", i)
		if err := f.st.SetQueue(store.Queue{ID: q, Weight: 1}); err != nil {
			t.Fatalf("queue %s: %v", q, err)
		}
		if _, _, err := f.st.Submit(f.clk.Now(), store.Submission{
			Queue: q, Capability: "llm.generate", Attrs: map[string]string{"model": "z"},
			RequestFP: []byte("fp"), Request: []byte(q), Requires: oneCPU,
			Idempotent: true, MaxAttempts: 5,
		}); err != nil {
			t.Fatalf("submit %s: %v", q, err)
		}
	}

	// A live task on the real worker, so the renewals below are the ones a
	// running fabric actually sends rather than an empty message.
	id := f.submit("live", map[string]string{"model": "a"})
	f.waitState(id, "succeeded")

	msg, err := proto.Marshal(&fabricv0.Renew{
		WorkerId: n1.id, Leases: []*fabricv0.LeaseRef{{TaskId: id, Epoch: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Beating CallTimeout is not the bar: a renewal that comes back at 4.9 s has
	// starved the worker just as surely and left nothing for the second round
	// trip §16's margin is made of. placeBudget is half of CallTimeout for that
	// reason, so a renewal that waited three quarters of it means the ceiling has
	// drifted — the test would still pass, and the fabric would be one slow queue
	// away from reaping leases on healthy work.
	//
	// The tight bound is on the fastest of three, not on each: a drifted budget
	// blocks the cycle goroutine for every renewal that lands in the window, so
	// the minimum still moves when the thing this test guards breaks. Asserting
	// it on each one instead measures the machine — one descheduled goroutine
	// under -race on a loaded box is a wall-clock stall this code did not cause,
	// and a test that fails for that reason gets muted rather than read.
	const starved = worker.CallTimeout * 3 / 4
	fastest := time.Duration(1<<63 - 1)
	for i := range 3 {
		start := time.Now()
		if _, err := n1.b.Request(f.ctx, bus.SubjRenew("home", n1.id), msg, worker.CallTimeout); err != nil {
			t.Fatalf("renew %d took longer than the worker's CallTimeout (%v): %v; the cycle "+
				"goroutine is stuck in placement", i, time.Since(start), err)
		}
		fastest = min(fastest, time.Since(start))
	}
	if fastest > starved {
		t.Fatalf("the fastest of three renewals still waited %v behind placement, more than %v "+
			"of the worker's %v call timeout; the budget that keeps the cycle goroutine "+
			"available has drifted", fastest, starved, worker.CallTimeout)
	}
}
