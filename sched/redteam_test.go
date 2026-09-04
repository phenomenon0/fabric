// Package sched_test is BLUEPRINT §17 row 1's red-team suite: two workers, one
// coordinator, one in-process bus, and a clock the test owns.
//
// Nothing here sleeps. Every lease expiry, backoff and renew is a clock
// advance plus an explicit cycle, so a 30 s lease costs nothing and the order
// of events is a total order rather than a race. That is the same reason §5.3
// makes `now` a parameter of all seven statements.
package sched_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

var t0 = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

// oneCPU is the whole of a test worker's capacity, so a worker holding one task
// has no room for a second. That is what makes the reservation ledger (§8.3)
// decide placement instead of the coordinator's stale view of it.
var oneCPU = map[string]int64{"cpu_milli": 1000}

func testWorkerID(node string) string { return node + ".boot" }

// clock is the injectable now of §5.3.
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

func quiet() *slog.Logger {
	if os.Getenv("FABRIC_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

type fx struct {
	t   *testing.T
	clk *clock
	st  *store.Store
	bus *inproc.Bus
	co  *sched.Coordinator
	ctx context.Context
}

func newFx(t *testing.T) *fx {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	clk := &clock{now: t0}
	b := inproc.New()
	co := sched.New(sched.Config{Store: st, Bus: b, Cell: "home", Now: clk.Now, Log: quiet()})
	if err := co.Start(ctx); err != nil {
		t.Fatalf("coordinator: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		co.Close()
		st.Close()
	})
	return &fx{t: t, clk: clk, st: st, bus: b, co: co, ctx: ctx}
}

// cycle runs one whole scheduler cycle (reap → admit → place) and waits for it.
func (f *fx) cycle() {
	f.t.Helper()
	if err := f.co.CycleNow(f.ctx); err != nil {
		f.t.Fatalf("cycle: %v", err)
	}
}

// submit enqueues one task whose payload is its own label, so a handler can say
// which task it is running without the test having to guess an id.
func (f *fx) submit(label string, idempotent bool, maxAttempts int64) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		Request: []byte(label), Requires: oneCPU, Idempotent: idempotent,
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		f.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

func (f *fx) get(id string) *store.Task {
	f.t.Helper()
	t, err := f.st.Get(id)
	if err != nil {
		f.t.Fatalf("get %s: %v", id, err)
	}
	return t
}

// waitState blocks until a task reaches a state. It exists because a worker's
// START travels over the bus and is applied on the coordinator's goroutine, so
// "the handler is running" (waitRan) and "the store says running" are not the
// same instant — and a test that measures writes has to know the earlier ones
// have landed.
func (f *fx) waitState(id, want string) {
	f.t.Helper()
	// Woken by the journal rather than polled: every state change writes an
	// event, so re-reading on each wakeup sees the transition as soon as its
	// transaction commits. The timeout is a deadlock bound, not a poll
	// interval — a test that fails here is telling you the write never came.
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	evs := f.st.Watch(ctx, id)
	for {
		if got := f.get(id); got.State == want {
			return
		}
		select {
		case _, ok := <-evs:
			if !ok {
				f.t.Fatalf("task %s never reached %q: the journal watch stopped", id, want)
			}
		case <-ctx.Done():
			f.t.Fatalf("task %s never reached %q, it is %q", id, want, f.get(id).State)
		}
	}
}

func (f *fx) countEvents(id, typ string) int {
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

// tw is a worker plus the two things a test needs to see: when a handler runs
// (and under which context, so cancellation is observable) and what the
// coordinator answered its Complete with.
type tw struct {
	f    *fx
	w    *worker.Worker
	id   string
	ran  chan string
	done chan doneMsg

	mu     sync.Mutex
	ctxs   map[string]context.Context
	starts map[string]int
	// placed is the capability instance §8 chose for each label, read off the
	// handler's context: the reservation is that instance's, so a test that
	// checks reserved_json has to be able to say which entry it belongs to.
	placed   map[string]map[string]string
	release  chan struct{}
	blocking bool
	// cost, when set, is what the handler reports through §8.5's ReportCost —
	// the actual, as against the estimate admission already charged.
	cost *int64
}

type doneMsg struct {
	task string
	err  error
}

// addWorker registers one capability on a new worker. total is its advertised
// capacity; attrs go on the capability, so a test can make one worker win
// placement by advertising loaded=true (§8's residency term) instead of
// depending on which row SQLite returns first.
//
// blocking handlers stay in the handler until release() is called, which is how
// a worker is "stalled past its lease" without stopping a real process.
func (f *fx) addWorker(id string, total map[string]int64, attrs map[string]string, idempotent, blocking bool) *tw {
	f.t.Helper()
	workerID := testWorkerID(id)
	w := &tw{
		f: f, id: workerID, ran: make(chan string, 8), done: make(chan doneMsg, 8),
		ctxs: map[string]context.Context{}, starts: map[string]int{},
		release: make(chan struct{}), blocking: blocking,
	}
	if !blocking {
		close(w.release)
	}
	w.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: workerID, Node: id, BootID: "boot", Total: total,
		MaxConcurrency: 4, Now: f.clk.Now, Log: quiet(),
		OnDone: func(task string, err error) { w.done <- doneMsg{task, err} },
	})
	w.w.Register(&fabricv0.Capability{
		Name: "test.echo", Attrs: attrs, Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: idempotent, RequestFp: []byte("fp"),
	}, w.handle)
	if err := w.w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve %s: %v", id, err)
	}
	f.t.Cleanup(func() {
		w.releaseAll()
		w.w.Close()
	})
	return w
}

func (w *tw) handle(ctx context.Context, req []byte) ([]byte, error) {
	label := string(req)
	w.mu.Lock()
	w.ctxs[label] = ctx
	w.starts[label]++
	if w.placed != nil {
		w.placed[label] = worker.Placed(ctx)
	}
	release := w.release
	report := w.cost
	w.mu.Unlock()
	w.ran <- label
	if report != nil {
		worker.ReportCost(ctx, *report)
	}
	select {
	case <-release:
	case <-ctx.Done():
		// A lost lease cancels the handler; reporting the cancellation is what
		// the coordinator then rejects on the fence.
		return nil, ctx.Err()
	}
	return []byte("done:" + label), nil
}

// hold re-arms the block, so a worker that finished one attempt stalls inside
// the next one. §5.3's fence is about two attempts of one task on one worker,
// and a worker refuses a second assignment of a task it is still holding
// (ADMISSION_REJECTED), so the only way to reach that state is the real one:
// finish attempt 1 late, then stall in attempt 2.
func (w *tw) hold() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.release = make(chan struct{})
	w.blocking = true
}

func (w *tw) releaseAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.blocking {
		close(w.release)
		w.blocking = false
	}
}

// waitRan blocks until a handler on this worker has entered for label. The
// deadline is a test timeout, not simulated time: nothing in the fabric is
// waiting on it.
func (w *tw) waitRan(label string) {
	w.f.t.Helper()
	for {
		select {
		case got := <-w.ran:
			if got == label {
				return
			}
		case <-time.After(5 * time.Second):
			w.f.t.Fatalf("worker %s never ran %s", w.id, label)
		}
	}
}

func (w *tw) waitDone() doneMsg {
	w.f.t.Helper()
	select {
	case d := <-w.done:
		return d
	case <-time.After(5 * time.Second):
		w.f.t.Fatalf("worker %s never completed anything", w.id)
		return doneMsg{}
	}
}

func (w *tw) heartbeat() {
	w.f.t.Helper()
	if err := w.w.Heartbeat(w.f.ctx, w.f.clk.Now()); err != nil {
		w.f.t.Fatalf("heartbeat %s: %v", w.id, err)
	}
}

func (w *tw) taskCtx(label string) context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ctxs[label]
}

func (w *tw) taskPlaced(label string) map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.placed[label]
}

func (w *tw) runsOf(label string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.starts[label]
}

// §17 row 1's headline: A takes the task and stalls past its 30 s lease, the
// reaper requeues it, B runs it to completion, and A's late Complete is refused
// by the fence. Without the epoch and owner predicates A would overwrite the
// result B produced, and the caller would receive an answer computed from a
// state that was abandoned.
func TestStalledWorkerLosesTheRaceAndItsCommit(t *testing.T) {
	f := newFx(t)
	// A advertises loaded=true, so §8's residency term picks it first, both now
	// and after the reap — which is what makes the second placement prove the
	// ledger refuses rather than the sort order avoiding A.
	a := f.addWorker("A", oneCPU, map[string]string{"loaded": "true"}, true, true)
	b := f.addWorker("B", oneCPU, nil, true, false)

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")
	if got := f.get(id); got.LeaseOwner != testWorkerID("A") || got.LeaseEpoch != 1 {
		t.Fatalf("after placement owner=%q epoch=%d, want A at epoch 1", got.LeaseOwner, got.LeaseEpoch)
	}

	// A stalls. Its lease expires on the coordinator's clock; A never learns,
	// because it is not renewing.
	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle()
	if got := f.get(id); got.State != "pending" {
		t.Fatalf("after the lease expired state=%q, want pending (§5.3 REAP)", got.State)
	}

	// Past the attempt¹ backoff, so admission lets it through again.
	f.clk.Advance(2 * time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle()
	b.waitRan("job")
	if d := b.waitDone(); d.err != nil {
		t.Fatalf("B's Complete: %v", d.err)
	}

	// A wakes up and reports. Its epoch is one behind and it is no longer the
	// owner, so the fence refuses it.
	a.releaseAll()
	d := a.waitDone()
	if worker.Code(d.err) != "LEASE_LOST" {
		t.Errorf("A's Complete after the reap = %v (code %q), want LEASE_LOST", d.err, worker.Code(d.err))
	}

	got := f.get(id)
	if got.State != "succeeded" {
		t.Fatalf("state = %q, want succeeded", got.State)
	}
	if got.LeaseEpoch != 2 {
		t.Errorf("lease_epoch = %d, want 2 (B's attempt)", got.LeaseEpoch)
	}
	if string(got.Result) != "done:job" {
		t.Errorf("result = %q, want B's", got.Result)
	}
	if n := f.countEvents(id, "COMPLETED"); n != 1 {
		t.Errorf("COMPLETED events = %d, want exactly 1; a second one means both workers were believed", n)
	}
}

// A worker that stops renewing is a crash. §5.3 requires the task to be
// re-eligible within one lease plus one reap (≤35 s) and to re-enter through
// pending with not_before = now + attempt⁴ s, because a bare requeue is a crash
// loop with a 5 s period.
func TestCrashedWorkerReleasesItsTaskWithinThirtyFiveSeconds(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")

	// The process is gone: no heartbeat, no renew, from here on.
	f.clk.Advance(31 * time.Second)
	reapedAt := f.clk.Now()
	f.cycle()
	got := f.get(id)
	if got.State != "pending" {
		t.Fatalf("state = %q, want pending", got.State)
	}
	lo, hi := reapedAt.Add(900*time.Millisecond), reapedAt.Add(1100*time.Millisecond)
	if got.NotBefore.Before(lo) || got.NotBefore.After(hi) {
		t.Errorf("not_before = %v, want within [%v,%v] (attempt¹ = 1 s ± 10 %%, §5.1)", got.NotBefore, lo, hi)
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("the reaper left owner=%q until=%v; the lease must be released", got.LeaseOwner, got.LeaseUntil)
	}

	f.clk.Advance(4 * time.Second) // t0+35s
	f.cycle()
	if elapsed := f.clk.Now().Sub(t0); elapsed > 35*time.Second {
		t.Fatalf("took %v of simulated time, want ≤35s", elapsed)
	}
	if got := f.get(id); got.State != "eligible" {
		t.Errorf("state = %q at t0+35s, want eligible; the dead worker is filtered out of "+
			"placement by the 15 s heartbeat rule, so it stays eligible until a live one appears", got.State)
	}
}

// §5.1's blocked state: a non-idempotent capability whose lease expired is
// agentd's needs_review rule. Re-running it is what turns one system.reboot
// into two (Invariant XII), so the reaper must park it for a human and never
// hand it out again.
func TestNonIdempotentTaskBlocksInsteadOfRerunning(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, false, true)

	id := f.submit("reboot", false, 1)
	f.cycle()
	a.waitRan("reboot")

	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	f.cycle()

	got := f.get(id)
	if got.State != "blocked" {
		t.Fatalf("state = %q, want blocked", got.State)
	}
	if got.BlockReason != "INTERRUPTED_NON_IDEMPOTENT" {
		t.Errorf("block_reason = %q, want INTERRUPTED_NON_IDEMPOTENT", got.BlockReason)
	}
	if got.FinalizedAt.IsZero() == false {
		t.Errorf("finalized_at = %v; blocked is not terminal, a human can still resume it", got.FinalizedAt)
	}

	// Several more cycles: it must not come back on its own.
	for i := 0; i < 3; i++ {
		f.clk.Advance(10 * time.Second)
		a.heartbeat()
		f.cycle()
	}
	if got := f.get(id); got.State != "blocked" {
		t.Errorf("state = %q after three more cycles, want blocked", got.State)
	}
	if n := a.runsOf("reboot"); n != 1 {
		t.Errorf("the handler ran %d times, want exactly 1", n)
	}
}

// §5.3's batched RENEW and §17 row 1's last clause: one Renew per worker
// covering every lease it holds, one transaction, and a RenewAck naming only
// the lease that was reaped and re-leased — while the other's lease_until
// advances inside that same transaction.
func TestBatchedRenewLosesOnlyTheReassignedLease(t *testing.T) {
	f := newFx(t)
	// A has room for two tasks; B for one.
	a := f.addWorker("A", map[string]int64{"cpu_milli": 2000}, map[string]string{"loaded": "true"}, true, true)
	// B blocks too, so `first` is genuinely live under B's lease while A renews
	// it — the case the ack has to distinguish, not a finished task.
	b := f.addWorker("B", oneCPU, nil, true, true)

	// first is leased at t0 (until t0+30s); second twenty seconds later (until
	// t0+50s), so one lease can expire without the other.
	first := f.submit("first", true, 3)
	f.cycle()
	a.waitRan("first")

	f.clk.Advance(20 * time.Second)
	a.heartbeat()
	b.heartbeat()
	second := f.submit("second", true, 3)
	f.cycle()
	a.waitRan("second")
	if got := f.get(second); got.LeaseOwner != testWorkerID("A") {
		t.Fatalf("second landed on %q, want A", got.LeaseOwner)
	}

	// `first` expired at t0+30; `second` runs until t0+50.
	f.clk.Advance(11 * time.Second) // t0+31
	a.heartbeat()
	b.heartbeat()
	f.cycle()                      // reap `first`, not_before = t0+32
	f.clk.Advance(2 * time.Second) // t0+33, past the attempt¹ backoff
	a.heartbeat()
	b.heartbeat()
	f.cycle() // admit and re-lease it to B (A's ledger still holds both)
	b.waitRan("first")
	if got := f.get(first); got.LeaseOwner != testWorkerID("B") || got.LeaseEpoch != 2 {
		t.Fatalf("first re-leased to %q at epoch %d, want B at epoch 2", got.LeaseOwner, got.LeaseEpoch)
	}

	// One Renew for both leases. (That it is *one transaction* is
	// TestOneRenewCoversEveryLeaseInOneTransaction; measuring it here would
	// race B's START and A's own Complete for the lease it is about to lose,
	// both of which this test exists to provoke.)
	a.w.RenewAll(f.ctx, f.clk.Now())

	// The lost one is cancelled locally; the kept one is not, and its lease is
	// extended — both decided in the one transaction.
	if ctx := a.taskCtx("first"); ctx.Err() == nil {
		t.Error("A kept running `first` after RenewAck named it lost")
	}
	if ctx := a.taskCtx("second"); ctx.Err() != nil {
		t.Errorf("A cancelled `second` too: %v; RenewAck.lost must name only the lease that went", ctx.Err())
	}
	if want := f.clk.Now().Add(sched.LeaseTTL); !f.get(second).LeaseUntil.Equal(want) {
		t.Errorf("second lease_until = %v, want %v (renewed in the same transaction)",
			f.get(second).LeaseUntil, want)
	}
	if f.get(first).LeaseOwner != testWorkerID("B") {
		t.Error("A's renew moved a lease it no longer owns")
	}

	// A's cancelled attempt still reports, and the fence refuses it.
	d := a.waitDone()
	if worker.Code(d.err) != "LEASE_LOST" {
		t.Errorf("A's report for the lost lease = %v (code %q), want LEASE_LOST", d.err, worker.Code(d.err))
	}
}

// §8.5: the budget is admission, not a scheduler of its own. Two tasks
// estimated at 60 do not both fit a 100 budget, and the one that does not stays
// pending with BUDGET_EXCEEDED on the row (Invariant VIII) until the window
// rolls — it is not failed, and it is not silently stuck.
func TestBudgetHoldsTheSecondTaskUntilTheWindowRolls(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: ptrInt64(2),
		BudgetMicro: ptrInt64(100), BudgetWindowMS: ptrInt64(60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	first := f.submitCost("first", 60)
	second := f.submitCost("second", 60)

	f.cycle()
	if got := f.get(first); got.State != "eligible" {
		t.Fatalf("first state = %q, want eligible", got.State)
	}
	got := f.get(second)
	if got.State != "pending" {
		t.Fatalf("second state = %q, want pending", got.State)
	}
	if got.Error.GetCode() != "BUDGET_EXCEEDED" {
		t.Errorf("second error = %v, want BUDGET_EXCEEDED on the row", got.Error)
	}
	if got.Error.GetRetryAfterMs() == 0 {
		t.Error("BUDGET_EXCEEDED carries no retry_after; §8.5 makes it the window reset")
	}

	f.clk.Advance(61 * time.Second)
	f.cycle()
	if got := f.get(second); got.State != "eligible" {
		t.Errorf("second state = %q after the window rolled, want eligible", got.State)
	} else if got.Error != nil {
		t.Errorf("ADMIT left the stale rejection %v on an admitted task", got.Error)
	}
}

func (f *fx) submitCost(label string, est int64) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"), Request: []byte(label),
		Requires: oneCPU, Idempotent: true, EstCostMicro: est, MaxAttempts: 3,
	})
	if err != nil {
		f.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

func ptrInt64(v int64) *int64 { return &v }

// §17 row 1 again, with the row live under the winner when the loser reports.
//
// TestStalledWorkerLosesTheRaceAndItsCommit lets B finish first, which means
// the row is already `succeeded` when A's Complete lands — and COMMIT's
// `state IN ('leased','running')` predicate refuses that on its own, with or
// without the fence. Deleting `lease_epoch=? AND lease_owner=?` from the
// statement leaves that test green, so as a gate for Invariant I it was
// jewelry. Here B is still running when A reports, so the fence is the only
// thing between A's result and B's task.
func TestALateCommitCannotLandOnALiveAttempt(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, map[string]string{"loaded": "true"}, true, true)
	b := f.addWorker("B", oneCPU, nil, true, true) // blocking too: B does not finish

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")

	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle() // reap: back to pending, epoch left at 1
	f.clk.Advance(2 * time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle() // admit and re-lease to B at epoch 2
	b.waitRan("job")

	// A wakes and commits its result. It is still inside its own handler's
	// idea of the task; nothing has told it the lease is gone.
	a.releaseAll()
	d := a.waitDone()
	if worker.Code(d.err) != "LEASE_LOST" {
		t.Fatalf("A's Complete against B's live lease = %v (code %q), want LEASE_LOST",
			d.err, worker.Code(d.err))
	}

	got := f.get(id)
	if got.LeaseOwner != testWorkerID("B") || got.LeaseEpoch != 2 {
		t.Errorf("owner/epoch = %s/%d, want B/2: A's commit moved the lease", got.LeaseOwner, got.LeaseEpoch)
	}
	if got.State == "succeeded" || !got.FinalizedAt.IsZero() {
		t.Errorf("state = %q finalized_at = %v; A finished a task it no longer owns and B is "+
			"still running it", got.State, got.FinalizedAt)
	}
	if got.Result != nil {
		t.Errorf("result = %q; the caller would be handed an answer computed from an "+
			"abandoned attempt", got.Result)
	}
	if n := f.countEvents(id, "COMPLETED"); n != 0 {
		t.Errorf("COMPLETED events = %d before anyone finished, want 0", n)
	}
}

// §5.3 fences PROGRESS under the same predicate as RENEW, and nothing tested
// it: an unfenced progress report is a stalled worker writing into the journal
// of an attempt that is now somebody else's, which is exactly the stream a
// caller is watching to decide whether the work is alive.
func TestProgressIsFencedLikeEveryOtherWorkerWrite(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")
	if code := f.progress(id, "A", 1, "half way"); code != "" {
		t.Fatalf("the lease holder's progress was refused with %q", code)
	}
	if n := f.countEvents(id, "PROGRESS"); n != 1 {
		t.Fatalf("PROGRESS events = %d, want 1", n)
	}

	// Same worker, an epoch it no longer holds.
	if code := f.progress(id, "A", 2, "still here"); code != "LEASE_LOST" {
		t.Errorf("progress at a stale epoch = %q, want LEASE_LOST", code)
	}
	// Right epoch, wrong owner: the epoch alone is 1 for every task's first
	// attempt, which is why §10 put worker_id on Progress.
	if code := f.progress(id, "B", 1, "not mine"); code != "LEASE_LOST" {
		t.Errorf("progress from a non-owner = %q, want LEASE_LOST", code)
	}
	if n := f.countEvents(id, "PROGRESS"); n != 1 {
		t.Errorf("PROGRESS events = %d, want still 1: a refused report must not journal", n)
	}
}

// progress sends one PROGRESS the way a worker does and returns the §4.2 code
// the coordinator refused it with, or "" if it landed.
func (f *fx) progress(id, worker string, epoch uint64, note string) string {
	f.t.Helper()
	worker = testWorkerID(worker)
	b, err := proto.Marshal(&fabricv0.Progress{
		TaskId: id, Epoch: epoch, WorkerId: worker, Note: note,
	})
	if err != nil {
		f.t.Fatalf("marshal progress: %v", err)
	}
	rb, err := f.bus.Request(f.ctx, bus.SubjProgress("home", worker), b, 5*time.Second)
	if err != nil {
		f.t.Fatalf("progress request: %v", err)
	}
	if len(rb) == 0 {
		return ""
	}
	var werr fabricv0.Error
	if err := proto.Unmarshal(rb, &werr); err != nil {
		f.t.Fatalf("unmarshal error reply: %v", err)
	}
	return werr.GetCode()
}

// complete reports an outcome the way a worker does, with the epoch and the
// worker id the test chooses rather than the ones a live handler happens to
// hold. §5.3's COMMIT fence is a predicate on three columns and a test that can
// only drive it through worker.Worker can never present two of the three.
func (f *fx) complete(id, worker string, epoch uint64, result string) string {
	f.t.Helper()
	worker = testWorkerID(worker)
	b, err := proto.Marshal(&fabricv0.Complete{
		TaskId: id, Epoch: epoch, WorkerId: worker,
		Outcome: &fabricv0.Complete_Result{Result: []byte(result)},
	})
	if err != nil {
		f.t.Fatalf("marshal complete: %v", err)
	}
	rb, err := f.bus.Request(f.ctx, bus.SubjComplete("home", worker), b, 5*time.Second)
	if err != nil {
		f.t.Fatalf("complete request: %v", err)
	}
	if len(rb) == 0 {
		return ""
	}
	var werr fabricv0.Error
	if err := proto.Unmarshal(rb, &werr); err != nil {
		f.t.Fatalf("unmarshal error reply: %v", err)
	}
	return werr.GetCode()
}

// The epoch half of §5.3's COMMIT fence, alone. Every other test of it puts the
// two attempts on two different workers, so `AND lease_owner=?` refuses the
// loser and deleting `AND lease_epoch=?` from tasks.go leaves the suite green —
// which is §17 row 3's gate testing something the row does not say. The reap is
// not "the task moved to another worker"; it is "the attempt is void", and the
// commonest fabric has one worker per capability, so the task comes back to the
// same process. A stalled goroutine there is holding a result for attempt 1
// while attempt 2 is running beside it under the same worker id, and the epoch
// is the only column that differs.
func TestACommitFromTheSameWorkerAtAStaleEpochIsRefused(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")
	if got := f.get(id); got.LeaseOwner != testWorkerID("A") || got.LeaseEpoch != 1 {
		t.Fatalf("after placement owner=%q epoch=%d, want A at epoch 1", got.LeaseOwner, got.LeaseEpoch)
	}

	// A stalls past its lease and the reaper voids attempt 1.
	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	f.cycle()
	if got := f.get(id); got.State != "pending" {
		t.Fatalf("after the lease expired state=%q, want pending (§5.3 REAP)", got.State)
	}

	// A's handler returns at last. The task cannot go back to A until it does:
	// the worker's own ledger still holds the reservation, so the placement in
	// between is refused. This is the ordinary shape of the bug — a slow
	// attempt finishes after the reaper gave up on it — and it is what leaves
	// A free to be given the same task again.
	f.clk.Advance(2 * time.Second)
	a.releaseAll()
	if d := a.waitDone(); worker.Code(d.err) != "LEASE_LOST" {
		t.Fatalf("attempt 1's late report = %v (code %q), want LEASE_LOST", d.err, worker.Code(d.err))
	}
	a.hold()
	a.heartbeat()
	f.cycle()
	a.waitRan("job")
	f.waitState(id, "running")
	if got := f.get(id); got.LeaseOwner != testWorkerID("A") || got.LeaseEpoch != 2 {
		t.Fatalf("after the reap owner=%q epoch=%d, want A at epoch 2", got.LeaseOwner, got.LeaseEpoch)
	}

	// The report attempt 1 would have sent if its process had not noticed:
	// right task, right worker, dead epoch, and attempt 2 running underneath.
	// The owner column matches, the state column matches; lease_epoch is the
	// only one that refuses.
	if code := f.complete(id, "A", 1, "stale"); code != "LEASE_LOST" {
		t.Errorf("a commit at epoch 1 while A holds epoch 2 = %q, want LEASE_LOST", code)
	}
	got := f.get(id)
	if got.State == "succeeded" || !got.FinalizedAt.IsZero() {
		t.Errorf("state = %q finalized_at = %v; the voided attempt finished the live one",
			got.State, got.FinalizedAt)
	}
	if string(got.Result) == "stale" {
		t.Error("the caller would be handed the result of an attempt the reaper voided")
	}
	if n := f.countEvents(id, "COMPLETED"); n != 0 {
		t.Errorf("COMPLETED events = %d before attempt 2 finished, want 0", n)
	}

	// And the live attempt still commits, so this is a fence and not a wall: a
	// COMMIT that refused everything would pass every assertion above.
	if code := f.complete(id, "A", 2, "live"); code != "" {
		t.Fatalf("the lease holder's own commit was refused with %q", code)
	}
	if got := f.get(id); got.State != "succeeded" || string(got.Result) != "live" {
		t.Errorf("state=%q result=%q, want succeeded/live", got.State, got.Result)
	}
}

// §5.1 draws blocked --approve/resume--> eligible, and until this stage nothing
// implemented it: the reaper parked every interrupted non-idempotent task and
// no code path anywhere could take one out again. The point of blocking rather
// than failing is that a human can still say "yes, it is safe" — which is worth
// nothing if saying so does not run the task.
func TestAResumedBlockedTaskRunsExactlyOnceMore(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, map[string]string{"loaded": "true"}, false, true)
	b := f.addWorker("B", oneCPU, nil, false, false)

	id := f.submit("reboot", false, 3)
	f.cycle()
	a.waitRan("reboot")

	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle()
	if got := f.get(id); got.State != "blocked" {
		t.Fatalf("state = %q, want blocked", got.State)
	}

	if err := f.st.Resume(f.clk.Now(), id); err != nil {
		t.Fatalf("resume: %v", err)
	}
	f.clk.Advance(time.Second)
	a.heartbeat()
	b.heartbeat()
	f.cycle()
	b.waitRan("reboot")
	if d := b.waitDone(); d.err != nil {
		t.Fatalf("B's Complete for the resumed task: %v", d.err)
	}

	got := f.get(id)
	if got.State != "succeeded" {
		t.Fatalf("state = %q, want succeeded", got.State)
	}
	if got.Attempt != 2 {
		t.Errorf("attempt = %d, want 2: the resume is the second attempt, not a fresh task", got.Attempt)
	}
	if n := a.runsOf("reboot") + b.runsOf("reboot"); n != 2 {
		t.Errorf("the handler ran %d times across both workers, want exactly 2 — the interrupted "+
			"one and the approved one", n)
	}
}

// §5.3's batched RENEW is a throughput claim, and the only way to check a claim
// about writes is to count them: one transaction per worker per tick no matter
// how many leases it holds. Per-task renew is one fsync per running task per
// 10 s, which is what caps a ledger near 20k running tasks.
//
// Nothing else writes while this measures: both handlers are parked, no lease
// is lost, and every earlier write has been waited for.
func TestOneRenewCoversEveryLeaseInOneTransaction(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", map[string]int64{"cpu_milli": 2000}, nil, true, true)

	first := f.submit("first", true, 3)
	f.cycle()
	a.waitRan("first")
	second := f.submit("second", true, 3)
	f.cycle()
	a.waitRan("second")
	f.waitState(first, "running")
	f.waitState(second, "running")

	f.clk.Advance(5 * time.Second)
	before := f.st.Txns()
	a.w.RenewAll(f.ctx, f.clk.Now())
	if n := f.st.Txns() - before; n != 1 {
		t.Errorf("a Renew covering two leases took %d write transactions, want 1; "+
			"per-task renew is one fsync per running task per tick (§5.3)", n)
	}
	want := f.clk.Now().Add(sched.LeaseTTL)
	for _, id := range []string{first, second} {
		if got := f.get(id).LeaseUntil; !got.Equal(want) {
			t.Errorf("lease_until = %v, want %v: one transaction still has to extend every "+
				"lease in it", got, want)
		}
	}
}

// TestAFailedRenewIsNotAcknowledged is the coordinator lying by silence rather
// than by omission. RenewAck carries only `lost`, so an empty ack means "all
// your leases are good for another TTL" — there is no shape in it for "I could
// not write anything". A coordinator whose ledger write failed and that replied
// anyway would push every worker's local deadline forward on the strength of a
// transaction that never happened, and the worker would keep running past a
// lease_until the reaper is measuring against the row it could not update: two
// workers on one task, which is Invariant I. Saying nothing lands in the
// worker's transport-failure branch, which is written for exactly this — hold
// what you have, abort at the grant you were given.
func TestAFailedRenewIsNotAcknowledged(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)
	a.heartbeat()
	f.submit("stuck", true, 3)
	f.cycle()
	a.waitRan("stuck")

	// The ledger is gone: every renew transaction from here on fails.
	if err := f.st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// Inside the lease. Nothing is aborted — the coordinator may still believe
	// this worker holds the row — but nothing is extended either.
	f.clk.Advance(worker.RenewEvery) // t0+10
	a.w.RenewAll(f.ctx, f.clk.Now())
	if err := a.taskCtx("stuck").Err(); err != nil {
		t.Fatalf("handler cancelled while its granted lease was still valid: %v", err)
	}

	// Past the lease_until the Assign granted (t0+30) and short of where a
	// bogus ack at t0+10 would have moved it (t0+40). The handler has to stop:
	// the reaper has already requeued this task.
	f.clk.Advance(25 * time.Second) // t0+35
	a.w.RenewAll(f.ctx, f.clk.Now())
	if err := a.taskCtx("stuck").Err(); err == nil {
		t.Error("the handler is still running past its granted lease_until: an unwritten renew " +
			"was acknowledged as a renewal, and the reaper has placed this task on another worker")
	}
}

// The window between the worker's clock and the coordinator's. A worker drops
// an attempt the moment its own lease_until passes (§5.3's Temporal rule — it
// stops rather than paying to spill a result nobody will accept) and says so
// with LEASE_LOST. The coordinator's reaper has not run yet, so the row is
// still leased at that epoch and the fenced write would land.
//
// Landing it is the bug. The worker's LEASE_LOST is "I have nothing to report",
// not "this attempt failed": it carries no Retryable, so recording it as the
// failure finalized an idempotent, retryable task at attempt 1 of 3 — with a
// reason that says the lease was lost, which is precisely the case §5.3 sends
// back to pending. The attempt is left alone and the reaper decides on the
// coordinator's own clock.
func TestAWorkerDroppingItsOwnExpiredLeaseDoesNotFailTheTask(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)

	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")
	f.waitState(id, "running")

	// Past the lease on the worker's clock, and RenewAll before any cycle: this
	// is the worker noticing first, which is the whole point of the window.
	f.clk.Advance(sched.LeaseTTL + time.Second)
	a.w.RenewAll(f.ctx, f.clk.Now())
	a.releaseAll()
	if d := a.waitDone(); worker.Code(d.err) != "LEASE_LOST" {
		t.Fatalf("the dropped attempt's Complete = %v (code %q), want LEASE_LOST: the "+
			"worker's fence is gone and the coordinator has to say so", d.err, worker.Code(d.err))
	}

	if got := f.get(id); got.State == "failed" {
		t.Fatalf("task is failed after the worker dropped its own lease (%v): it is "+
			"idempotent with 3 attempts and nothing has decided anything yet", got.Error)
	}

	// Now the coordinator's clock catches up and §5.3's three-way rule runs.
	// Retryable and idempotent means pending with a backoff, not failed.
	f.cycle()
	if got := f.get(id); got.State != "pending" {
		t.Fatalf("task is %q after the reap (%v), want pending: §5.3 sends a retryable "+
			"idempotent attempt back to the queue", got.State, got.Error)
	}
	if got := f.get(id); got.Attempt != 1 {
		t.Errorf("attempt = %d after one lost lease, want 1", got.Attempt)
	}

	// And it really does run again, on the same worker, once the backoff is up.
	// The heartbeat is because time moved: §6's advert bucket has a 15 s TTL and
	// this test has skipped past two minutes of it.
	f.clk.Advance(2 * time.Minute)
	a.heartbeat()
	f.cycle()
	a.waitRan("job")
	f.waitState(id, "succeeded")
}
