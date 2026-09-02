package sched_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// §8's attribute rule is "exact or >=", and both halves matter: a string
// constraint that matched numerically would place model=qwen3 on qwen30, and a
// numeric one that matched exactly would refuse a 48 GB card to a task asking
// for 24.
func TestAttrsMatchIsExactOrAtLeast(t *testing.T) {
	have := map[string]string{"model": "qwen3.6", "vram_gb": "48", "loaded": "true"}
	for _, c := range []struct {
		name string
		want map[string]string
		ok   bool
		why  string
	}{
		{"no constraints", nil, true, "an unconstrained task takes any provider of the capability"},
		{"exact string", map[string]string{"model": "qwen3.6"}, true, ""},
		{"different string", map[string]string{"model": "qwen3.5"}, false,
			"a different model is a different answer, not a smaller one"},
		{"numeric floor met", map[string]string{"vram_gb": "24"}, true,
			"Needs(vram_gb,24) means at least 24"},
		{"numeric floor exceeded by the ask", map[string]string{"vram_gb": "80"}, false, ""},
		{"numeric equal", map[string]string{"vram_gb": "48"}, true, ""},
		{"missing key", map[string]string{"quant": "q4"}, false,
			"an attribute the provider never advertised is not satisfied by silence"},
		{"one of two fails", map[string]string{"model": "qwen3.6", "vram_gb": "80"}, false,
			"every constraint has to hold, not any"},
	} {
		if got := sched.AttrsMatch(have, c.want); got != c.ok {
			t.Errorf("AttrsMatch(%v, %v) = %v, want %v: %s", have, c.want, got, c.ok, c.why)
		}
	}

	// CapOf is the same predicate plus the name, and it is what both Submit and
	// placement ask, so the two cannot disagree about which capability a task is
	// for.
	ad := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "qwen3.6"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "gemma3"}},
	}}
	if c := sched.CapOf(ad, "llm.generate", map[string]string{"model": "gemma3"}); c.GetAttrs()["model"] != "gemma3" {
		t.Errorf("CapOf picked %v, want the capability whose attrs match", c.GetAttrs())
	}
	if c := sched.CapOf(ad, "llm.generate", map[string]string{"model": "llama"}); c != nil {
		t.Errorf("CapOf matched %v on a model nobody advertises", c.GetAttrs())
	}
	if c := sched.CapOf(ad, "llm.embed", nil); c != nil {
		t.Error("CapOf matched a capability of another name")
	}
}

// A request_fp mismatch is not a near miss: the two sides disagree about the
// shape of the request. Sending it anyway is how a reused field number becomes
// a wrong answer instead of an error (§10), so the worker is not a candidate at
// all and the task waits for one that agrees.
func TestAFingerprintMismatchIsNotACandidate(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, false)
	// The worker is redeployed against a changed schema: same capability name,
	// different fingerprint.
	if err := a.w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: true, RequestFp: []byte("fp-v2"),
	}, a.handle); err != nil {
		t.Fatalf("register: %v", err)
	}
	a.heartbeat()

	id := f.submit("job", true, 3)
	f.cycle()
	if got := f.get(id); got.State != "eligible" || got.LeaseOwner != "" {
		t.Fatalf("state=%q owner=%q, want it left eligible: the only worker speaks another schema",
			got.State, got.LeaseOwner)
	}

	// Agreement restores placement, which is what proves the fingerprint was
	// the reason and not something else about the worker.
	if err := a.w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: true, RequestFp: []byte("fp"),
	}, a.handle); err != nil {
		t.Fatalf("register: %v", err)
	}
	a.heartbeat()
	f.cycle()
	a.waitRan("job")
}

// Invariant II: the worker's ledger is what a placement has to fit, and the
// coordinator's copy of it is rebuilt from leased/running rows every cycle and
// never carried across cycles. A second task must not be placed on a worker
// whose whole capacity is already promised, even in the same cycle where the
// first one was placed and no heartbeat has reported the change yet.
func TestOneWorkerTakesOneTaskAtATime(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true) // blocking: it never frees up

	first := f.submit("first", true, 3)
	second := f.submit("second", true, 3)
	f.cycle()
	a.waitRan("first")

	leased := 0
	for _, id := range []string{first, second} {
		if s := f.get(id).State; s == "leased" || s == "running" {
			leased++
		}
	}
	if leased != 1 {
		t.Fatalf("%d of 2 tasks were leased onto a worker with room for one", leased)
	}
	if got := f.get(second); got.State != "eligible" {
		t.Errorf("second state = %q, want eligible: it waits for capacity, it does not fail", got.State)
	}
	if got := a.w.Ledger().Held(); got != 1 {
		t.Errorf("the worker's ledger holds %d reservations, want 1", got)
	}

	// And it is still not placed after another cycle, because the reservation
	// is re-derived rather than forgotten.
	f.clk.Advance(5 * time.Second)
	a.heartbeat()
	f.cycle()
	if got := f.get(second); got.State != "eligible" {
		t.Errorf("second state = %q on the next cycle, want eligible", got.State)
	}
}

// §16's liveness rule: a worker is dead to placement 15 s after its last
// heartbeat. The boundary is the whole value of the number — placing on a
// worker that has been silent for longer than the reap interval means the task
// is leased to a process that may already be gone, and only the 30 s lease
// expiry recovers it.
func TestPlacementStopsAtFifteenSecondsOfSilence(t *testing.T) {
	for _, c := range []struct {
		silence time.Duration
		placed  bool
	}{
		{14 * time.Second, true},
		{16 * time.Second, false},
	} {
		t.Run(c.silence.String(), func(t *testing.T) {
			f := newFx(t)
			f.addWorker("A", oneCPU, nil, true, false) // heartbeats once, in Serve
			id := f.submit("job", true, 3)
			f.clk.Advance(c.silence)
			f.cycle()

			got := f.get(id).State
			if placed := got != "eligible"; placed != c.placed {
				t.Errorf("after %v of silence state = %q (placed=%v), want placed=%v",
					c.silence, got, placed, c.placed)
			}
		})
	}
}

// §5.1: max_running is the queue's own gate and it counts what is already
// committed, not only what is running. A task that is eligible has been
// dispatched as far as the queue is concerned, so counting only leased rows
// would let a whole batch through the gate in one cycle and only discover the
// limit at placement.
func TestMaxRunningHoldsTheRestOfTheBatchWithAReason(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: ptrInt64(1)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	ids := []string{f.submit("a", true, 3), f.submit("b", true, 3), f.submit("c", true, 3)}
	f.cycle() // no workers: nothing can be leased, so `eligible` is all there is

	eligible, held := 0, 0
	for _, id := range ids {
		got := f.get(id)
		switch got.State {
		case "eligible":
			eligible++
		case "pending":
			held++
			if got.Error.GetCode() != "ADMISSION_REJECTED" {
				t.Errorf("held task carries %v, want ADMISSION_REJECTED: a task stuck for a "+
					"policy reason says which one (Invariant VIII)", got.Error)
			}
			if !got.Error.GetRetryable() {
				t.Error("ADMISSION_REJECTED is backpressure, not a failure: it must be retryable")
			}
			if !got.FinalizedAt.IsZero() {
				t.Error("a held task was finalized; it is waiting, not finished")
			}
		default:
			t.Errorf("unexpected state %q", got.State)
		}
	}
	if eligible != 1 || held != 2 {
		t.Fatalf("%d eligible and %d held, want 1 and 2 at max_running=1", eligible, held)
	}

	// The gate does not open just because a cycle passed: the eligible one is
	// still occupying the only slot.
	f.clk.Advance(5 * time.Second)
	f.cycle()
	if n := countState(f, ids, "eligible"); n != 1 {
		t.Errorf("%d eligible after a second cycle, want 1", n)
	}
}

func countState(f *fx, ids []string, state string) int {
	n := 0
	for _, id := range ids {
		if f.get(id).State == state {
			n++
		}
	}
	return n
}

// §8.5, the half that only a retry can show: admission re-applies to a retrying
// task (max_running and the quota are about what is in flight now), but the
// money is not charged again. A retry is the same work; charging per attempt
// let three attempts of one task consume a window sized for three tasks, and
// the correction from Complete.cost_micro subtracts one estimate, not three.
func TestARetryIsAdmittedAgainButNotChargedAgain(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: ptrInt64(10),
		BudgetMicro: ptrInt64(100), BudgetWindowMS: ptrInt64(600_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	id := f.submitCost("job", 60)
	f.cycle()
	if got := f.get(id); got.State != "eligible" {
		t.Fatalf("state = %q, want eligible (60 of a 100 budget)", got.State)
	}

	// It is leased and fails retryably, which is the §5.1 edge back to pending.
	epoch, err := f.st.Lease(f.clk.Now(), id, "A", f.clk.Now().Add(sched.LeaseTTL), oneCPU)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if err := f.st.Fail(f.clk.Now(), id, epoch, "A",
		&fabricv0.Error{Code: "TIMEOUT", Retryable: true}, true, time.Second); err != nil {
		t.Fatalf("fail: %v", err)
	}

	f.clk.Advance(2 * time.Second) // past the backoff
	f.cycle()
	if got := f.get(id); got.State != "eligible" {
		t.Fatalf("retry state = %q, want eligible: a retry goes through admission again", got.State)
	}

	// 60 spent, so a 40 task still fits the window. If the retry had been
	// charged a second time the total would be 120 and this would be held.
	next := f.submitCost("next", 40)
	f.cycle()
	if got := f.get(next); got.State != "eligible" {
		t.Errorf("a 40 task was %q with 60 of a 100 budget spent (error %v); "+
			"the retry was charged twice", got.State, got.Error)
	}
}

// The other half of §17 row 1, and the one that isolates the epoch predicate:
// the reaped task is handed back to the SAME worker. lease_owner matches on
// both attempts, so only `AND lease_epoch=?` can tell the abandoned attempt's
// result from the live one's. Delete it and the stale answer overwrites the
// running attempt.
func TestAStaleAttemptOnTheSameWorkerIsRefusedByTheEpochAlone(t *testing.T) {
	f := newFx(t)
	a := newStubbornWorker(f, "A")

	id := f.submit("job", true, 3)
	f.cycle()
	if n := a.waitEntered(); n != 1 {
		t.Fatalf("first handler = attempt %d, want 1", n)
	}
	if got := f.get(id); got.LeaseOwner != "A" || got.LeaseEpoch != 1 {
		t.Fatalf("owner=%q epoch=%d, want A at epoch 1", got.LeaseOwner, got.LeaseEpoch)
	}

	// The lease expires. The handler does not stop — it is inside work that
	// does not watch its context, which is the case the fence exists for.
	f.clk.Advance(31 * time.Second)
	a.heartbeat()
	f.cycle()
	if got := f.get(id); got.State != "pending" {
		t.Fatalf("state = %q after the lease expired, want pending", got.State)
	}
	// The renew tells A the lease is gone, so its ledger frees the capacity and
	// the same worker can take the task again.
	a.w.RenewAll(f.ctx, f.clk.Now())

	f.clk.Advance(2 * time.Second)
	a.heartbeat()
	f.cycle()
	if n := a.waitEntered(); n != 2 {
		t.Fatalf("second handler = attempt %d, want 2", n)
	}
	got := f.get(id)
	if got.LeaseOwner != "A" || got.LeaseEpoch != 2 {
		t.Fatalf("owner=%q epoch=%d, want A again at epoch 2 — this test is only "+
			"about the epoch, so the owner has to be the same", got.LeaseOwner, got.LeaseEpoch)
	}

	// Now the abandoned attempt finishes and reports. Same worker id, same task,
	// one epoch behind.
	a.release(1)
	if err := a.waitDone(); worker.Code(err) != "LEASE_LOST" {
		t.Errorf("the stale attempt's Complete = %v (code %q), want LEASE_LOST",
			err, worker.Code(err))
	}
	if got := f.get(id); string(got.Result) == "attempt-1" {
		t.Fatal("the abandoned attempt's result overwrote the running attempt's task")
	}
	if got := f.get(id).State; got != "running" && got != "leased" {
		t.Errorf("state = %q, want the second attempt still in flight", got)
	}

	// And the live attempt still commits normally.
	a.release(2)
	if err := a.waitDone(); err != nil {
		t.Fatalf("the live attempt's Complete: %v", err)
	}
	got = f.get(id)
	if got.State != "succeeded" || string(got.Result) != "attempt-2" {
		t.Errorf("state=%q result=%q, want succeeded with the live attempt's answer",
			got.State, got.Result)
	}
	if n := f.countEvents(id, "COMPLETED"); n != 1 {
		t.Errorf("COMPLETED events = %d, want exactly 1", n)
	}
}

// stubbornWorker's handler ignores cancellation entirely, so an attempt whose
// lease was reaped is still running when the next one starts. tw's handler
// returns on ctx.Done, which never produces two live attempts of one task.
type stubbornWorker struct {
	f  *fx
	w  *worker.Worker
	mu sync.Mutex
	n  int
	// gates are per attempt, because both attempts of one task carry the same
	// payload: the handler cannot tell them apart by their request.
	gates   map[int]chan struct{}
	entered chan int
	done    chan error
}

func newStubbornWorker(f *fx, id string) *stubbornWorker {
	f.t.Helper()
	s := &stubbornWorker{f: f, gates: map[int]chan struct{}{},
		entered: make(chan int, 4), done: make(chan error, 4)}
	s.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: id, Node: id, BootID: "boot", Total: oneCPU,
		MaxConcurrency: 4, Now: f.clk.Now, Log: quiet(),
		OnDone: func(task string, err error) { s.done <- err },
	})
	if err := s.w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: true, RequestFp: []byte("fp"),
	}, s.handle); err != nil {
		f.t.Fatalf("register: %v", err)
	}
	if err := s.w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve: %v", err)
	}
	f.t.Cleanup(func() {
		s.releaseAll()
		s.w.Close()
	})
	return s
}

func (s *stubbornWorker) handle(ctx context.Context, req []byte) ([]byte, error) {
	s.mu.Lock()
	s.n++
	n := s.n
	g := make(chan struct{})
	s.gates[n] = g
	s.mu.Unlock()
	s.entered <- n
	<-g
	return []byte("attempt-" + strconv.Itoa(n)), nil
}

func (s *stubbornWorker) release(n int) {
	s.mu.Lock()
	g := s.gates[n]
	delete(s.gates, n)
	s.mu.Unlock()
	if g != nil {
		close(g)
	}
}

func (s *stubbornWorker) releaseAll() {
	s.mu.Lock()
	gs := s.gates
	s.gates = map[int]chan struct{}{}
	s.mu.Unlock()
	for _, g := range gs {
		close(g)
	}
}

func (s *stubbornWorker) waitEntered() int {
	s.f.t.Helper()
	select {
	case n := <-s.entered:
		return n
	case <-time.After(5 * time.Second):
		s.f.t.Fatal("no handler started")
		return 0
	}
}

func (s *stubbornWorker) waitDone() error {
	s.f.t.Helper()
	select {
	case err := <-s.done:
		return err
	case <-time.After(5 * time.Second):
		s.f.t.Fatal("no attempt reported")
		return fmt.Errorf("unreachable")
	}
}

func (s *stubbornWorker) heartbeat() {
	s.f.t.Helper()
	if err := s.w.Heartbeat(s.f.ctx, s.f.clk.Now()); err != nil {
		s.f.t.Fatalf("heartbeat: %v", err)
	}
}
