package sched_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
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
	if c := sched.CapOf(ad, "llm.generate", map[string]string{"model": "gemma3"}, nil); c.GetAttrs()["model"] != "gemma3" {
		t.Errorf("CapOf picked %v, want the capability whose attrs match", c.GetAttrs())
	}
	if c := sched.CapOf(ad, "llm.generate", map[string]string{"model": "llama"}, nil); c != nil {
		t.Errorf("CapOf matched %v on a model nobody advertises", c.GetAttrs())
	}
	if c := sched.CapOf(ad, "llm.embed", nil, nil); c != nil {
		t.Error("CapOf matched a capability of another name")
	}
}

// When nothing matching is resident, CapOf takes the cheapest reload. assign()
// takes one instance per worker, so score() only ever compares across workers —
// and on a node where every model is behind one llama-swap (Invariant XI), the
// choice between two cold models is made here or nowhere. Without the tiebreak
// it was made by the order the adapter happened to build its advert in, which
// is llama-swap's config file order: a 60 s reload picked over a 10 s one
// because it was written first.
func TestCapOfTakesTheCheapestReloadWhenNothingIsResident(t *testing.T) {
	cold := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "huge", "swap_cost_s": "60"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "small", "swap_cost_s": "10"}},
	}}
	if got := sched.CapOf(cold, "llm.generate", nil, nil).GetAttrs()["model"]; got != "small" {
		t.Errorf("CapOf picked %q out of a cold advert, want small: 10 s of reload beats "+
			"60 s, and config order is not a placement decision", got)
	}

	// Residency still wins outright, however it is ordered and whatever the
	// reload would have cost: §8.1 prices a swap at up to 15 points and pays 50
	// for a model already in VRAM.
	resident := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "small", "swap_cost_s": "10"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "huge", "swap_cost_s": "60", "loaded": "true"}},
	}}
	if got := sched.CapOf(resident, "llm.generate", nil, nil).GetAttrs()["model"]; got != "huge" {
		t.Errorf("CapOf picked %q, want the resident huge: a model already in VRAM costs "+
			"no reload at all", got)
	}

	// An advert that prices nothing charges every entry the same unknown cost,
	// exactly as score() charges it, so nothing is reordered under a config
	// with no evict_costs at all.
	unpriced := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "first"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "second"}},
	}}
	if got := sched.CapOf(unpriced, "llm.generate", nil, nil).GetAttrs()["model"]; got != "first" {
		t.Errorf("CapOf reordered an advert that prices nothing, picking %q", got)
	}

	// But an instance that priced nothing does not beat one that declared a
	// cost. "Nobody told us" is not the claim "free", and reading it as zero
	// rewarded the entry that gave placement the least information: on this
	// machine llama-swap prices 4 of 7 models, so the three silent ones would
	// win every cold contest against an honestly declared 10 s reload.
	mixed := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "silent"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "declared", "swap_cost_s": "10"}},
	}}
	if got := sched.CapOf(mixed, "llm.generate", nil, nil).GetAttrs()["model"]; got != "declared" {
		t.Errorf("CapOf picked %q, want the model that declared 10 s: an unpriced instance "+
			"is charged the worst case, not nothing", got)
	}
	// The same for a swap_cost_s that is there but not a number: a garbage
	// value is no more information than an absent one.
	garbage := &fabricv0.Advert{Caps: []*fabricv0.Capability{
		{Name: "llm.generate", Attrs: map[string]string{"model": "junk", "swap_cost_s": "fast"}},
		{Name: "llm.generate", Attrs: map[string]string{"model": "declared", "swap_cost_s": "10"}},
	}}
	if got := sched.CapOf(garbage, "llm.generate", nil, nil).GetAttrs()["model"]; got != "declared" {
		t.Errorf("CapOf picked %q on an unparseable swap_cost_s, want declared", got)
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
	// Two units let the retried attempt overlap the abandoned syscall without
	// pretending the old one's physical reservation disappeared on lease loss.
	a := newStubbornWorkerWithTotal(f, "A", map[string]int64{"cpu_milli": 2000})

	id := f.submit("job", true, 3)
	f.cycle()
	if n := a.waitEntered(); n != 1 {
		t.Fatalf("first handler = attempt %d, want 1", n)
	}
	if got := f.get(id); got.LeaseOwner != testWorkerID("A") || got.LeaseEpoch != 1 {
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
	// The renew tells A the lease is gone. Its authority is withdrawn, while its
	// physical reservation remains until the stubborn handler exits.
	a.w.RenewAll(f.ctx, f.clk.Now())

	f.clk.Advance(2 * time.Second)
	a.heartbeat()
	f.cycle()
	if n := a.waitEntered(); n != 2 {
		t.Fatalf("second handler = attempt %d, want 2", n)
	}
	got := f.get(id)
	if got.LeaseOwner != testWorkerID("A") || got.LeaseEpoch != 2 {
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
	return newStubbornWorkerWithTotal(f, id, oneCPU)
}

func newStubbornWorkerWithTotal(f *fx, id string, total map[string]int64) *stubbornWorker {
	f.t.Helper()
	workerID := testWorkerID(id)
	s := &stubbornWorker{f: f, gates: map[int]chan struct{}{},
		entered: make(chan int, 4), done: make(chan error, 4)}
	s.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: workerID, Node: id, BootID: "boot", Total: total,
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

// §8's RESERVE step walks the candidate list, and every refusal costs up to
// assignTimeout. A lease dated from the top of the cycle would hand the worker
// that finally accepts a lease that is already partly spent — and the shortfall
// grows with the number of refusals, so the lease is shortest exactly when the
// cluster is busiest. The worker renews on a third of the TTL it was told
// (§16), so the fence would start firing on live work.
func TestTheLeaseRunsFromTheGrantNotTheTopOfTheCycle(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true)
	// A better-scoring candidate (residency, §8) that spends 3 s refusing.
	f.refuses("SLOW", map[string]string{"loaded": "true"}, 3*time.Second, "ADMISSION_REJECTED")

	start := f.clk.Now()
	id := f.submit("job", true, 3)
	f.cycle()
	a.waitRan("job")

	got := f.get(id)
	if got.LeaseOwner != testWorkerID("A") {
		t.Fatalf("lease owner = %q, want A: SLOW refuses everything", got.LeaseOwner)
	}
	want := start.Add(3 * time.Second).Add(sched.LeaseTTL)
	if !got.LeaseUntil.Equal(want) {
		t.Errorf("lease_until = %v, want %v: the lease is short by the time the refusal "+
			"took, so the worker is fenced %v before its own renew is due",
			got.LeaseUntil, want, want.Sub(got.LeaseUntil))
	}
}

// refuses registers a worker that is a valid candidate in the store but answers
// every Assign with the refusal code, after burning d of the test's clock. It
// is the slow, over-subscribed peer §8's candidate walk exists for.
func (f *fx) refuses(id string, attrs map[string]string, d time.Duration, code string) {
	f.t.Helper()
	workerID := testWorkerID(id)
	ad := &fabricv0.Advert{
		WorkerId: workerID, Node: id, BootId: "boot", MaxConcurrency: 4,
		Total: &fabricv0.Resources{Units: oneCPU},
		Caps: []*fabricv0.Capability{{
			Name: "test.echo", Attrs: attrs, Requires: &fabricv0.Resources{Units: oneCPU},
			Idempotent: true, RequestFp: []byte("fp"),
		}},
	}
	if err := f.st.UpsertWorker(f.clk.Now(), ad); err != nil {
		f.t.Fatalf("upsert %s: %v", id, err)
	}
	sub, err := f.bus.Subscribe(bus.SubjAssign("home", workerID), "", func(m bus.Msg) {
		var a fabricv0.Assign
		if err := proto.Unmarshal(m.Data, &a); err != nil {
			f.t.Errorf("assign: %v", err)
			return
		}
		f.clk.Advance(d)
		b, err := proto.Marshal(&fabricv0.AssignAck{
			TaskId: a.GetTaskId(), Epoch: a.GetEpoch(), Accepted: false,
			Error: &fabricv0.Error{Code: code, Retryable: true},
		})
		if err != nil {
			f.t.Errorf("ack: %v", err)
			return
		}
		m.Reply(b)
	})
	if err != nil {
		f.t.Fatalf("subscribe %s: %v", id, err)
	}
	f.t.Cleanup(func() { sub.Unsubscribe() })
}

// §8's sort is what chooses, and it has to be — not the order the workers came
// out of the table in. The resident worker here is named Z so it loses every
// tie-break available: alphabetical order, insertion order, and the stable
// sort's own bias. If the residency term were dropped tomorrow this task would
// land on A, and A is a cold model swap (40-60 s) on a 5 s call.
func TestResidencyPicksTheWorkerAnUnscoredPlacementWouldNot(t *testing.T) {
	f := newFx(t)
	f.addWorker("A", oneCPU, nil, true, true)
	z := f.addWorker("Z", oneCPU, map[string]string{"loaded": "true"}, true, true)

	id := f.submit("job", true, 3)
	f.cycle()
	z.waitRan("job")

	if got := f.get(id).LeaseOwner; got != testWorkerID("Z") {
		t.Errorf("lease owner = %q, want Z: the only thing separating the two workers is "+
			"§8's residency term, and Z is last in every other order", got)
	}
}

// §7's quota is the other half of the admission gate and the one with no
// coverage: max_running counts tasks, the quota counts RESOURCES, and a queue
// allowed four slots of 24 GiB each is not the same policy as a queue allowed
// 24 GiB. It is charged against eligible rows as well as leased ones, because
// an admitted task is a dispatch already committed — counting only what is
// leased would let a whole backlog through admission and discover the quota at
// placement, where the only thing left to do is leave the task eligible with no
// reason on the row.
func TestAQueueQuotaHoldsTheNextTaskAndSaysSo(t *testing.T) {
	f := newFx(t)
	// Room for exactly one task's worth of CPU, and no max_running at all, so
	// nothing but the quota can be the reason.
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, Quota: oneCPU}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	first := f.submit("a", true, 3)
	second := f.submit("b", true, 3)
	f.cycle() // no workers: admission is all that runs

	if got := f.get(first); got.State != "eligible" {
		t.Fatalf("first state = %q, want eligible: it fits the quota on its own", got.State)
	}
	got := f.get(second)
	if got.State != "pending" {
		t.Fatalf("second state = %q, want pending: the quota is already spent", got.State)
	}
	if got.Error.GetCode() != "ADMISSION_REJECTED" || !got.Error.GetRetryable() {
		t.Errorf("held task carries %v, want a retryable ADMISSION_REJECTED", got.Error)
	}
	if !strings.Contains(got.Error.GetMessage(), "quota") {
		t.Errorf("reason = %q; it has to name the quota, or an operator cannot tell it from "+
			"max_running and will raise the wrong limit", got.Error.GetMessage())
	}
	if n := f.countEvents(second, "HELD"); n != 1 {
		t.Errorf("HELD events = %d, want 1: the refusal is in the journal, not only in the row", n)
	}

	// And the quota is about what is in flight, not a lifetime allowance: the
	// second task goes through once the first is out of the way.
	if _, _, err := f.st.Cancel(f.clk.Now(), first, "operator changed their mind"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	f.clk.Advance(5 * time.Second)
	f.cycle()
	if got := f.get(second); got.State != "eligible" {
		t.Errorf("second state = %q after the first was cancelled, want eligible: the quota "+
			"counts live work, and holding it forever would be a leak", got.State)
	}
}

// §9.2's START is fenced against a lease the placing cycle has not finished
// writing yet: the coordinator sends the Assign from inside place(), and the
// worker answers by starting the handler and reporting STARTED at once. If that
// report were applied on the bus goroutine it would race the LEASE row it is
// fenced against, and the worker would be told LEASE_LOST for a lease it is
// holding — an attempt killed by nothing but the coordinator's own write order.
// The inbound funnel (Coordinator.serial) is what makes that an ordering: the
// message is applied on the cycle goroutine, so it cannot overtake the cycle.
//
// The racer here reports STARTED the instant the ack is out, which is the worst
// case a real worker can produce and is strictly earlier than the store write
// that place() is about to do.
func TestAStartReportedTheInstantTheAssignIsAckedIsNotFencedOut(t *testing.T) {
	f := newFx(t)
	started := make(chan error, 1)
	f.racesStart("R", started)

	id := f.submit("job", true, 3)
	f.cycle()

	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("START answered %v; the worker began an attempt it holds the lease for", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the coordinator never answered START")
	}
	f.waitState(id, "running")
}

// racesStart registers a candidate that accepts every Assign and sends its
// START before it does anything else, forwarding the coordinator's answer.
func (f *fx) racesStart(id string, out chan<- error) {
	f.t.Helper()
	workerID := testWorkerID(id)
	ad := &fabricv0.Advert{
		WorkerId: workerID, Node: id, BootId: "boot", MaxConcurrency: 4,
		Total: &fabricv0.Resources{Units: oneCPU},
		Caps: []*fabricv0.Capability{{
			Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
			Idempotent: true, RequestFp: []byte("fp"),
		}},
	}
	if err := f.st.UpsertWorker(f.clk.Now(), ad); err != nil {
		f.t.Fatalf("upsert %s: %v", id, err)
	}
	sub, err := f.bus.Subscribe(bus.SubjAssign("home", workerID), "", func(m bus.Msg) {
		var a fabricv0.Assign
		if err := proto.Unmarshal(m.Data, &a); err != nil {
			f.t.Errorf("assign: %v", err)
			return
		}
		// The producer's half of §10's lease_ms. A real worker dates its own
		// deadline from this and from nothing else — lease_until is this
		// coordinator's clock — so a coordinator that stops sending the grant
		// leaves every worker on the fleet unable to expire an attempt, which
		// is Invariant XII's second half off with no error anywhere. Asserted
		// on the wire here because it is the one place the value this package
		// puts on an Assign can be read.
		if want := uint64(sched.LeaseTTL / time.Millisecond); a.GetLeaseMs() != want {
			f.t.Errorf("Assign.lease_ms = %d, want %d (sched.LeaseTTL): the worker has nothing else "+
				"to measure its own deadline with, so it would hold this attempt forever",
				a.GetLeaseMs(), want)
		}
		ack, err := proto.Marshal(&fabricv0.AssignAck{
			TaskId: a.GetTaskId(), Epoch: a.GetEpoch(), Accepted: true,
		})
		if err != nil {
			f.t.Errorf("ack: %v", err)
			return
		}
		m.Reply(ack)
		start, err := proto.Marshal(&fabricv0.Start{
			TaskId: a.GetTaskId(), Epoch: a.GetEpoch(), WorkerId: workerID,
		})
		if err != nil {
			f.t.Errorf("start: %v", err)
			return
		}
		rep, err := f.bus.Request(f.ctx, bus.SubjStart("home", workerID), start, 5*time.Second)
		if err != nil {
			out <- err
			return
		}
		var werr fabricv0.Error
		if len(rep) > 0 {
			if err := proto.Unmarshal(rep, &werr); err != nil {
				out <- err
				return
			}
			out <- fmt.Errorf("%s: %s", werr.GetCode(), werr.GetMessage())
			return
		}
		out <- nil
	})
	if err != nil {
		f.t.Fatalf("subscribe %s: %v", id, err)
	}
	f.t.Cleanup(func() { sub.Unsubscribe() })
}

// TestASupersededCoordinatorStopsPlacing is the one refusal that is not "try
// the next candidate". STALE_COORDINATOR is a worker asserting, from the
// coord_epoch it read out of FABRIC_CELLS, that this instance has been
// superseded (Invariant XV) — so every other candidate will refuse identically,
// and walking them spends the rest of the 2.5 s placement budget on the one
// goroutine every worker's RENEW is queued behind. Worse, a candidate that has
// NOT yet heard from the new leader would accept: the deposed coordinator would
// place work the current one knows nothing about, which is the split brain the
// epoch exists to prevent, reached through the refusal that warned about it.
func TestASupersededCoordinatorStopsPlacing(t *testing.T) {
	f := newFx(t)
	// The better-scoring candidate has seen a higher coord_epoch. A is behind
	// it in the walk and has not: it would take the task.
	f.refuses("STALE", map[string]string{"loaded": "true"}, 0, "STALE_COORDINATOR")
	a := f.addWorker("A", oneCPU, nil, true, false)

	id := f.submit("job", true, 3)
	err := f.co.CycleNow(f.ctx)
	if err == nil {
		t.Fatal("the pass reported success after being told this coordinator is superseded")
	}
	if !strings.Contains(err.Error(), "superseded") {
		t.Fatalf("cycle = %v, want the pass to end because a worker refused this coordinator", err)
	}
	if got := f.get(id); got.State != "eligible" || got.LeaseOwner != "" {
		t.Errorf("task is %s on %q; a superseded coordinator placed work: the pass walked on "+
			"to a candidate that had not yet heard from the current leader",
			got.State, got.LeaseOwner)
	}
	if n := a.runsOf("job"); n != 0 {
		t.Errorf("A ran the task %d times", n)
	}
}

// The reservation has to be the scored instance's, not the one Submit happened
// to resolve. A worker advertises several instances of one capability — §15.1's
// mac offers two llm.generate models, adapters/llamaswap one per model in
// llama-swap's config — and the instance placement picks a cycle later is not
// necessarily the one that answered at Submit: residency changes, and the
// task's requires_json is a snapshot frozen at Submit.
//
// Filtering, Assign.Reserve and reserved_json were all reading that snapshot
// while cap_attrs named a different entry. The worker then loads 20 GiB of
// weights against a 4 GiB booking, and llama-swap — the one VRAM arbiter on the
// node (Invariant XI) — evicts work the fabric still believes is resident.
func TestTheReservationIsTheScoredInstancesNotTheSubmitSnapshot(t *testing.T) {
	f := newFx(t)
	const small, big = 4 * gib, 20 * gib
	w := f.addTwoModelWorker("gpu0", 24*gib, small, big)

	// The snapshot is `small`: a caller that resolved the capability while the
	// small model was the resident one. `big` is what is loaded now, so §8.1's
	// residency term is what placement scores.
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "interactive", Capability: "llm.generate", RequestFP: []byte("fp"),
		Request: []byte("job"), Requires: map[string]int64{"vram_bytes": small},
		Idempotent: true, MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	f.cycle()
	w.waitRan("job")
	f.waitState(id, "running")

	got := f.get(id)
	// cap_attrs travels on the Assign and is not a column, so the handler's own
	// context is where the choice is readable.
	if placed := w.taskPlaced("job")["model"]; placed != "big" {
		t.Fatalf("placement chose model=%q, want big: it is the resident one", placed)
	}
	if n := got.Reserved["vram_bytes"]; n != big {
		t.Errorf("reserved_json books %d bytes for an attempt running the %d-byte model: "+
			"the coordinator's free capacity is derived from this column every cycle, so "+
			"under-booking here is a second task placed on VRAM that is already spent", n, big)
	}
	if free := w.w.Ledger().Free()["vram_bytes"]; free != 24*gib-big {
		t.Errorf("worker ledger has %d bytes free, want %d: Assign.Reserve is what the "+
			"worker debits (Invariant II), and it has to name the instance that was scored",
			free, 24*gib-big)
	}
	w.releaseAll()
	f.waitState(id, "succeeded")
}

// addTwoModelWorker advertises one capability name twice, differing in the
// model attr and in what each instance reserves — llama-swap's shape (§8.2) with
// the file sizes made explicit. `big` is the resident one.
func (f *fx) addTwoModelWorker(id string, total, small, big int64) *tw {
	f.t.Helper()
	workerID := testWorkerID(id)
	w := &tw{
		f: f, id: workerID, ran: make(chan string, 8), done: make(chan doneMsg, 8),
		ctxs: map[string]context.Context{}, starts: map[string]int{},
		placed:  map[string]map[string]string{},
		release: make(chan struct{}), blocking: true,
	}
	w.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: workerID, Node: id, BootID: "boot",
		Total: map[string]int64{"vram_bytes": total}, MaxConcurrency: 4,
		Now: f.clk.Now, Log: quiet(),
		OnDone: func(task string, err error) { w.done <- doneMsg{task, err} },
	})
	if err := w.w.RegisterAll("llm.generate", []*fabricv0.Capability{
		{
			Name: "llm.generate", Attrs: map[string]string{"model": "small"},
			Requires:   &fabricv0.Resources{Units: map[string]int64{"vram_bytes": small}},
			Idempotent: true, RequestFp: []byte("fp"),
		},
		{
			Name: "llm.generate", Attrs: map[string]string{"model": "big", "loaded": "true"},
			Requires:   &fabricv0.Resources{Units: map[string]int64{"vram_bytes": big}},
			Idempotent: true, RequestFp: []byte("fp"),
		},
	}, w.handle); err != nil {
		f.t.Fatalf("register %s: %v", id, err)
	}
	if err := w.w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve %s: %v", id, err)
	}
	f.t.Cleanup(func() {
		w.releaseAll()
		w.w.Close()
	})
	return w
}

// A worker advertising one capability name several times is llama-swap's shape
// (§8.2), and the instances differ in what they reserve. Choosing one before
// asking whether it fits threw the whole worker away whenever the preferred
// instance was the one with no room — and on omen the resident model is often
// the biggest, so that is the normal case, not the corner.
//
// The task then sat `eligible` with error_json NULL: no NO_WORKER row is
// written (that ceiling is disclosed in assign), so the caller and the operator
// saw nothing at all while a model that fits exactly sat idle.
func TestAWorkerIsNotDroppedWhenASiblingInstanceIsTheOneThatFits(t *testing.T) {
	f := newFx(t)
	const small, big = 4 * gib, 20 * gib
	w := f.addTwoModelWorker("gpu0", 24*gib, small, big)

	first := f.submitGPUTo("interactive", "first", small)
	f.cycle()
	w.waitRan("first")
	f.waitState(first, "running")
	if placed := w.taskPlaced("first")["model"]; placed != "big" {
		t.Fatalf("first task placed on model=%q, want big: it is the resident one", placed)
	}

	// 20 GiB of the 24 is booked. `big` is still what CapOf prefers and it no
	// longer fits; `small` fits exactly.
	second := f.submitGPUTo("interactive", "second", small)
	f.cycle()

	if got := f.get(second); got.State == "eligible" {
		t.Fatalf("second task is still eligible (%v): the preferred instance does not fit, "+
			"but the 4 GiB sibling does, and dropping the worker leaves the task waiting "+
			"with nothing written to say why", got.Error)
	}
	w.waitRan("second")
	if placed := w.taskPlaced("second")["model"]; placed != "small" {
		t.Errorf("second task placed on model=%q, want small: it is the instance that fits "+
			"in what is left of the card", placed)
	}
}
