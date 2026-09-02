package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

var t0 = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func submit(t *testing.T, s *Store, sub Submission) string {
	t.Helper()
	if sub.Queue == "" {
		sub.Queue = "batch"
	}
	if sub.Capability == "" {
		sub.Capability = "test.echo"
	}
	if sub.RequestFP == nil {
		sub.RequestFP = []byte("fp")
	}
	id, _, err := s.Submit(t0, sub)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return id
}

// The fence is the whole phase. This is the test a critic mutates: delete
// `AND lease_epoch=?` or `AND lease_owner=?` from COMMIT in tasks.go and it
// must go red, because without them a worker whose lease was reaped and
// reassigned can still write a result over the task the new owner is running.
func TestCommitIsFencedOnEpochAndOwner(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	if err := s.Admit(t0, id); err != nil {
		t.Fatalf("admit: %v", err)
	}
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if epoch != 1 {
		t.Fatalf("first lease epoch = %d, want 1", epoch)
	}

	for _, c := range []struct {
		name   string
		epoch  uint64
		worker string
		why    string
	}{
		{"stale epoch", epoch - 1, "omen/a", "a reaped-then-reassigned owner still holds its old epoch"},
		{"future epoch", epoch + 1, "omen/a", "an epoch nobody has minted must not act"},
		{"another worker at the same epoch", epoch, "omen/b",
			"lease_epoch is 1 for every task on its first attempt, so the epoch alone is not an identity"},
	} {
		if err := s.Commit(t0, id, c.epoch, c.worker, []byte("stale"), "", nil); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("%s: Commit err = %v, want ErrLeaseLost (%s)", c.name, err, c.why)
		}
	}

	if err := s.Commit(t0, id, epoch, "omen/a", []byte("real"), "", nil); err != nil {
		t.Fatalf("Commit by the lease holder: %v", err)
	}
	// And once committed, the same holder cannot commit twice: the state
	// predicate is the other half of the fence, so exactly one COMPLETED event
	// exists per task however many times a result is delivered.
	if err := s.Commit(t0, id, epoch, "omen/a", []byte("again"), "", nil); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("second Commit err = %v, want ErrLeaseLost", err)
	}
	task, err := s.Get(id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(task.Result) != "real" {
		t.Errorf("result = %q, want the lease holder's", task.Result)
	}
	if n := countEvents(t, s, id, "COMPLETED"); n != 1 {
		t.Errorf("COMPLETED events = %d, want exactly 1", n)
	}
}

func TestStartRenewFailAreFencedToo(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	// A worker that mixes up two task ids, or one whose lease was reassigned,
	// must not be able to start, heartbeat or fail somebody else's attempt —
	// §5.3 round 3 put lease_owner in all four predicates for this reason.
	if err := s.Start(t0, id, epoch, "omen/b"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Start by a foreign worker = %v, want ErrLeaseLost", err)
	}
	// RENEW is batched per worker (§5.3), so its fence reports by naming the
	// lease rather than by returning an error: a stale epoch in the batch must
	// come back in lost[] while the rest of the batch is renewed.
	lost, err := s.Renew(t0, "omen/a", []LeaseRef{{TaskID: id, Epoch: epoch + 1}}, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Renew: %v", err)
	}
	if len(lost) != 1 || lost[0] != id {
		t.Errorf("Renew at a stale epoch lost = %v, want [%s]", lost, id)
	}
	if err := s.Fail(t0, id, epoch, "omen/b", &fabricv0.Error{Code: "TIMEOUT"}, true, time.Second); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Fail by a foreign worker = %v, want ErrLeaseLost", err)
	}
	if err := s.Start(t0, id, epoch, "omen/a"); err != nil {
		t.Fatalf("Start by the holder: %v", err)
	}
}

// §5.4: a duplicate Submit under the same key returns the id that already
// exists rather than creating a second task. Without it, an at-least-once
// client (a retrying HTTP caller, a resumed agent) doubles every job.
func TestIdempotencyKeyReturnsTheSameTask(t *testing.T) {
	s := open(t)
	sub := Submission{Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		IdempotencyKey: "run-42", Idempotent: true}
	first, existing, err := s.Submit(t0, sub)
	if err != nil || existing {
		t.Fatalf("first submit: id=%s existing=%v err=%v", first, existing, err)
	}
	second, existing, err := s.Submit(t0.Add(time.Second), sub)
	if err != nil {
		t.Fatalf("second submit: %v", err)
	}
	if !existing || second != first {
		t.Errorf("duplicate submit = (%s, existing=%v), want (%s, true)", second, existing, first)
	}
	// The same key in a different queue is a different task: the index is
	// (queue_id, idempotency_key), because a queue is the unit of policy.
	sub.Queue = "agents"
	third, existing, err := s.Submit(t0, sub)
	if err != nil {
		t.Fatalf("third submit: %v", err)
	}
	if existing || third == first {
		t.Errorf("same key in another queue collided with %s", first)
	}
}

// §5.3 REAP, the branch that makes crash-resume safe for system.reboot and
// social.post: a non-idempotent capability whose lease expired is blocked for a
// human, never re-run (Invariant XII).
func TestReapBlocksNonIdempotentAndBacksOffIdempotent(t *testing.T) {
	s := open(t)
	risky := submit(t, s, Submission{Capability: "system.reboot", Idempotent: false, MaxAttempts: 1})
	safe := submit(t, s, Submission{Capability: "llm.generate", Idempotent: true, MaxAttempts: 3})
	for _, id := range []string{risky, safe} {
		mustAdmit(t, s, id)
		if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil); err != nil {
			t.Fatalf("lease %s: %v", id, err)
		}
	}

	expiry := t0.Add(31 * time.Second)
	reaped, err := s.Reap(expiry)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(reaped) != 2 {
		t.Fatalf("reaped %d tasks, want 2", len(reaped))
	}

	got := mustGet(t, s, risky)
	if got.State != "blocked" || got.BlockReason != "INTERRUPTED_NON_IDEMPOTENT" {
		t.Errorf("non-idempotent task = %s/%s, want blocked/INTERRUPTED_NON_IDEMPOTENT", got.State, got.BlockReason)
	}
	if got.Attempt != 1 {
		t.Errorf("blocked task attempt = %d, want 1: it ran once and must never run again", got.Attempt)
	}

	got = mustGet(t, s, safe)
	if got.State != "pending" {
		t.Errorf("idempotent task = %s, want pending: retries re-enter through admission", got.State)
	}
	// attempt⁴ seconds, no jitter in the set-based statement.
	if want := expiry.Add(time.Second); !got.NotBefore.Equal(want) {
		t.Errorf("not_before = %v, want %v (now + attempt⁴ s)", got.NotBefore, want)
	}
	// The epoch is not reset, which is what makes the dead owner's late COMMIT
	// still fail the fence.
	if got.LeaseEpoch != 1 {
		t.Errorf("lease_epoch after reap = %d, want it left at 1", got.LeaseEpoch)
	}
}

func TestReapFailsAfterMaxAttempts(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, MaxAttempts: 1})
	mustAdmit(t, s, id)
	if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil); err != nil {
		t.Fatalf("lease: %v", err)
	}
	if _, err := s.Reap(t0.Add(31 * time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}
	got := mustGet(t, s, id)
	if got.State != "failed" || got.FinalizedAt.IsZero() {
		t.Fatalf("state=%s finalized=%v, want failed with a finalized_at", got.State, got.FinalizedAt)
	}
	// §4.2: the sentinel's Retryable is a default, and this branch overrides it.
	// A client that resubmitted here would re-run work the coordinator has
	// already given up on.
	if got.Error.GetCode() != "WORKER_LOST" || got.Error.GetRetryable() {
		t.Errorf("error = %v, want WORKER_LOST with retryable=false", got.Error)
	}
}

// §7: weight 10 vs 1 yields a 10:1 dispatch ratio, and a queue that was idle
// banks no credit — it neither starves nor monopolises when it fills.
func TestStridePickIsFairByWeightAndDoesNotBankIdleCredit(t *testing.T) {
	s := open(t)
	// interactive weight 10, batch weight 1 (§7's seeded table).
	for i := 0; i < 200; i++ {
		for _, q := range []string{"interactive", "batch"} {
			id := submit(t, s, Submission{Queue: q, Idempotent: true})
			mustAdmit(t, s, id)
		}
	}
	counts := dispatch(t, s, 110)
	// 110 dispatches at 10:1 is 100 and 10.
	if counts["interactive"] < 99 || counts["interactive"] > 101 {
		t.Errorf("interactive got %d of 110 dispatches, want 100 ±1", counts["interactive"])
	}
	if counts["batch"] < 9 || counts["batch"] > 11 {
		t.Errorf("batch got %d of 110 dispatches, want 10 ±1", counts["batch"])
	}

	// background has been idle the whole time while the others advanced their
	// pass. If an idle queue banked credit, filling it now would let it win
	// every pick until it caught up — that is the starvation this reset exists
	// to prevent (Kueue's weight-0 trap in another shape).
	for i := 0; i < 50; i++ {
		id := submit(t, s, Submission{Queue: "background", Idempotent: true})
		mustAdmit(t, s, id)
	}
	after := dispatch(t, s, 30)
	if after["background"] > 5 {
		t.Errorf("a queue that filled after being idle took %d of the next 30 dispatches; "+
			"weight 0.25 against 10 and 1 should take about 1", after["background"])
	}
	if after["interactive"] < 20 {
		t.Errorf("interactive took only %d of the next 30 dispatches; the idle queue starved it", after["interactive"])
	}
}

// dispatch runs n stride picks, promoting each one, and reports the split. It
// leases nothing, so max_running never bites and the only thing under test is
// the pass arithmetic.
func dispatch(t *testing.T, s *Store, n int) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		q, err := s.Pick(nil)
		if err != nil {
			t.Fatalf("pick: %v", err)
		}
		if q == "" {
			t.Fatalf("pick %d returned no queue", i)
		}
		counts[q]++
		if err := s.Promote(q, 1); err != nil {
			t.Fatalf("promote: %v", err)
		}
	}
	return counts
}

// §8.5: the budget is admission. The second task does not fit the window, and
// the counter rolls rather than accumulating forever.
func TestBudgetWindowRollsAndRefuses(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxRunning: ptr[int64](2),
		BudgetMicro: ptr[int64](100), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	ok, _, err := s.Spend(t0, "batch", 60)
	if err != nil || !ok {
		t.Fatalf("first spend: ok=%v err=%v", ok, err)
	}
	ok, retryAfter, err := s.Spend(t0.Add(time.Second), "batch", 60)
	if err != nil {
		t.Fatalf("second spend: %v", err)
	}
	if ok {
		t.Error("120 micro-USD was admitted against a 100 budget")
	}
	if retryAfter != 59*time.Second {
		t.Errorf("retry_after = %v, want the time to the window reset (59s)", retryAfter)
	}
	// Same window, still refused.
	if ok, _, _ := s.Spend(t0.Add(30*time.Second), "batch", 60); ok {
		t.Error("the refusal did not hold for the rest of the window")
	}
	// Window rolled.
	if ok, _, _ := s.Spend(t0.Add(61*time.Second), "batch", 60); !ok {
		t.Error("the window did not roll after budget_window_ms")
	}
	// An unbounded queue is never refused: NULL budget_micro means no budget,
	// not a budget of zero.
	if ok, _, _ := s.Spend(t0, "agents", 1_000_000); !ok {
		t.Error("a queue with no budget refused a spend")
	}
}

// §8.5's other half: the actual cost from Complete corrects the estimate, and
// an adapter that reports nothing leaves the estimate standing rather than
// billing zero.
func TestCompleteCorrectsTheSpendFromActual(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, BudgetMicro: ptr[int64](1000), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	run := func(est int64, actual *int64) int64 {
		id := submit(t, s, Submission{EstCostMicro: est, Idempotent: true})
		if ok, _, err := s.Spend(t0, "batch", est); err != nil || !ok {
			t.Fatalf("spend: ok=%v err=%v", ok, err)
		}
		mustAdmit(t, s, id)
		epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
		if err != nil {
			t.Fatalf("lease: %v", err)
		}
		if err := s.Commit(t0, id, epoch, "omen/a", nil, "", actual); err != nil {
			t.Fatalf("commit: %v", err)
		}
		qs, err := s.Queues()
		if err != nil {
			t.Fatalf("queues: %v", err)
		}
		for _, q := range qs {
			if q.ID == "batch" {
				return q.SpentMicro
			}
		}
		t.Fatal("no batch queue")
		return 0
	}
	if got := run(100, ptr[int64](40)); got != 40 {
		t.Errorf("spent = %d after an actual of 40 against an estimate of 100, want 40", got)
	}
	if got := run(100, nil); got != 140 {
		t.Errorf("spent = %d after an unreported cost, want 140: an adapter that reports "+
			"nothing must leave the estimate standing, not be billed zero", got)
	}
}

// Watch is what Await is built on: it replays the journal from the start, so a
// caller that subscribes after the task already finished still sees COMPLETED.
func TestWatchReplaysThenFollows(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := s.Watch(ctx, id)
	for _, want := range []string{"SUBMITTED", "ADMITTED", "ASSIGNED"} {
		if got := (<-ch).Type; got != want {
			t.Fatalf("replayed event = %s, want %s", got, want)
		}
	}
	if err := s.Commit(t0, id, epoch, "omen/a", nil, "", nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := (<-ch).Type; got != "COMPLETED" {
		t.Errorf("followed event = %s, want COMPLETED", got)
	}
}

func mustAdmit(t *testing.T, s *Store, id string) {
	t.Helper()
	if err := s.Admit(t0, id); err != nil {
		t.Fatalf("admit %s: %v", id, err)
	}
}

func mustGet(t *testing.T, s *Store, id string) *Task {
	t.Helper()
	got, err := s.Get(id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return got
}

func countEvents(t *testing.T, s *Store, id, typ string) int {
	t.Helper()
	evs, err := s.Events(id, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}
