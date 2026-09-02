package fabric

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// These two live inside the package because the behaviour they check is
// reached through the store: a lease has to expire 30 s from now (§16) and a
// queue has to be given a budget, and §4's caller API exposes neither a clock
// nor a queue setter. Driving f.st directly is the smallest way to put a real
// Fabric in the state and then ask the public call what it says about it.

func openInternal(t *testing.T, cap Capability, h func(context.Context, *fabricv0.Envelope) (*fabricv0.Envelope, error)) *Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := Open(ctx, Config{
		Node:      "omen",
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
		Resources: Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	if err := Provide(f, cap, h); err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f
}

// Invariant XII: a non-idempotent task whose lease expired is never re-run, so
// the caller waiting on it must be told that — with the reason — instead of
// waiting out a retry that will not happen. Await returning nothing here is the
// failure mode that turns "we do not know if the reboot happened" into a hang.
func TestAwaitOnABlockedTaskSaysWhyInsteadOfWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started := make(chan struct{})
	f := openInternal(t, Capability{
		Name: "test.reboot", Idempotent: false, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})

	id, err := Submit(ctx, f, "test.reboot", &fabricv0.Envelope{Id: "reboot"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("handler never started")
	}

	// The lease is real and 30 s long; the reaper is the only thing that has
	// to believe it is later than that.
	if _, err := f.st.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}

	_, err = Await[*fabricv0.Envelope](ctx, f, id)
	e, ok := err.(*Error)
	if !ok {
		t.Fatalf("await err = %v (%T), want *fabric.Error", err, err)
	}
	if e.Code != ErrBlocked.Code {
		t.Fatalf("await code = %q, want %q", e.Code, ErrBlocked.Code)
	}
	if !strings.Contains(e.Message, "INTERRUPTED_NON_IDEMPOTENT") {
		t.Errorf("await message = %q, want the block reason in it", e.Message)
	}

	st, err := Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != StateBlocked || st.BlockReason != "INTERRUPTED_NON_IDEMPOTENT" {
		t.Errorf("status = %+v, want blocked/INTERRUPTED_NON_IDEMPOTENT", st)
	}
}

// §8.5: a task the budget refuses is held, not failed — and Invariant VIII says
// it has to carry the code for why. Without it the caller sees a task sitting
// in pending forever with nothing to distinguish "no money this window" from
// "no worker", which are a wait and a bug respectively.
func TestStatusNamesTheBudgetThatIsHoldingATask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	release := make(chan struct{})
	f := openInternal(t, Capability{
		Name: "test.paid", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
		Cost: Cost{PerCall: 1000, Unit: "call"},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		<-release
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})
	defer close(release)

	budget, window := int64(1500), int64(60_000)
	if err := f.st.SetQueue(store.Queue{
		ID: "batch", Weight: 1, BudgetMicro: &budget, BudgetWindowMS: &window,
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}

	if _, err := Submit(ctx, f, "test.paid", &fabricv0.Envelope{Id: "first"}); err != nil {
		t.Fatalf("submit first: %v", err)
	}
	// One call is 1000 micro-USD, so the second does not fit in 1500.
	second, err := Submit(ctx, f, "test.paid", &fabricv0.Envelope{Id: "second"})
	if err != nil {
		t.Fatalf("submit second: %v", err)
	}

	// Wait on the journal, not on a poll loop. That the refusal produces an
	// event is the point: §7 says the refusal is visible in Watch, and a
	// caller with nothing to wake on has no way to tell "held" from "nobody
	// has looked at it yet" except by asking again on a timer.
	evs, err := Watch(ctx, f, second)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	for e := range evs {
		if e.Type == EventHeld {
			break
		}
		if e.Type == EventAdmitted {
			t.Fatal("the second task was admitted; 2000 micro-USD went through a 1500 budget")
		}
	}
	st, err := Status(f, second)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.Reason == nil {
		t.Fatalf("second task = %+v, want a refusal recorded", st)
	}
	if st.Reason.Code != ErrBudgetExceeded.Code {
		t.Fatalf("refusal code = %q, want %q", st.Reason.Code, ErrBudgetExceeded.Code)
	}
	if st.State != StatePending {
		t.Errorf("state = %q, want pending: a refused task waits, it does not fail", st.State)
	}
	if st.Reason.RetryAfter <= 0 {
		t.Errorf("retry-after = %v, want the rest of the window", st.Reason.RetryAfter)
	}
}

// §5.1 draws two edges out of blocked and §14 makes them the approval decision.
// Through §4's API they are the difference between "a human can still resume
// it" as a comment and as a thing a human can do: without them the reaper's
// blocked state is a one-way door and every interrupted non-idempotent task in
// the table stays there for the life of the process.
func TestBlockedTasksCanBeResumedOrRejectedThroughTheAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started := make(chan string, 8)
	f := openInternal(t, Capability{
		Name: "test.reboot", Idempotent: false, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		started <- in.GetId()
		<-ctx.Done()
		return nil, ctx.Err()
	})

	ids := map[string]TaskID{}
	for _, name := range []string{"resume-me", "reject-me"} {
		id, err := Submit(ctx, f, "test.reboot", &fabricv0.Envelope{Id: name})
		if err != nil {
			t.Fatalf("submit %s: %v", name, err)
		}
		ids[name] = id
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("both handlers never started")
		}
	}
	if _, err := f.st.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}
	for name, id := range ids {
		if st, err := Status(f, id); err != nil || st.State != StateBlocked {
			t.Fatalf("%s = %+v (err %v), want blocked", name, st, err)
		}
	}

	if err := Resume(ctx, f, ids["resume-me"]); err != nil {
		t.Fatalf("resume: %v", err)
	}
	// The decision is taken once. A second approval of the same task — a
	// double-clicked button, a retried request — must not queue a second run
	// of the very capability that is not safe to run twice.
	err := Resume(ctx, f, ids["resume-me"])
	if e, ok := err.(*Error); !ok || e.Code != ErrNotFound.Code {
		t.Errorf("second resume = %v, want NOT_FOUND", err)
	}

	if err := Reject(ctx, f, ids["reject-me"], "not safe to repeat"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	// A rejected task is finished, so the caller stops waiting instead of
	// being left on a task nothing will ever move.
	_, err = Await[*fabricv0.Envelope](ctx, f, ids["reject-me"])
	e, ok := err.(*Error)
	if !ok || e.Code != ErrCancelled.Code {
		t.Fatalf("await after reject = %v (%T), want CANCELLED", err, err)
	}
	if !strings.Contains(e.Message, "not safe to repeat") {
		t.Errorf("await message = %q, want the human's reason in it", e.Message)
	}
	if st, _ := Status(f, ids["reject-me"]); st.State != StateFailed {
		t.Errorf("state = %q, want failed (§5.1's blocked --reject--> failed)", st.State)
	}
}
