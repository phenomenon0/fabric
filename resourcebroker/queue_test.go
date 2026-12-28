package resourcebroker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// waitCond polls cond up to a bounded real-time window. The broker tests use
// orchestrated channels, not sleeps, for ordering; this is only for the
// unavoidable "the goroutine has reached the gate's queue" observation, and it
// never asserts on elapsed time.
func waitCond(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// noOpObserve is an observer that reports an empty resident set.
func noOpObserve(context.Context, string) ([]Resident, error) { return nil, nil }

func runLifecycle(t *testing.T, b *Broker, ctx context.Context, id string, r AcquireRequest, observe ResidentObserver) (AcquireResult, error) {
	t.Helper()
	return b.AcquireWithEviction(ctx, r, observe, func(context.Context, string, string) error { return nil })
}

// FIFO admission: a lifecycle that is slow to observe holds the host gate;
// later admissions queue behind it in arrival order and are granted in that
// order once the holder finishes. Requests for a different device queue
// behind the same host authority, which is exactly the wait the diagnostics
// must expose.
func TestAdmissionsQueueFairlyBehindTheHostGate(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100, "gpu1": 100}})
	started := make(chan struct{})
	continueObserve := make(chan struct{})
	holder := func(context.Context, string) ([]Resident, error) {
		close(started)
		<-continueObserve
		return nil, nil
	}

	type outcome struct {
		id    string
		model string
		err   error
	}
	order := make(chan string, 2)
	holderDone := make(chan error, 1)
	go func() {
		_, err := runLifecycle(t, b, context.Background(), "holder", AcquireRequest{ID: "holder", Device: "gpu0", Model: "m0", Bytes: 1, TTL: -1}, holder)
		holderDone <- err
	}()
	<-started

	// Two arrivals: one for the same device the holder occupies, one for a
	// different device. Both must wait behind the one host-wide authority.
	// Each is started only after the previous one is visibly queued, so their
	// positions in the gate are deterministic.
	var wg sync.WaitGroup
	enqueue := func(id, device, model string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := runLifecycle(t, b, context.Background(), id, AcquireRequest{ID: id, Device: device, Model: model, Bytes: 1, TTL: -1}, noOpObserve)
			if err == nil {
				order <- model
			}
		}()
		waitCond(t, fmt.Sprintf("waiter %s queued", id), func() bool {
			ws := b.Waiters()
			return len(ws) > 0 && ws[len(ws)-1].ID == id
		})
	}
	enqueue("w1", "gpu0", "m1")
	enqueue("w2", "gpu1", "m2")
	waiters := b.Waiters()
	if len(waiters) != 2 {
		t.Fatalf("queued %d, want both waiters queued: %+v", len(waiters), waiters)
	}
	for i, want := range []struct {
		id, device, model string
	}{{"w1", "gpu0", "m1"}, {"w2", "gpu1", "m2"}} {
		w := waiters[i]
		if w.ID != want.id || w.Device != want.device || w.Model != want.model || w.Position != i {
			t.Fatalf("waiter %d = %+v, want id=%s device=%s model=%s position=%d", i, w, want.id, want.device, want.model, i)
		}
		if w.Kind != "acquire_lifecycle" {
			t.Errorf("waiter kind = %q, want acquire_lifecycle", w.Kind)
		}
		if w.QueuedAt.IsZero() {
			t.Errorf("waiter %s has no queue time", w.ID)
		}
	}
	close(continueObserve)

	if err := <-holderDone; err != nil {
		t.Fatalf("holder lifecycle = %v", err)
	}
	wg.Wait()
	if len(b.Waiters()) != 0 {
		t.Fatalf("queue not drained: %+v", b.Waiters())
	}
	for i, got := range []string{<-order, <-order} {
		want := []string{"m1", "m2"}[i]
		if got != want {
			t.Fatalf("grant order %d = %s, want %s: the host gate is not FIFO", i, got, want)
		}
	}
}

// A queued admission whose context ends (its bounded wait expires) must leave
// the queue, receive an error that unwraps to ctx.Err and reports the queue
// position it sat at, and must not delay the other waiters.
func TestBoundedWaitLeavesTheQueueWithPositionDiagnostics(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	started := make(chan struct{})
	continueObserve := make(chan struct{})
	holder := func(context.Context, string) ([]Resident, error) {
		close(started)
		<-continueObserve
		return nil, nil
	}
	holderDone := make(chan error, 1)
	go func() {
		_, err := runLifecycle(t, b, context.Background(), "holder", AcquireRequest{ID: "holder", Device: "gpu0", Model: "m0", Bytes: 1, TTL: -1}, holder)
		holderDone <- err
	}()
	<-started

	bound := time.Now().Add(time.Hour)
	ctxBounded, cancelBounded := context.WithDeadline(context.Background(), bound)
	defer cancelBounded()
	boundedDone := make(chan error, 1)
	go func() {
		_, err := runLifecycle(t, b, ctxBounded, "bounded", AcquireRequest{ID: "bounded", Device: "gpu0", Model: "mb", Bytes: 1, TTL: -1}, noOpObserve)
		boundedDone <- err
	}()
	waitCond(t, "bounded waiter queued", func() bool { return len(b.Waiters()) == 1 })

	// The bound is visible in the diagnostics while the waiter is queued.
	if w := b.Waiters()[0]; !w.Deadline.Equal(bound) {
		t.Fatalf("queued waiter deadline = %v, want the caller's bound %v", w.Deadline, bound)
	}

	ctxCanceled, cancel := context.WithCancel(context.Background())
	canceledDone := make(chan error, 1)
	go func() {
		_, err := runLifecycle(t, b, ctxCanceled, "canceled", AcquireRequest{ID: "canceled", Device: "gpu0", Model: "mc", Bytes: 1, TTL: -1}, noOpObserve)
		canceledDone <- err
	}()
	waitCond(t, "canceled waiter queued behind bounded", func() bool { return len(b.Waiters()) == 2 })

	cancel() // the canceled waiter's bound expires while it is queued.
	err := <-canceledDone
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter error = %v, want context.Canceled", err)
	}
	var we *WaitError
	if !errors.As(err, &we) {
		t.Fatalf("canceled waiter error = %T %v, want a *WaitError with position diagnostics", err, err)
	}
	if we.Position != 1 {
		t.Fatalf("canceled waiter left at position %d, want 1 (behind the bounded waiter)", we.Position)
	}
	if we.ID != "canceled" || we.Model != "mc" || we.Device != "gpu0" {
		t.Fatalf("WaitError metadata = %+v", we)
	}
	if we.Waited <= 0 {
		t.Errorf("WaitError waited = %v, want a positive queued duration", we.Waited)
	}

	// The bounded waiter is untouched by its neighbor's departure.
	waitCond(t, "only the bounded waiter queued", func() bool { return len(b.Waiters()) == 1 })
	close(continueObserve)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder lifecycle = %v", err)
	}
	if err := <-boundedDone; err != nil {
		t.Fatalf("bounded waiter never granted after the holder finished: %v", err)
	}
}

// An admission whose context is already expired never queues and never reaches
// the observer: the bound is honored before any backend work.
func TestPreExpiredBoundNeverQueuesNorObserves(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var observes int
	_, err := b.AcquireWithEviction(ctx, AcquireRequest{ID: "late", Device: "gpu0", Model: "m", Bytes: 1, TTL: -1},
		func(context.Context, string) ([]Resident, error) {
			observes++
			return nil, nil
		}, func(context.Context, string, string) error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-expired acquire = %v, want context.Canceled", err)
	}
	if observes != 0 {
		t.Fatalf("observer ran %d times for a request whose bound already expired", observes)
	}
	var we *WaitError
	if !errors.As(err, &we) || we.Position != -1 {
		t.Fatalf("pre-expired error = %#v, want WaitError with Position -1", err)
	}
}

// Grant order under genuine contention is the arrival order of live waiters:
// later arrivals never cut ahead, and the gate drains completely.
func TestGateHandsOffInArrivalOrderUnderContention(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	started := make(chan struct{})
	continueObserve := make(chan struct{})
	holder := func(context.Context, string) ([]Resident, error) {
		close(started)
		<-continueObserve
		return nil, nil
	}
	holderDone := make(chan error, 1)
	go func() {
		_, err := runLifecycle(t, b, context.Background(), "holder", AcquireRequest{ID: "holder", Device: "gpu0", Model: "m0", Bytes: 1, TTL: -1}, holder)
		holderDone <- err
	}()
	<-started

	const n = 5
	completions := make(chan string, n)
	// Admit waiters one at a time and wait for each to be visibly queued, so
	// their arrival order in the gate is exactly the order they were started.
	for i := 0; i < n; i++ {
		model := fmt.Sprintf("m%d", i+1)
		go func() {
			_, err := runLifecycle(t, b, context.Background(), "w"+model, AcquireRequest{ID: "w" + model, Device: "gpu0", Model: model, Bytes: 1, TTL: -1}, noOpObserve)
			if err != nil {
				t.Errorf("waiter %s = %v", model, err)
			}
			completions <- model
		}()
		waitCond(t, fmt.Sprintf("waiter %d queued", i), func() bool {
			ws := b.Waiters()
			return len(ws) > i && ws[len(ws)-1].Model == model
		})
	}
	close(continueObserve)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder lifecycle = %v", err)
	}
	for i := 0; i < n; i++ {
		if got := <-completions; got != fmt.Sprintf("m%d", i+1) {
			t.Fatalf("completion %d = %s, want m%d: the gate handed the lock out of arrival order", i, got, i+1)
		}
	}
	if ws := b.Waiters(); len(ws) != 0 {
		t.Fatalf("queue not drained: %+v", ws)
	}
}
