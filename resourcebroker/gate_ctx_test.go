package resourcebroker

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The bounded-wait guarantee must cover the ops that predate the gate's
// context API too, through the ctx-accepting variants: a blocked reconcile,
// acquire or evict query with a cancelled context leaves the queue promptly
// with ctx.Err wrapped in the gate's WaitError (position + waited time),
// touches no ledger state, and never overtakes the FIFO head ahead of it.
func TestCtxVariantOpLeavesQueueOnCancelWithoutOvertakingFIFOHead(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100, "gpu1": 100}})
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

	// op1: a ctx-bounded direct acquire on gpu1. If it ever ran it would leave
	// a pending model behind, so its absence at the end proves cancellation
	// happened before the gate.
	ctx1, cancel1 := context.WithDeadline(context.Background(), time.Now().Add(time.Hour))
	defer cancel1()
	op1 := make(chan error, 1)
	go func() {
		_, err := b.AcquireContext(ctx1, AcquireRequest{ID: "ctx-acquire", Device: "gpu1", Model: "ctx-acquire", Bytes: 10, TTL: -1})
		op1 <- err
	}()
	waitCond(t, "ctx acquire queued", func() bool {
		ws := b.Waiters()
		return len(ws) > 0 && ws[len(ws)-1].ID == "ctx-acquire"
	})

	// op2: a ctx-bounded evict query queued behind op1.
	ctx2, cancel2 := context.WithDeadline(context.Background(), time.Now().Add(time.Hour))
	op2 := make(chan error, 1)
	go func() {
		_, err := b.EvictableContext(ctx2, "gpu1")
		op2 <- err
	}()
	waitCond(t, "ctx evict queued behind acquire", func() bool {
		ws := b.Waiters()
		return len(ws) == 2 && ws[1].Kind == "evict"
	})

	// Diagnostics reflect both ctx-carrying waiters: kind, identity, position,
	// and their own bounds.
	waiters := b.Waiters()
	if waiters[0].Kind != "acquire" || waiters[0].ID != "ctx-acquire" || waiters[0].Position != 0 {
		t.Fatalf("waiter 0 = %+v, want acquire ctx-acquire at position 0", waiters[0])
	}
	if waiters[1].Kind != "evict" || waiters[1].Position != 1 {
		t.Fatalf("waiter 1 = %+v, want evict at position 1", waiters[1])
	}
	deadline1, _ := ctx1.Deadline()
	deadline2, _ := ctx2.Deadline()
	if !waiters[0].Deadline.Equal(deadline1) || !waiters[1].Deadline.Equal(deadline2) {
		t.Fatalf("waiter bounds not reflected: %+v (want %v and %v)", waiters, deadline1, deadline2)
	}

	// Cancel the later arrival: it must leave promptly, report its position,
	// and leave op1 at the head of the queue.
	cancel2()
	err := <-op2
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled evict op = %v, want context.Canceled", err)
	}
	var we *WaitError
	if !errors.As(err, &we) || we.Position != 1 || we.Kind != "evict" {
		t.Fatalf("cancelled evict op error = %#v, want WaitError{Position:1, Kind:evict}", err)
	}
	waitCond(t, "op1 still alone at the head", func() bool {
		ws := b.Waiters()
		return len(ws) == 1 && ws[0].ID == "ctx-acquire" && ws[0].Position == 0
	})

	// The head waiter is now cancelled too: same departure shape, position 0.
	cancel1()
	op1Err := <-op1
	if !errors.Is(op1Err, context.Canceled) {
		t.Fatalf("cancelled acquire op = %v, want context.Canceled", op1Err)
	}
	if !errors.As(op1Err, &we) || we.Position != 0 {
		t.Fatalf("cancelled acquire op error = %#v, want WaitError{Position:0}", op1Err)
	}
	if ws := b.Waiters(); len(ws) != 0 {
		t.Fatalf("queue not drained after cancels: %+v", ws)
	}

	// The holder finishes and grants its model; the cancelled ops never ran,
	// so nothing was reserved on gpu1 and no reconcile touched the ledger.
	close(continueObserve)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder lifecycle = %v", err)
	}
	s := b.Snapshot()
	for _, d := range s.Devices {
		if d.Device == "gpu1" && (d.Used != 0 || len(d.Models) != 0) {
			t.Fatalf("cancelled ops mutated gpu1: %+v", d)
		}
	}
	for _, l := range s.Leases {
		if l.ID == "ctx-acquire" {
			t.Fatalf("cancelled acquire left a lease behind: %+v", l)
		}
	}
}

// Every no-ctx wrapper keeps its pre-gate signature and still works; the ctx
// variants apply the same rules when the gate is reachable.
func TestCtxVariantsMatchTheirLegacyWrappers(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	ctx := context.Background()

	// Conservative mode gates direct acquires through the ctx variant exactly
	// as through the legacy wrapper.
	if err := b.RequireReconcileContext(ctx, "gpu0", true); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AcquireContext(ctx, AcquireRequest{ID: "early", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1}); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("direct acquire in conservative mode via ctx variant = %v, want ErrReconcileNeeded", err)
	}
	if err := b.ReconcileResidentSetContext(ctx, "gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	if err := b.RequireReconcileContext(ctx, "gpu0", false); err != nil {
		t.Fatal(err)
	}
	if err := b.BindResidentAuthorityContext(ctx, "gpu0", "http://backend"); err != nil {
		t.Fatal(err)
	}
	if err := b.BindResidentAuthorityContext(ctx, "gpu0", "http://other"); !errors.Is(err, ErrAuthorityConflict) {
		t.Fatalf("conflicting authority via ctx variant = %v", err)
	}
	got, err := b.AcquireContext(ctx, AcquireRequest{ID: "a", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if err != nil || got.Kind != AdoptedResident {
		t.Fatalf("AcquireContext = %#v, %v", got, err)
	}
	if err := b.MarkUncertainContext(ctx, "gpu0"); err != nil {
		t.Fatal(err)
	}
	// m still holds a lease, so nothing is evictable.
	if _, err := b.EvictableContext(ctx, "gpu0"); !errors.Is(err, ErrNoEvictable) {
		t.Fatalf("EvictableContext = %v, want ErrNoEvictable (leased model excluded)", err)
	}
	if err := b.ReconcileResidentSetContext(ctx, "gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	// The legacy wrappers remain callable and equivalent on the same broker.
	if err := b.BindResidentAuthority("gpu0", "http://backend"); err != nil {
		t.Fatalf("legacy rebind = %v", err)
	}
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatalf("legacy reconcile = %v", err)
	}
}

// A pre-expired context on a legacy-op ctx variant never queues and leaves no
// trace: the gate's WaitError reports Position -1 and no ledger state changes.
func TestPreExpiredCtxVariantMutatesNothing(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := b.ReconcileResidentSetContext(ctx, "gpu0", []Resident{{Model: "m", Bytes: 60}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-expired reconcile = %v, want context.Canceled", err)
	}
	_, aerr := b.AcquireContext(ctx, AcquireRequest{ID: "x", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if !errors.Is(aerr, context.Canceled) {
		t.Fatalf("pre-expired acquire = %v, want context.Canceled", aerr)
	}
	var we *WaitError
	if !errors.As(aerr, &we) || we.Position != -1 {
		t.Fatalf("pre-expired error = %#v, want WaitError{Position:-1}", aerr)
	}
	for _, d := range b.Snapshot().Devices {
		if d.Used != 0 || len(d.Models) != 0 {
			t.Fatalf("pre-expired ops mutated the ledger: %+v", d)
		}
	}
}

// A reconcile that waits past its bound is distinguishable from a refused
// reconcile: the observation is not applied (callers must keep their claims),
// while a genuine refusal reports the broker's own error.
func TestCtxBoundReconcileExpiryDoesNotApplyObservation(t *testing.T) {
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

	ctx, cancel := context.WithCancel(context.Background())
	reconcileDone := make(chan error, 1)
	go func() {
		err := b.ReconcileResidentSetContext(ctx, "gpu0", []Resident{{Model: "seen", Bytes: 10}})
		reconcileDone <- err
	}()
	waitCond(t, "reconcile queued", func() bool {
		ws := b.Waiters()
		return len(ws) == 1 && ws[0].Kind == "reconcile"
	})
	cancel()
	if err := <-reconcileDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("bounded reconcile = %v, want context.Canceled", err)
	}
	close(continueObserve)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder lifecycle = %v", err)
	}
	// The observation never ran: "seen" is not in the ledger, and the holder's
	// pending m0 charge is all that is there.
	for _, d := range b.Snapshot().Devices {
		for _, m := range d.Models {
			if m.Model == "seen" {
				t.Fatalf("expired reconcile applied its observation: %+v", d.Models)
			}
		}
		if d.Device == "gpu0" && d.Used != 1 {
			t.Fatalf("gpu0 used = %d, want only the holder's 1", d.Used)
		}
	}
}
