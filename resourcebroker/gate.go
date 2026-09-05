package resourcebroker

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// The broker serializes every host-resource decision behind one fair gate: an
// observation, the evictions it may require, and the grant that follows form a
// single lifecycle transition, and concurrent admissions must not cut in front
// of one another. A plain sync.Mutex would serialize them, but it would not be
// fair in the way Phase 4 of the grand plan requires (a fresh arrival can keep
// overtaking a waiter that arrived earlier) and it would give a waiter whose
// bound expired no way to leave: a wedged backend observation can hold the
// serialization point for its whole unload timeout, and every later admission
// waits behind it, unbounded and invisible.
//
// The gate is a FIFO lock: arrivals line up in order, and the lock is always
// handed to the oldest live waiter. A waiter whose context expires while queued
// unlinks itself and receives ctx.Err, so a caller with a deadline is never
// stuck behind work that predates it. The queue is observable while it is being
// waited on (Broker.Waiters), which is the bounded-waiting diagnostic.
//
// Scope of the bounded-wait property: it applies to callers that pass a
// context. The broker methods that predate the gate (Acquire,
// ReconcileResidentSet, MarkUncertain, RequireReconcile,
// BindResidentAuthority, Evictable) keep their original signatures by
// delegating with context.Background(), so those calls wait without a bound;
// FIFO order still holds (no waiter can be overtaken) but no waiter can
// abandon the queue. Prefer the ctx-accepting variants (AcquireContext et al.)
// wherever a bound exists.

// Waiter is one admission currently queued behind the gate, in arrival order.
// Position 0 is the waiter that receives the gate next. Deadline is the
// waiter's own bound, or zero when the caller gave none.
type Waiter struct {
	Kind     string
	Device   string
	Model    string
	ID       string
	QueuedAt time.Time
	Position int
	Deadline time.Time
}

// WaitError reports that an admission left the queue because its context ended
// before the gate was reached. Cause is ctx.Err, so errors.Is(err,
// context.DeadlineExceeded) and errors.Is(err, context.Canceled) work.
type WaitError struct {
	Kind, Device, Model, ID string
	// Position is the queue position at departure, or -1 when the context was
	// already expired and the request never queued.
	Position int
	Waited   time.Duration
	Cause    error
}

func (e *WaitError) Error() string {
	msg := fmt.Sprintf("resourcebroker: admission wait ended before the gate")
	if e.Position >= 0 {
		msg += fmt.Sprintf(" (queue position %d after %s)", e.Position, e.Waited.Round(time.Microsecond))
	}
	if e.Device != "" {
		msg += " device=" + e.Device
	}
	if e.Model != "" {
		msg += " model=" + e.Model
	}
	if e.ID != "" {
		msg += " request=" + e.ID
	}
	return msg + ": " + e.Cause.Error()
}

func (e *WaitError) Unwrap() error { return e.Cause }

type waiterMeta struct {
	kind, device, model, id string
}

type gateWait struct {
	woken    chan struct{}
	meta     waiterMeta
	queued   time.Time
	deadline time.Time
	prev     *gateWait
	next     *gateWait
	linked   bool
}

type gate struct {
	mu   sync.Mutex
	held bool
	head *gateWait
	tail *gateWait
	now  func() time.Time
}

func newGate(now func() time.Time) *gate {
	return &gate{now: now}
}

// lock waits in FIFO order for the gate. When the gate is free it is taken
// immediately; otherwise the caller queues and either receives the gate when
// every earlier waiter has finished or leaves with a *WaitError wrapping
// ctx.Err when its own context ends first. An already-ended context never
// queues.
func (g *gate) lock(ctx context.Context, meta waiterMeta) error {
	if err := ctx.Err(); err != nil {
		return &WaitError{Kind: meta.kind, Device: meta.device, Model: meta.model, ID: meta.id, Position: -1, Cause: err}
	}
	g.mu.Lock()
	if !g.held {
		g.held = true
		g.mu.Unlock()
		return nil
	}
	w := &gateWait{woken: make(chan struct{}), meta: meta, queued: g.now(), linked: true}
	if dl, ok := ctx.Deadline(); ok {
		w.deadline = dl
	}
	if g.tail != nil {
		g.tail.next = w
		w.prev = g.tail
		g.tail = w
	} else {
		g.head, g.tail = w, w
	}
	g.mu.Unlock()

	select {
	case <-w.woken:
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		if w.linked {
			// Still queued: report where this admission sat, then leave, so
			// the unlock that would have woken us hands the gate to the next
			// live waiter instead.
			pos := g.positionLocked(w)
			waited := g.now().Sub(w.queued)
			g.unlinkLocked(w)
			g.mu.Unlock()
			return &WaitError{Kind: w.meta.kind, Device: w.meta.device, Model: w.meta.model, ID: w.meta.id, Position: pos, Waited: waited, Cause: ctx.Err()}
		}
		// The unlock already popped this waiter and closed woken while the
		// context fired: the gate is this waiter's now, so take it.
		g.mu.Unlock()
		return nil
	}
}

// unlock hands the gate to the oldest queued waiter, or frees it.
func (g *gate) unlock() {
	g.mu.Lock()
	w := g.head
	if w == nil {
		g.held = false
		g.mu.Unlock()
		return
	}
	g.unlinkLocked(w)
	g.mu.Unlock()
	close(w.woken)
}

func (g *gate) unlinkLocked(w *gateWait) {
	w.linked = false
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		g.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		g.tail = w.prev
	}
	w.prev, w.next = nil, nil
}

// positionLocked returns the arrival index of w among the queued waiters.
// g.mu must be held.
func (g *gate) positionLocked(w *gateWait) int {
	pos := 0
	for cur := g.head; cur != nil && cur != w; cur = cur.next {
		pos++
	}
	return pos
}

func (g *gate) snapshotLocked() []Waiter {
	out := make([]Waiter, 0)
	pos := 0
	for w := g.head; w != nil; w = w.next {
		out = append(out, Waiter{
			Kind: w.meta.kind, Device: w.meta.device, Model: w.meta.model,
			ID: w.meta.id, QueuedAt: w.queued, Position: pos, Deadline: w.deadline,
		})
		pos++
	}
	return out
}
