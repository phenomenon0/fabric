package sched

import (
	"time"

	"github.com/phenomenon0/fabric/internal/res"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// admitBatch is how many pending tasks one queue is offered per cycle. The
// cycle runs every 5 s and each admitted task still has to survive placement,
// so a bigger batch only makes one queue's admission hold the goroutine longer.
const admitBatch = 64

// admit is §5.1's pending → eligible edge: the queue's own gate, before any
// worker is involved. A task that does not pass keeps its reason in error_json
// while it waits (Invariant VIII — a task stuck for a policy reason says which
// one), and ADMIT clears that reason when it finally goes through.
//
// ponytail: deadline is not enforced here. §5.1 lists it, but expiring a task
// on the admission path needs an unfenced terminal write that no §5.3
// statement provides; the worker's context deadline covers the running case,
// and the missing one is a pending task whose deadline passed while it waited.
// Add an EXPIRE statement when a caller actually depends on that.
func (c *Coordinator) admit(now time.Time) error {
	queues, err := c.st.Queues()
	if err != nil {
		return err
	}
	for _, q := range queues {
		if err := c.admitQueue(now, q); err != nil {
			return err
		}
	}
	return nil
}

func (c *Coordinator) admitQueue(now time.Time, q store.Queue) error {
	active, eligible, pending, err := c.st.Counts(q.ID)
	if err != nil || pending == 0 {
		return err
	}
	cands, err := c.st.Pending(now, q.ID, admitBatch)
	if err != nil || len(cands) == 0 {
		return err
	}

	// Free capacity is derived from the table every cycle and never cached: an
	// in-memory reservation with its own lifetime is the Kubernetes bug
	// (#106361) that double-booked nodes. Tasks already eligible are charged
	// against the quota from requires_json, because they have no reserved_json
	// until they are leased but they are a dispatch that is already committed.
	used, err := c.st.ReservedByQueue(q.ID)
	if err != nil {
		return err
	}
	waiting, err := c.st.Eligible(q.ID, admitBatch)
	if err != nil {
		return err
	}
	for _, t := range waiting {
		res.Add(used, t.Requires)
	}

	slots := int64(len(cands))
	if q.MaxRunning != nil {
		slots = *q.MaxRunning - active - eligible
	}
	for _, t := range cands {
		if slots <= 0 {
			return c.hold(now, t, &fabricv0.Error{
				Code: "ADMISSION_REJECTED", Retryable: true,
				Message: "queue " + q.ID + " is at max_running",
			})
		}
		if q.Quota != nil {
			want := map[string]int64{}
			res.Add(want, used)
			res.Add(want, t.Requires)
			if !res.Fits(q.Quota, want) {
				if err := c.hold(now, t, &fabricv0.Error{
					Code: "ADMISSION_REJECTED", Retryable: true,
					Message: "queue " + q.ID + " quota exhausted",
				}); err != nil {
					return err
				}
				continue
			}
		}
		// Budget last: it is the only check that mutates, and a task rejected
		// by an earlier check must not have spent anything.
		ok, retryAfter, err := c.st.Spend(now, q.ID, t.EstCostMicro)
		if err != nil {
			return err
		}
		if !ok {
			if err := c.hold(now, t, &fabricv0.Error{
				Code: "BUDGET_EXCEEDED", Retryable: true,
				RetryAfterMs: uint32(retryAfter.Milliseconds()),
				Message:      "queue " + q.ID + " budget exhausted for this window",
			}); err != nil {
				return err
			}
			continue
		}
		if err := c.st.Admit(now, t.ID); err != nil {
			return err
		}
		res.Add(used, t.Requires)
		slots--
	}
	return nil
}

// hold records why a pending task was not admitted. It stays pending: this is
// backpressure, not a failure, and the reason is visible in Watch and in the
// task row until admission succeeds.
func (c *Coordinator) hold(now time.Time, t *store.Task, werr *fabricv0.Error) error {
	return c.st.Reject(now, t.ID, werr)
}
