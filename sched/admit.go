package sched

import (
	"fmt"
	"time"

	"github.com/phenomenon0/fabric/internal/res"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// admitBatch is how many pending tasks one queue is offered per cycle. The
// cycle runs every 5 s and each admitted task still has to survive placement,
// so a bigger batch only makes one queue's admission hold the goroutine longer.
const admitBatch = 64

// retryAfterMs is what an ADMISSION_REJECTED tells the caller to wait: one
// admission cycle. Unlike BUDGET_EXCEEDED, whose window reset is a time the
// store can name, "max_running" and "quota exhausted" are released by another
// task finishing, which nothing can predict — so the honest answer is "ask
// again when admission next runs", and admission next runs on the tick.
const retryAfterMs = uint32(CycleEvery / time.Millisecond)

// admit is §5.1's pending → eligible edge: the queue's own gate, before any
// worker is involved. A task that does not pass keeps its reason in error_json
// while it waits (Invariant VIII — a task stuck for a policy reason says which
// one), and ADMIT clears that reason when it finally goes through.
//
// A task whose §4 Deadline has already passed is finalized before any of that,
// because admitting it would spend budget and a placement round trip on work
// whose answer is already too late to use.
//
// One queue's failure does not stop the others: the queues are independent
// policy domains (§7), and a store error while admitting `batch` is no reason
// for `interactive` to stop admitting for the rest of the process's life.
func (c *Coordinator) admit(now time.Time) error {
	if ids, err := c.st.ExpireDeadlines(now); err != nil {
		c.log.Error("fabric/sched: expire deadlines", "err", err)
	} else if len(ids) > 0 {
		c.log.Info("fabric/sched: deadline expired", "n", len(ids))
	}
	queues, err := c.st.Queues()
	if err != nil {
		return err
	}
	var firstErr error
	for _, q := range queues {
		if err := c.admitQueue(now, q); err != nil {
			c.log.Error("fabric/sched: admit queue", "queue", q.ID, "err", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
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
	//
	// Fleet-wide, not per queue: a quota key is a physical resource and every
	// queue draws from the same card (§21, phase 4 round 1). A per-queue sum
	// let `interactive` hold 20 GiB of VRAM that `batch`'s 24 GiB quota could
	// not see.
	used, err := c.st.Reserved()
	if err != nil {
		return err
	}
	waiting, err := c.st.EligibleRequires()
	if err != nil {
		return err
	}
	res.Add(used, waiting)

	slots := int64(len(cands))
	if q.MaxRunning != nil {
		slots = *q.MaxRunning - active - eligible
	}
	for _, t := range cands {
		if slots <= 0 {
			// Every held task gets its reason, not just the first one over the
			// line: Invariant VIII is "a task stuck for a policy reason says
			// which one", and returning here left the rest of the batch
			// pending with an empty error_json and nothing to explain them.
			if err := c.st.Hold(now, t.ID, &fabricv0.Error{
				Code: "ADMISSION_REJECTED", Retryable: true,
				RetryAfterMs: retryAfterMs,
				Message:      "queue " + q.ID + " is at max_running",
			}); err != nil {
				return err
			}
			continue
		}
		if q.Quota != nil {
			want := map[string]int64{}
			res.Add(want, used)
			res.Add(want, t.Requires)
			if !res.Fits(q.Quota, want) {
				if err := c.st.Hold(now, t.ID, &fabricv0.Error{
					Code: "ADMISSION_REJECTED", Retryable: true,
					RetryAfterMs: retryAfterMs,
					Message: fmt.Sprintf("queue %s quota %v leaves no room for %v (%v already reserved)",
						q.ID, q.Quota, t.Requires, used),
				}); err != nil {
					return err
				}
				// The head of the queue keeps its place: its requires are
				// charged against `used` even though nothing was admitted, so
				// the small tasks behind it can only take what is genuinely
				// left over. Without it a trickle of 3 GiB tasks is admitted
				// past a 20 GiB one forever, which is §17 row 4's own case
				// (ltx-video waiting behind smaller work) starving on the
				// admission path §7 calls "the oldest highest-priority
				// pending".
				res.Add(used, t.Requires)
				continue
			}
		}
		// Budget last: it is the only check that mutates, and a task rejected
		// by an earlier check must not have spent anything.
		//
		// Charged once per task, on its first admission. A retry re-enters
		// through pending (§5.1) so max_running and the quota apply to it
		// again — those are about what is in flight right now — but the money
		// is not: §8.5 is a budget for work, and a task that failed and came
		// back is the same work. Charging per attempt let three attempts of one
		// task exhaust a window sized for three tasks, and the correction from
		// Complete.cost_micro subtracts one estimate, not three.
		if t.Attempt == 0 {
			ok, retryAfter, err := c.st.Spend(now, q.ID, t.EstCostMicro)
			if err != nil {
				return err
			}
			if !ok {
				if err := c.st.Hold(now, t.ID, &fabricv0.Error{
					Code: "BUDGET_EXCEEDED", Retryable: true,
					RetryAfterMs: uint32(retryAfter.Milliseconds()),
					Message:      "queue " + q.ID + " budget exhausted for this window",
				}); err != nil {
					return err
				}
				continue
			}
		}
		admitted, err := c.st.Admit(now, t.ID)
		if err != nil {
			return err
		}
		if !admitted {
			// The row moved after Pending read it — cancelled, or its deadline
			// expired in the statement above. Give the estimate back: nothing
			// will run, so nothing should be billed.
			if t.Attempt == 0 {
				if err := c.st.Refund(q.ID, t.EstCostMicro); err != nil {
					return err
				}
			}
			continue
		}
		res.Add(used, t.Requires)
		slots--
	}
	return nil
}
