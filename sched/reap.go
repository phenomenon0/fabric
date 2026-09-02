package sched

import (
	"time"

	"github.com/phenomenon0/fabric/store"
)

// reap is §5.3's expiry statement, run at the top of every cycle.
//
// It is one set-based UPDATE in the store rather than a scan here: the
// coordinator must not hold a list of leases in memory that can disagree with
// the table the fence reads. The epoch is not reset, so the dead owner's late
// COMMIT still fails the fence — that is the whole point of the statement.
func (c *Coordinator) reap(now time.Time) ([]store.Reaped, error) {
	return c.st.Reap(now)
}
