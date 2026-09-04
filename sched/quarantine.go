package sched

import (
	"time"

	"github.com/phenomenon0/fabric/store"
)

const (
	// quarantineAfter is how many consecutive cycles-with-an-expiry it takes on
	// one node before placement stops choosing it. Three, not one: a single
	// expiry is ordinary — a restart, a blip, a machine that swapped — and the
	// reaper already answers it by requeuing. Three in a row with nothing
	// completed in between is a property of the node, not an event on it.
	quarantineAfter = 3
	// quarantineFor is how long a node sits out. Long enough to be worth more
	// than the backoff the task would take anyway, short enough that a machine
	// which was merely rebooting rejoins without an operator. It has to be the
	// short end of that range, because completing work is the only other way
	// out and a quarantined node is not being given any.
	quarantineFor = 2 * time.Minute
)

// health is one node's standing with the coordinator. Keyed by the physical
// node and never by worker id: an id is per-process (<node>.<boot_id>), so a
// machine that panics and restarts presents a fresh id every time, and a
// counter kept per id would reset on exactly the failure it exists to count.
//
// The two sources of that key agree by construction. An expiry is attributed
// from tasks.lease_node, which Lease froze off the advert; a Complete is
// attributed with store.NodeOf over the same advert's worker id, because the
// message carries the id and re-reading the row for its node would be an extra
// SELECT on the completion path to learn something the id already says.
//
// Not persisted, and that is deliberate. A new leader starts with no grudges,
// places once on the bad node, and re-learns within one cycle — which is the
// right behaviour, because the reason the old leader is gone may well be the
// reason it thought that node was sick.
type health struct {
	expiries int
	until    time.Time
}

// expired records one reaping. It counts nodes, not tasks: a machine that dies
// holding ten leases produces ten Reaped rows in a single cycle, and charging
// it ten would quarantine on the first death — which is precisely the ordinary
// event the counter is supposed to look past.
func (c *Coordinator) expired(now time.Time, reaped []store.Reaped) {
	seen := make(map[string]bool, len(reaped))
	for _, r := range reaped {
		if r.Node == "" {
			continue // leased before tasks.lease_node existed: nothing to charge
		}
		node := r.Node
		if seen[node] {
			continue
		}
		seen[node] = true
		h := c.sick[node]
		if h == nil {
			h = &health{}
			c.sick[node] = h
		}
		h.expiries++
		if h.expiries < quarantineAfter || now.Before(h.until) {
			continue
		}
		h.until = now.Add(quarantineFor)
		c.log.Warn("fabric/sched: quarantining a node that keeps losing its leases",
			"node", node, "expiries", h.expiries, "until", h.until.Format(time.RFC3339))
	}
}

// completed clears a node's record. Any Complete that LANDS counts, including
// one carrying the handler's error: the question this counter asks is whether
// the node answers, and a node that reports a failed task has answered.
// Charging it for work that was going to fail anywhere would quarantine healthy
// machines for running bad tasks.
//
// Landing is the load-bearing word. A Complete that failed §5.3's fence is the
// late answer of an attempt the reaper already took away, which is the flapping
// symptom rather than evidence against it — so the call sites are after the
// store write, not before.
func (c *Coordinator) completed(worker string) {
	delete(c.sick, store.NodeOf(worker))
}

// quarantined reports whether placement should pass this node over.
func (c *Coordinator) quarantined(node string, now time.Time) bool {
	h := c.sick[node]
	return h != nil && now.Before(h.until)
}
