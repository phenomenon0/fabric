// Metrics is the coordinator's scrape surface: Prometheus text format, written
// by hand, no dependency and no registry. Two rules decide its whole shape.
//
// **Counters come from memory, gauges come from SQL.** A counter must never be
// derived from task_events, because PruneEvents deletes rows — a counter read
// off that table decreases, and rate() over a decreasing counter reports a
// reset that never happened. So everything that COUNTS is an atomic bumped at
// the site of the event, and everything that MEASURES is a query answered at
// scrape time.
//
// **The scrape goroutine never touches cycle-goroutine state.** c.sick and the
// pass maps carry no lock because a single goroutine owns them (§8, serial()),
// so the handler reads neither: gauges come off store's read pool, which
// store.Store was built to allow ("r is a read-only pool so Watch, Await and
// the HTTP surface never queue behind the scheduler's writes"), and the one
// number that lives only in the cycle's head — how many nodes are quarantined —
// is published to an atomic at the end of each cycle instead of being read.
//
// A third rule, less fundamental and more easily broken later: every label
// value comes from a bounded set. Queue ids are seeded, task states carry a
// CHECK, node names are the fleet, resource names are the advert, outcomes are
// literals in this package. Never worker_id — it is <node>.<boot_id> and mints
// a fresh value on every worker restart, so a series labelled by it grows
// without bound on exactly the flapping node that most needs watching.
package sched

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// otherLabel is where a label value the tables below do not know about lands.
// Ignoring an unknown value would hide a wiring bug and admitting it would
// grow the series count, so it is folded into one bucket that is zero in a
// healthy process — visible if it ever moves, harmless if it does.
const otherLabel = "other"

// family is a labelled counter whose label values are fixed when the
// Coordinator is built. Pre-populating is what lets the scrape read it without
// a lock: after New the map is never written, only the atomics inside it are.
type family struct {
	help string
	vals map[string]*atomic.Uint64
}

func newFamily(help string, labels ...string) *family {
	f := &family{help: help, vals: make(map[string]*atomic.Uint64, len(labels)+1)}
	for _, l := range append(labels, otherLabel) {
		f.vals[l] = &atomic.Uint64{}
	}
	return f
}

func (f *family) add(label string, n uint64) {
	v, ok := f.vals[label]
	if !ok {
		v = f.vals[otherLabel]
	}
	v.Add(n)
}

// Assign outcomes, one per way a candidate can end. Placement walks candidates
// until one accepts, so a single task can contribute several of these.
const (
	assignPlaced      = "placed"
	assignUnreachable = "unreachable" // the request itself failed: timeout, or nothing subscribed
	assignMalformed   = "malformed"   // something answered and it was not an AssignAck
	assignRefused     = "refused"     // a well-formed no: full ledger, fingerprint mismatch
	assignStale       = "stale_coordinator"
)

// Reap outcomes, named for what the reaper's three-way CASE did to the row
// rather than for the state it wrote, because "requeued" is the thing an
// operator is looking for and 'pending' is how it is spelled.
const (
	reapRequeued = "requeued"
	reapBlocked  = "blocked"
	reapFailed   = "failed"
)

const (
	outcomeSucceeded = "succeeded"
	outcomeFailed    = "failed"
)

// metrics is every number this process counts. Values only — the numbers it
// measures are read from the ledger at scrape time and appear nowhere here.
type metrics struct {
	cycles     atomic.Uint64 // scheduler cycles completed
	cycleNanos atomic.Uint64 // summed cycle duration; with cycles, a mean per scrape via rate()
	budgetOut  atomic.Uint64 // passes that hit placeBudget and deferred the rest of the queue

	expired   *family // by reap outcome
	assigned  *family // by assign outcome
	unauth    *family // by task-op
	completed *family // by outcome

	quarantines atomic.Uint64 // nodes taken out, cumulative
	quarantined atomic.Int64  // nodes currently sitting out; published by the cycle, never read from c.sick
}

func newMetrics() *metrics {
	return &metrics{
		expired: newFamily("leases the reaper expired, by what it did to the task",
			reapRequeued, reapBlocked, reapFailed),
		assigned: newFamily("assign attempts, by how the candidate answered",
			assignPlaced, assignUnreachable, assignMalformed, assignRefused, assignStale),
		// The seven per-worker task-op lanes of §A.3.2. These are this
		// package's own literals at the checkWorker call sites, never a string
		// off the wire.
		unauth: newFamily("task-op messages denied by the §A.3.5 identity check, by op",
			"start", "renew", "progress", "complete", "runappend", "runread", "block"),
		completed: newFamily("completions the fence accepted, by outcome",
			outcomeSucceeded, outcomeFailed),
	}
}

// WriteMetrics renders the current state in Prometheus text format.
//
// Every ledger read happens before a single byte is written, so an error here
// means the caller has an untouched writer rather than half an exposition —
// a truncated scrape parses as a set of series that silently lost the rest.
func (c *Coordinator) WriteMetrics(w io.Writer) error {
	tasks, err := c.st.TasksByQueueState()
	if err != nil {
		return err
	}
	running, err := c.st.RunningByNode()
	if err != nil {
		return err
	}
	reserved, err := c.st.ReservedByNode()
	if err != nil {
		return err
	}
	workers, err := c.st.Workers()
	if err != nil {
		return err
	}
	queues, err := c.st.Queues()
	if err != nil {
		return err
	}
	// Queues comes back ordered by pass, which every cycle rewrites — worse
	// than unordered for the diff-two-scrapes habit, so it is re-sorted here.
	slices.SortFunc(queues, func(a, b store.Queue) int { return strings.Compare(a.ID, b.ID) })
	now := c.now()

	var b bytes.Buffer
	m := c.metrics

	// Counters first: they are what alerts are written against.
	counter(&b, "fabric_sched_cycles_total", "scheduler cycles completed", m.cycles.Load())
	// Float, not integer seconds: a healthy cycle is milliseconds, so a
	// truncating counter reads 0 for hours and rate() over it reads 0 —
	// which is the exact number placeBudget is judged by.
	counter(&b, "fabric_sched_cycle_seconds_total",
		"summed cycle duration; divide by fabric_sched_cycles_total for the mean",
		float64(m.cycleNanos.Load())/float64(time.Second))
	counter(&b, "fabric_sched_place_budget_exhausted_total",
		"placement passes that spent placeBudget and deferred the rest of the queue", m.budgetOut.Load())
	counter(&b, "fabric_coordinator_bytes_in_total",
		"task data accepted by this coordinator; Invariant III's spill rule is judged on it", c.BytesIn())
	counter(&b, "fabric_store_write_txns_total",
		"write transactions begun; §5.3's RENEW batching is judged on it", c.st.Txns())
	counter(&b, "fabric_nodes_quarantined_total",
		"nodes taken out of placement for repeated lease expiry", m.quarantines.Load())

	labelled(&b, "fabric_leases_expired_total", "outcome", m.expired)
	labelled(&b, "fabric_assign_total", "outcome", m.assigned)
	labelled(&b, "fabric_unauthorized_total", "op", m.unauth)
	labelled(&b, "fabric_tasks_completed_total", "outcome", m.completed)

	// Gauges. Every map is walked in sorted order, which is not cosmetic: a
	// diff of two scrapes is the cheapest way to see what moved, and Go's map
	// order would make every line look changed.
	gaugeHead(&b, "fabric_tasks", "tasks in the ledger by queue and state")
	for _, q := range slices.Sorted(maps.Keys(tasks)) {
		for _, st := range slices.Sorted(maps.Keys(tasks[q])) {
			fmt.Fprintf(&b, "fabric_tasks{queue=\"%s\",state=\"%s\"} %d\n", esc(q), esc(st), tasks[q][st])
		}
	}

	gaugeHead(&b, "fabric_node_running", "leased or running tasks per physical node")
	for _, n := range slices.Sorted(maps.Keys(running)) {
		fmt.Fprintf(&b, "fabric_node_running{node=\"%s\"} %d\n", esc(n), running[n])
	}

	gaugeHead(&b, "fabric_node_reserved", "resources reserved per node, by resource name")
	for _, n := range slices.Sorted(maps.Keys(reserved)) {
		for _, r := range slices.Sorted(maps.Keys(reserved[n])) {
			fmt.Fprintf(&b, "fabric_node_reserved{node=\"%s\",resource=\"%s\"} %d\n", esc(n), esc(r), reserved[n][r])
		}
	}

	// Labelled by node, not by worker id: see the cardinality rule at the top.
	// Which means the several worker processes a node may run (one adapter per
	// model, the shape §8.3's quota aggregation exists for) have to be
	// collapsed here — one label set emitted twice makes Prometheus reject the
	// whole scrape, so the duplicate would cost every other metric too.
	health := map[string]nodeHealth{}
	for _, wk := range workers {
		h, seen := health[wk.Node]
		age := now.Sub(wk.LastHeartbeat).Seconds()
		// The freshest heartbeat on the machine, because one live process is
		// what makes the node reachable. Draining takes the other quantifier:
		// the node stops taking work only once every process on it has.
		if !seen || age < h.age {
			h.age = age
		}
		h.draining = (!seen || h.draining) && wk.Draining
		health[wk.Node] = h
	}
	gaugeHead(&b, "fabric_worker_heartbeat_age_seconds", "time since the freshest heartbeat from any worker on the node")
	for _, n := range slices.Sorted(maps.Keys(health)) {
		fmt.Fprintf(&b, "fabric_worker_heartbeat_age_seconds{node=\"%s\"} %g\n", esc(n), health[n].age)
	}
	gaugeHead(&b, "fabric_worker_draining", "1 when every worker on the node is draining and it takes no new work")
	for _, n := range slices.Sorted(maps.Keys(health)) {
		fmt.Fprintf(&b, "fabric_worker_draining{node=\"%s\"} %d\n", esc(n), b2i(health[n].draining))
	}

	gaugeHead(&b, "fabric_nodes_quarantined", "nodes currently passed over by placement")
	fmt.Fprintf(&b, "fabric_nodes_quarantined %d\n", m.quarantined.Load())

	gaugeHead(&b, "fabric_queue_weight", "§7 stride weight")
	for _, q := range queues {
		fmt.Fprintf(&b, "fabric_queue_weight{queue=\"%s\"} %g\n", esc(q.ID), q.Weight)
	}
	// Only the queues that HAVE a cap get a series: an absent max_running is
	// unbounded, and 0 would read as "nothing may run here".
	gaugeHead(&b, "fabric_queue_max_running", "§7 concurrency cap, absent when the queue is unbounded")
	for _, q := range queues {
		if q.MaxRunning != nil {
			fmt.Fprintf(&b, "fabric_queue_max_running{queue=\"%s\"} %d\n", esc(q.ID), *q.MaxRunning)
		}
	}
	gaugeHead(&b, "fabric_queue_spent_micro", "§8.5 micro-USD charged in the current budget window")
	for _, q := range queues {
		fmt.Fprintf(&b, "fabric_queue_spent_micro{queue=\"%s\"} %d\n", esc(q.ID), q.SpentMicro)
	}

	_, err = w.Write(b.Bytes())
	return err
}

// counter takes the value as any so a uint64 prints exact and a float64
// prints as %g: bytes_in outgrows float64's integers, and cycle seconds are
// fractions, and %v is the one verb that is right for both.
func counter(b *bytes.Buffer, name, help string, v any) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n%s %v\n", name, help, name, name, v)
}

func labelled(b *bytes.Buffer, name, label string, f *family) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n", name, f.help, name)
	for _, k := range slices.Sorted(maps.Keys(f.vals)) {
		fmt.Fprintf(b, "%s{%s=\"%s\"} %d\n", name, label, esc(k), f.vals[k].Load())
	}
}

func gaugeHead(b *bytes.Buffer, name, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
}

var escaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// esc is the text format's label-value escaping. Node and resource names reach
// here from an operator's -node flag and from a worker's advert, so one stray
// quote would otherwise make the whole scrape — every series, not just this
// one — unparseable. Its result is emitted with %s inside literal quotes,
// never %q: %q is Go's quoting, which would escape these backslashes a second
// time and turn one quote in a node name into \\" on the wire.
func esc(s string) string { return escaper.Replace(s) }

// nodeHealth is one machine's worth of worker rows, collapsed.
type nodeHealth struct {
	age      float64
	draining bool
}

func b2i(v bool) int {
	if v {
		return 1
	}
	return 0
}
