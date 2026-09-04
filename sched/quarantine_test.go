package sched_test

import (
	"testing"
	"time"

	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// roomFor lifts §7's max_running on the batch queue, which defaults to 2. These
// tests are about which NODE a task goes to, and the queue gate is a different
// rule that would otherwise decide the answer first.
func roomFor(f *fx, n int64) {
	f.t.Helper()
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &n}); err != nil {
		f.t.Fatalf("set queue: %v", err)
	}
}

// sicken drives one round of "this node took a task and never gave it back":
// the task is placed, the handler enters, the clock runs past the lease, and
// the reaper acts. The handler is released afterwards so the node's own ledger
// is free for the next round — a real flap restarts the process, and this is
// that state without a second worker.New. The release lands after the reap, so
// the Complete it produces is fenced out and is not the node answering.
//
// others heartbeat too: the rounds cost 31 s each and a worker silent for 15 s
// is dead to placement (§16), so without this the "healthy" node in these tests
// would drop out of the running for reasons that have nothing to do with
// quarantine.
func sicken(f *fx, w *tw, others []*tw, label string) {
	f.t.Helper()
	f.submit(label, true, 1) // one attempt: a reaped round finalizes instead of coming back
	f.cycle()
	w.waitRan(label)

	f.clk.Advance(sched.LeaseTTL + time.Second)
	w.heartbeat()
	for _, o := range others {
		o.heartbeat()
	}
	f.cycle()

	w.releaseAll()
	w.waitDone()
	w.hold()
}

// TestANodeThatKeepsLosingItsLeasesStopsGettingWork is the flapping-node hole,
// and the reason it is a hole is in score(): a node whose attempts keep dying
// has nothing running and nothing reserved, so it scores HIGHEST on both the
// concurrency term (-20 × running/max) and the free-capacity term. Failure made
// it more attractive, strict best-first sent it the next task, and the cell's
// whole queue drained into the one machine that could not do the work.
//
// max_attempts does not cover this. It bounds one task's retries, so a bad node
// spends every task's budget in turn rather than being taken out once.
//
// The assertion is that the work moves, not that a counter moved: node A here
// advertises loaded=true and would win every placement on score alone.
func TestANodeThatKeepsLosingItsLeasesStopsGettingWork(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	bad := f.addWorker("A", map[string]int64{"cpu_milli": 4000},
		map[string]string{"loaded": "true"}, true, true) // blocking: it never answers
	good := f.addWorker("B", map[string]int64{"cpu_milli": 4000}, nil, true, false)

	for _, label := range []string{"lost-1", "lost-2", "lost-3"} {
		sicken(f, bad, []*tw{good}, label)
	}

	f.submit("after", true, 3)
	f.cycle()
	good.waitRan("after")
	if n := bad.runsOf("after"); n != 0 {
		t.Errorf("the quarantined node ran the next task %d time(s); residency (+50) must not "+
			"outrank three consecutive expiries", n)
	}
}

// TestOneDeadNodeIsChargedOnceForEveryLeaseItWasHolding is the rule that keeps
// the counter meaning what it says. A machine that dies holding four leases
// produces four Reaped rows in a single cycle, and charging it four would
// quarantine on the first death — which is the ordinary event the threshold
// exists to look past, and is already answered by requeuing. What the counter
// has to measure is repetition, so an expiry is charged per node per cycle.
func TestOneDeadNodeIsChargedOnceForEveryLeaseItWasHolding(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	bad := f.addWorker("A", map[string]int64{"cpu_milli": 4000},
		map[string]string{"loaded": "true"}, true, true)
	// A healthy peer, and it is what makes the assertion mean anything:
	// quarantine is a preference, so on a one-node cell the last task lands on
	// A whether it is quarantined or not, and the test would pass either way.
	good := f.addWorker("B", map[string]int64{"cpu_milli": 4000}, nil, true, false)

	for _, label := range []string{"a", "b", "c", "d"} {
		f.submit(label, true, 1)
	}
	f.cycle()
	for _, label := range []string{"a", "b", "c", "d"} {
		bad.waitRan(label)
	}

	f.clk.Advance(sched.LeaseTTL + time.Second)
	bad.heartbeat()
	good.heartbeat()
	f.cycle() // four expiries, one death
	bad.releaseAll()
	for range 4 {
		bad.waitDone()
	}
	bad.hold()
	// Placement takes the conservative minimum of the ledger's free capacity
	// and what the node last advertised (place.go's conservativeFree). A's last
	// advert was sent with four handlers in flight, so without a fresh one it
	// looks full and drops out of the running for a reason that is not
	// quarantine.
	bad.heartbeat()
	good.heartbeat()

	f.submit("after", true, 3)
	f.cycle()
	bad.waitRan("after") // fatals if one death took the node out
	if n := good.runsOf("after"); n != 0 {
		t.Errorf("the healthy peer ran the next task %d time(s): one death charged four times", n)
	}
}

// TestQuarantineIsAPreferenceAndNotAFence: this fabric spends most of its life
// as a one-node cell, and a fence there would stall every task in it for the
// whole quarantine window because the only machine that serves the capability
// had a bad run. Declining to place is better than placing on a suspect node
// only when there is another node to place on.
func TestQuarantineIsAPreferenceAndNotAFence(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	only := f.addWorker("A", map[string]int64{"cpu_milli": 4000},
		map[string]string{"loaded": "true"}, true, true)

	for _, label := range []string{"lost-1", "lost-2", "lost-3"} {
		sicken(f, only, nil, label)
	}

	f.submit("after", true, 3)
	f.cycle()
	only.waitRan("after") // fatals if the quarantine became a fence
}

// TestANodeThatAnswersIsForgiven: the counter asks whether the node answers,
// not whether the work succeeds. Any landed Complete clears it — including one
// carrying the handler's own error — because a node that reports a failed task
// has demonstrated the only thing being measured. Without the clear, a busy
// node accumulates unrelated expiries over hours and is eventually quarantined
// for having been up the longest.
//
// Four rounds here, two either side of the Complete: without the clear that is
// past the threshold and the node would be out.
func TestANodeThatAnswersIsForgiven(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	bad := f.addWorker("A", map[string]int64{"cpu_milli": 4000},
		map[string]string{"loaded": "true"}, true, true)
	// As above: without somewhere else for the last task to go, the preference
	// falls back to A and the test cannot tell forgiveness from quarantine.
	good := f.addWorker("B", map[string]int64{"cpu_milli": 4000}, nil, true, false)
	peers := []*tw{good}

	sicken(f, bad, peers, "lost-1")
	sicken(f, bad, peers, "lost-2")

	// A real Complete, on a live lease, from this node.
	id := f.submit("answered", true, 3)
	f.cycle()
	bad.waitRan("answered")
	held := f.get(id)
	if code := f.complete(id, "A", held.LeaseEpoch, "ok"); code != "" {
		t.Fatalf("complete was refused with %q; the test needs it to land", code)
	}
	bad.releaseAll()
	bad.waitDone()
	bad.hold()

	sicken(f, bad, peers, "lost-3")
	sicken(f, bad, peers, "lost-4")

	f.submit("after", true, 3)
	f.cycle()
	bad.waitRan("after") // fatals if the two expiries before the Complete still counted
	if n := good.runsOf("after"); n != 0 {
		t.Errorf("the healthy peer ran the next task %d time(s): the Complete did not clear the count", n)
	}
}
