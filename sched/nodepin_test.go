package sched_test

// Journey-7A hard source-node placement (CT14): a job carrying a required node
// ("required-node:<node>", written by the root fabric.Node option into the
// task's durable scope) is a FENCE, not the +20 scope preference. Placement
// must match only that node's workers, remote capacity never substitutes, and
// a reaped attempt is requeued for the same node rather than drifted
// elsewhere. These tests drive the real coordinator + worker path (redteam's
// fx harness, deterministic fake clock).

import (
	"testing"
	"time"

	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

var (
	fourCPU = map[string]int64{"cpu_milli": 4000}
	twoCPU  = map[string]int64{"cpu_milli": 2000}
)

// submitScope enqueues a test.echo task with an explicit durable scope, the
// same submission shape fx.submit uses plus the locality pin.
func (f *fx) submitScope(label, scope string, idempotent bool, maxAttempts int64) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		Request: []byte(label), Requires: oneCPU, Idempotent: idempotent,
		MaxAttempts: maxAttempts, Scope: scope,
	})
	if err != nil {
		f.t.Fatalf("submit %s (scope %q): %v", label, scope, err)
	}
	return id
}

// eventuallyTrue polls a predicate briefly. The coordinator and workers run on
// their own goroutines over a fake clock, so "the assign round trip landed" is
// an event, not an instant; the deadline is a deadlock bound, not a measured
// duration (the same shape as fx.waitState).
func eventuallyTrue(f *fx, label string, pred func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.t.Fatalf("condition never became true: %s", label)
}

func taskOn(f *fx, id string) *store.Task {
	f.t.Helper()
	return f.get(id)
}

// TestNodePinIgnoresRemoteCapacity: the job is pinned to A while B advertises
// four times the capacity; placement still goes to A — capacity never
// overrides a hard source-host pin
// (fixture job-invalid-ct14-remote-capacity-locality).
func TestNodePinIgnoresRemoteCapacity(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, true) // blocking: holds the running state
	b := f.addWorker("B", fourCPU, nil, true, false)
	id := f.submitScope("pin-a", worker.RequiredNodeScopePrefix+"A", true, 3)

	f.cycle()
	f.waitState(id, "running")
	if got := taskOn(f, id).LeaseNode; got != "A" {
		t.Fatalf("pinned job leased on node %q, want A (B's spare capacity must not substitute)", got)
	}
	select {
	case <-b.ran:
		t.Fatal("the remote, higher-capacity worker B ran a job pinned to node A")
	default:
	}
	if held := b.w.Ledger().Held(); held != 0 {
		t.Fatalf("remote worker B holds %d reservations for a job pinned to A", held)
	}
	if held := a.w.Ledger().Held(); held != 1 {
		t.Fatalf("required-node worker A holds %d reservations, want 1", held)
	}
}

// TestNodePinRequiredNodeOfflineWaits: the required node is absent while live
// remote capacity exists. The job waits in eligible — placement never falls
// back to B.
func TestNodePinRequiredNodeOfflineWaits(t *testing.T) {
	f := newFx(t)
	b := f.addWorker("B", fourCPU, nil, true, false)
	id := f.submitScope("pin-missing", worker.RequiredNodeScopePrefix+"C", true, 3)

	f.cycle()
	f.cycle()
	if got := taskOn(f, id).State; got != "eligible" {
		t.Fatalf("job pinned to an offline node = %q, want eligible (waiting, never remote)", got)
	}
	if held := b.w.Ledger().Held(); held != 0 {
		t.Fatalf("job pinned to an offline node was placed on B: %d reservations held", held)
	}
}

// TestNodePinStaleRequiredNodeRefused: the required node's only worker row is
// dead to placement (16 s of silence) while remote capacity is live. The job
// must not move to remote capacity while its required node is stale.
func TestNodePinStaleRequiredNodeRefused(t *testing.T) {
	f := newFx(t)
	f.addWorker("A", oneCPU, nil, true, false) // heartbeats once, in Serve
	b := f.addWorker("B", fourCPU, nil, true, false)
	id := f.submitScope("pin-stale", worker.RequiredNodeScopePrefix+"A", true, 3)

	f.clk.Advance(16 * time.Second) // A is now dead to placement
	f.cycle()
	if got := taskOn(f, id).State; got != "eligible" {
		t.Fatalf("job pinned to a stale required node = %q, want eligible", got)
	}
	if held := b.w.Ledger().Held(); held != 0 {
		t.Fatalf("stale required node fell back to B: %d reservations held", held)
	}
}

// TestNodePinReconcileDoesNotMoveTheJob: a pinned job whose lease is reaped
// (attempt loss) is requeued — and the coordinator's reconciliation still will
// not move it to remote capacity while its required node cannot take it; it
// waits on the pin.
func TestNodePinReconcileDoesNotMoveTheJob(t *testing.T) {
	f := newFx(t)
	f.addWorker("A", oneCPU, nil, true, true) // blocking: holds the first attempt
	b := f.addWorker("B", fourCPU, nil, true, false)
	id := f.submitScope("pin-recover", worker.RequiredNodeScopePrefix+"A", true, 3)

	f.cycle()
	f.waitState(id, "running")
	if got := taskOn(f, id).LeaseNode; got != "A" {
		t.Fatalf("first lease on node %q, want A", got)
	}

	// The lease expires (nothing renewed it) and the reaper requeues the
	// idempotent task; the required node is now dead to placement (silent for
	// 31 s) and still holds the old attempt. Reconciliation must leave the job
	// waiting on its pin — never relocate it to B's idle capacity.
	f.clk.Advance(sched.LeaseTTL + time.Second)
	f.cycle()
	f.cycle()
	if got := taskOn(f, id).State; got != "eligible" && got != "pending" {
		t.Fatalf("pinned job after reconcile = %q, want eligible/pending", got)
	}
	if held := b.w.Ledger().Held(); held != 0 {
		t.Fatalf("reconciliation moved the pinned job to B: %d reservations held", held)
	}
}

// TestNodePinConcurrentJobsShareTheRequiredDevice: two pinned jobs run on the
// required node under its own ledger rules; neither is diverted to the idle
// remote node, and the required node's ledger books both.
func TestNodePinConcurrentJobsShareTheRequiredDevice(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", twoCPU, nil, true, true) // room for two of oneCPU
	b := f.addWorker("B", fourCPU, nil, true, false)
	one := f.submitScope("pin-one", worker.RequiredNodeScopePrefix+"A", true, 3)
	two := f.submitScope("pin-two", worker.RequiredNodeScopePrefix+"A", true, 3)

	f.cycle()
	f.waitState(one, "running")
	f.waitState(two, "running")
	if got := taskOn(f, one).LeaseNode; got != "A" {
		t.Fatalf("job one leased on %q, want A", got)
	}
	if got := taskOn(f, two).LeaseNode; got != "A" {
		t.Fatalf("job two leased on %q, want A", got)
	}
	eventuallyTrue(f, "both jobs accepted on the required node", func() bool {
		return a.w.Ledger().Held() == 2
	})
	if held := b.w.Ledger().Held(); held != 0 {
		t.Fatalf("remote node B holds %d reservations for pinned jobs", held)
	}
}
