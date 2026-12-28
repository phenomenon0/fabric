package sched_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// TestTheSweepOnlyRunsWhenAnOperatorAsksForIt is the wiring test for
// Config.EventRetention, and both halves of it matter.
//
// The "on" half is the obvious one: a knob nothing reads is a knob that lies.
// PruneEvents is unit-tested in store, but until the coordinator calls it a
// fabricd started with -event-retention deletes nothing and says nothing.
//
// The "off" half is the one worth guarding. Zero means keep forever, and zero
// is the default every existing deployment already runs with — so a sweep that
// treated an unset duration as "prune everything older than now" would, on the
// first cycle after an upgrade, silently delete the journal of every task the
// fleet has ever finished. That is not a bug that fails a build; it is one that
// is noticed the next time somebody needs the trail.
func TestTheSweepOnlyRunsWhenAnOperatorAsksForIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		keep time.Duration
		want int // journal rows left on a task finalized an hour ago
	}{
		{"retention configured", time.Minute, 0},
		{"retention unset", 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
			if err != nil {
				t.Fatalf("store: %v", err)
			}
			t.Cleanup(func() { st.Close() })
			clk := &clock{now: t0}
			ctx, cancel := context.WithCancel(context.Background())
			co := sched.New(sched.Config{
				Store: st, Bus: inproc.New(), Cell: "home", Now: clk.Now,
				EventRetention: tc.keep, Log: quiet(),
			})
			if err := co.Start(ctx); err != nil {
				t.Fatalf("coordinator: %v", err)
			}
			// Cancel before Close, in that order: Close waits on the
			// coordinator's goroutine and the context is what stops it.
			t.Cleanup(func() { cancel(); co.Close() })

			id, _, err := st.Submit(clk.Now(), store.Submission{
				Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
				Requires: oneCPU, Idempotent: true,
			})
			if err != nil {
				t.Fatalf("submit: %v", err)
			}
			if _, err := st.Admit(clk.Now(), id); err != nil {
				t.Fatalf("admit: %v", err)
			}
			epoch, err := st.Lease(clk.Now(), id, "omen.a", clk.Now().Add(time.Minute), oneCPU)
			if err != nil {
				t.Fatalf("lease: %v", err)
			}
			if err := st.Commit(clk.Now(), id, epoch, "omen.a", []byte("done"), "", nil); err != nil {
				t.Fatalf("commit: %v", err)
			}
			before, err := st.Events(id, 0)
			if err != nil {
				t.Fatalf("events: %v", err)
			}
			if len(before) != 4 {
				t.Fatalf("journal has %d rows, the case table is written against 4", len(before))
			}

			clk.Advance(time.Hour)
			if err := co.CycleNow(ctx); err != nil {
				t.Fatalf("cycle: %v", err)
			}

			got, err := st.Events(id, 0)
			if err != nil {
				t.Fatalf("events: %v", err)
			}
			if len(got) != tc.want {
				t.Errorf("journal has %d rows after a cycle with EventRetention=%v, want %d",
					len(got), tc.keep, tc.want)
			}
		})
	}
}

// TestADrainingWorkerReachesTheCoordinatorAsDraining follows the flag the rest
// of the way. worker.Drain sets it and the worker's own tests prove the advert
// carries it; this is the next two hops — the heartbeat into FABRIC_WORKERS and
// the coordinator's read of it — and it is where the bit would be lost
// silently, because losing it costs nothing visible. The worker also refuses
// locally, so placement would still not run work on a draining node; it would
// just burn an assign round trip per task per cycle discovering that, for the
// whole shutdown window, on every node being drained at once.
//
// sched/place.go skips a candidate whose Worker.Draining is set. That line has
// been there since before anything set the flag; this is the test that the
// field it reads is now something other than always-false.
func TestADrainingWorkerReachesTheCoordinatorAsDraining(t *testing.T) {
	f := newFx(t)
	w := f.addWorker("leaving", oneCPU, nil, true, false)
	w.heartbeat()

	if got := drainingIn(t, f, "leaving"); got {
		t.Fatal("worker advertises draining before it was asked to drain")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.w.Drain(ctx); err != nil { // nothing held: returns as soon as it has announced
		t.Fatalf("drain: %v", err)
	}
	w.heartbeat()

	if got := drainingIn(t, f, "leaving"); !got {
		t.Error("the coordinator's view of a draining worker says draining=false: placement goes on " +
			"scoring a node that is shutting down, and every task sent there is refused and re-queued " +
			"until the process exits")
	}
}

func drainingIn(t *testing.T, f *fx, id string) bool {
	t.Helper()
	ws, err := f.st.Workers()
	if err != nil {
		t.Fatalf("workers: %v", err)
	}
	for _, w := range ws {
		if w.ID == testWorkerID(id) {
			return w.Draining
		}
	}
	t.Fatalf("worker %s is not in the coordinator's view at all", id)
	return false
}
