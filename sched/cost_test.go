package sched_test

import (
	"testing"

	"github.com/phenomenon0/fabric/store"
)

// §8.5's second half. Admission charges the estimate, because it has to decide
// before the work happens; the handler knows the real number and reports it, and
// the queue's window has to end up holding the actual — otherwise a queue whose
// estimates are twice reality runs at half its budget forever, and one whose
// estimates are half stays over budget with a counter that says it is fine.
//
// The unreported case is the other half of the same rule and is not a bug: a
// local adapter that says nothing leaves the estimate standing, which is the
// only safe reading. Reporting zero and reporting nothing are different claims
// (§8.5) and the counter has to tell them apart.
func TestAReportedCostReplacesTheEstimateInTheQueueWindow(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: ptrInt64(4),
		BudgetMicro: ptrInt64(1000), BudgetWindowMS: ptrInt64(60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	w := f.addWorker("A", oneCPU, nil, true, false)

	// Estimated at 100, actually cost 30.
	actual := int64(30)
	w.mu.Lock()
	w.cost = &actual
	w.mu.Unlock()

	id := f.submitCost("cheap", 100)
	f.cycle()
	f.waitState(id, "succeeded")

	if got := f.get(id); got.CostMicro == nil || *got.CostMicro != actual {
		t.Errorf("cost_micro = %v, want %d on the row: §8.5 makes the actual part of the "+
			"task's record, not just of a counter", got.CostMicro, actual)
	}
	if got := f.spent("batch"); got != actual {
		t.Fatalf("queue spent %d after a task estimated at 100 that cost %d; an estimate "+
			"that is never corrected is a budget that drifts every cycle", got, actual)
	}

	// Nothing reported: the estimate stands, and it is the whole estimate.
	w.mu.Lock()
	w.cost = nil
	w.mu.Unlock()
	quiet := f.submitCost("quiet", 40)
	f.cycle()
	f.waitState(quiet, "succeeded")
	if got := f.get(quiet); got.CostMicro != nil {
		t.Errorf("cost_micro = %v for a handler that reported nothing, want NULL: silence is "+
			"not a claim that the work was free", *got.CostMicro)
	}
	if want := actual + 40; f.spent("batch") != want {
		t.Errorf("queue spent %d, want %d: an unreported task keeps its estimate, or every "+
			"adapter that does not implement ReportCost quietly refunds itself",
			f.spent("batch"), want)
	}
}

func (f *fx) spent(queue string) int64 {
	f.t.Helper()
	qs, err := f.st.Queues()
	if err != nil {
		f.t.Fatalf("queues: %v", err)
	}
	for _, q := range qs {
		if q.ID == queue {
			return q.SpentMicro
		}
	}
	f.t.Fatalf("no queue %q", queue)
	return 0
}
