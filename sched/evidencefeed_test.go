package sched_test

// Coordinator-level Phase-7 decision feed: real placements through the real
// coordinator + real worker over the in-proc bus, with the evidence engine
// attached. These tests prove the two properties the packet demands: shadow on
// (feed attached, gate off) leaves placements identical to a coordinator with
// no engine while the engine's stats differ; and once the operator gate is
// armed and a real placement has recorded a comparison window, the applied
// order is the engine's proposed order.

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

var (
	nodeTotal = map[string]int64{"cpu_milli": 8000, "vram_bytes": 24 << 30}
	taskNeed  = map[string]int64{"cpu_milli": 2000, "vram_bytes": 8 << 30}
)

// efx is a mini version of the red-team fx harness (same shapes, no sleeps)
// plus the Phase-7 evidence engine.
type efx struct {
	t     *testing.T
	clk   *clock
	st    *store.Store
	bus   *inproc.Bus
	co    *sched.Coordinator
	ev    *evidence.Store
	ctx   context.Context
	gates map[string]chan struct{}
}

func newEFx(t *testing.T, activate bool) *efx {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	clk := &clock{now: t0}
	b := inproc.New()
	// The engine clock is the coordinator's clock so recorded observations are
	// fresh against the placement-cycle "now" (no wall clock anywhere).
	ev := evidence.New(evidence.Config{Clock: clk.Now})
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: "home", Now: clk.Now, Log: quiet(),
		PlacementEvidence: ev, PlacementEvidenceActivate: activate,
	})
	if err := co.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); co.Close(); st.Close() })
	return &efx{t: t, clk: clk, st: st, bus: b, co: co, ev: ev, ctx: ctx, gates: map[string]chan struct{}{}}
}

// addModelWorker registers one llm.generate worker for a model contract on
// node; the handler answers immediately, so one cycle both places and runs.
func (e *efx) addModelWorker(node string) {
	e.t.Helper()
	e.gates[node] = make(chan struct{})
	w := worker.New(worker.Config{
		Bus: e.bus, Cell: "home", ID: testWorkerID(node), Node: node, BootID: "boot",
		Total: nodeTotal, MaxConcurrency: 4, Now: e.clk.Now, Log: quiet(),
	})
	w.Register(&fabricv0.Capability{
		Name:       "llm.generate",
		Attrs:      map[string]string{"model": "m@1", "ctx": "1024", "loaded": "true"},
		Requires:   &fabricv0.Resources{Units: taskNeed},
		Idempotent: true, RequestFp: []byte("fp"),
	}, func(_ context.Context, _ []byte) ([]byte, error) {
		// First call blocks so a test can read the lease owner before the
		// task completes and clears it; a closed gate lets later calls
		// through immediately (deterministic, no sleeps in the test).
		<-e.gates[node]
		return []byte("done"), nil
	})
	if err := w.Serve(e.ctx); err != nil {
		e.t.Fatalf("serve %s: %v", node, err)
	}
	if err := w.Heartbeat(e.ctx, e.clk.Now()); err != nil {
		e.t.Fatalf("heartbeat %s: %v", node, err)
	}
	e.t.Cleanup(func() { w.Close() })
}

// seedNode records 20 failures (bad) or 20 successes (good) for one node's
// contract, so the engine's proposed order flips between the two nodes.
func seedNode(t *testing.T, ev *evidence.Store, node string, bad bool) {
	t.Helper()
	kind := evidence.KindSuccess
	if bad {
		kind = evidence.KindFailure
	}
	key := evidence.Key{Provider: node, Contract: evidence.Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}}
	for i := 0; i < 20; i++ {
		if _, err := ev.Record(evidence.RecordInput{Key: key, Kind: kind, Latency: time.Duration(i) * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
	}
}

// submitModel enqueues one llm.generate task.
func (e *efx) submitModel(label string) string {
	e.t.Helper()
	id, _, err := e.st.Submit(e.clk.Now(), store.Submission{
		Queue: "batch", Capability: "llm.generate", RequestFP: []byte("fp"),
		Request: []byte(label), Requires: taskNeed, Idempotent: true, MaxAttempts: 3,
	})
	if err != nil {
		e.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

// releaseAll lets every blocked handler finish (test cleanup only).
func (e *efx) releaseAll() {
	for node := range e.gates {
		select {
		case <-e.gates[node]: // already released
		default:
			close(e.gates[node])
		}
	}
}

func (e *efx) cycle() {
	e.t.Helper()
	if err := e.co.CycleNow(e.ctx); err != nil {
		e.t.Fatalf("cycle: %v", err)
	}
}

// leaseOwner waits until the task row shows a lease owner and returns the node
// half of the worker id.
func (e *efx) leaseOwner(id string) string {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		task, err := e.st.Get(id)
		if err != nil {
			e.t.Fatal(err)
		}
		if task.LeaseOwner != "" {
			return workerNodeOf(task.LeaseOwner)
		}
		if task.State == "failed" || task.State == "cancelled" {
			e.t.Fatalf("task %s ended %s without a lease owner", id, task.State)
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("task %s never leased (state %s)", id, task.State)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func workerNodeOf(owner string) string {
	for i := len(owner) - 1; i >= 0; i-- {
		if owner[i] == '.' {
			return owner[:i]
		}
	}
	return owner
}

// Shadow on (feed attached, gate off) leaves real placements identical to a
// coordinator with no engine at all while the engine's stats would re-order
// the candidates — the shadow ranking is computed and exposed, never applied.
func TestEvidenceShadowOnPlacementsIdenticalWhileStatsDiffer(t *testing.T) {
	withFeed := newEFx(t, false)
	defer withFeed.releaseAll()
	withFeed.addModelWorker("A")
	withFeed.addModelWorker("B")
	seedNode(t, withFeed.ev, "A", true) // A failing under evidence
	seedNode(t, withFeed.ev, "B", false)

	plain := newEFx(t, false) // no engine: the pre-Phase-7 path
	defer plain.releaseAll()
	plain.addModelWorker("A")
	plain.addModelWorker("B")

	// The engine's stats genuinely disagree with the baseline ranking...
	shadow := withFeed.ev.Shadow([]evidence.Candidate{
		{Key: seedKeyOf("A"), Baseline: 60},
		{Key: seedKeyOf("B"), Baseline: 60},
	}, withFeed.clk.Now())
	if shadow.ProposedOrder[0] != seedKeyOf("B").String() || shadow.BaselineOrder[0] != seedKeyOf("A").String() {
		t.Fatalf("seed did not flip: baseline %v proposed %v", shadow.BaselineOrder, shadow.ProposedOrder)
	}
	if shadow.AppliedOrder[0] != seedKeyOf("A").String() {
		t.Fatalf("applied order changed while inactive: %v", shadow.AppliedOrder)
	}

	// ...yet every real placement matches the no-engine coordinator exactly.
	for i := 0; i < 2; i++ {
		idFeed := withFeed.submitModel(fmt.Sprintf("feed-%d", i))
		withFeed.cycle()
		feedOwner := withFeed.leaseOwner(idFeed)
		idPlain := plain.submitModel(fmt.Sprintf("plain-%d", i))
		plain.cycle()
		plainOwner := plain.leaseOwner(idPlain)
		if got, want := feedOwner, plainOwner; got != want {
			t.Fatalf("placement %d = %q with shadow on vs %q without; shadow must never apply", i, got, want)
		}
	}
	st := withFeed.co.PlacementEvidenceStatus()
	if !st.Enabled || st.Active {
		t.Fatalf("feed status = %+v, want enabled but inactive", st)
	}
	if st.ComparisonWindows != 2 || st.Decisions != 2 {
		t.Fatalf("decision audit = %+v, want 2 windows and 2 decisions", st)
	}
	for _, d := range st.Recent {
		if d.ScorerVersion != 0 || d.Provider == "" || d.Rank < 0 {
			t.Fatalf("decision row = %+v, want baseline-only with a real provider/rank", d)
		}
	}
}

// With the operator gate armed, the engine refuses to activate until a real
// placement has recorded a comparison window; the first placement is baseline,
// and the second placement follows the engine's proposed order.
func TestEvidenceActivatedAppliesProposedOrderAfterWindow(t *testing.T) {
	e := newEFx(t, true) // -placement-evidence-activate
	defer e.releaseAll()
	e.addModelWorker("A")
	e.addModelWorker("B")
	seedNode(t, e.ev, "A", true)
	seedNode(t, e.ev, "B", false)

	if st := e.co.PlacementEvidenceStatus(); st.Active {
		t.Fatal("engine armed before any comparison window")
	}
	first := e.submitModel("first")
	e.cycle()
	if got := e.leaseOwner(first); got != "A" {
		t.Fatalf("first placement = %q, want the baseline winner A (no window yet)", got)
	}
	if st := e.co.PlacementEvidenceStatus(); !st.Enabled || st.Active || st.ComparisonWindows != 1 {
		t.Fatalf("status after first placement = %+v, want enabled, inactive, 1 window", st)
	}
	// The next cycle arms the gate (a window now exists) before placing.
	second := e.submitModel("second")
	e.cycle()
	if got := e.leaseOwner(second); got != "B" {
		t.Fatalf("second placement = %q, want the proposed winner B once the gate armed", got)
	}
	if st := e.co.PlacementEvidenceStatus(); !st.Active || st.Revision != 1 {
		t.Fatalf("status after activation = %+v", st)
	}
	if ex, ok := e.co.PlacementExplain(evidence.Candidate{Key: seedKeyOf("A"), Baseline: 60}, e.clk.Now()); !ok || ex.Adjustment >= 0 {
		t.Fatalf("explain for failing A = %+v ok=%v", ex, ok)
	}
}

func seedKeyOf(node string) evidence.Key {
	return evidence.Key{Provider: node, Contract: evidence.Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}}
}
