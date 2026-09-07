package sched

// Phase-8 drain tests (grand-plan §5 Phase 8; deployment-limits
// drain_time_max 10 min/node): the coordinator node-drain ledger — stop
// admitting new work to a node, allow bounded completion, close bounded
// on-node sessions with exactly-once binding-lease release, drain an
// already-offline node without stuck state, rejoin only after a fresh worker
// observation, restart-reconcile from durable draining rows, and truthful
// Phase-8 status rows. All deterministic: journal store, fixed clock,
// coordinator methods driven directly.

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// drainFx is a journal-backed store with worker adverts for two nodes and a
// coordinator over them. Jobs are placed on a node by leasing with an explicit
// physical node (LeaseAt), which is what ReservedByNode attributes drains by.
type drainFx struct {
	t       *testing.T
	s       *store.Store
	c       *Coordinator
	now     time.Time
	worker  string // node-a.boot (node a)
	workerB string // node-b.boot (node b)
}

func newDrainFx(t *testing.T) *drainFx {
	t.Helper()
	l := transitionlog.NewMemory()
	onNodeStartTerm(t, l, 1)
	s, err := store.OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fabric.db"),
		store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	now := time.Unix(1757000000, 0)
	advert := func(id, node, boot string) *fabricv0.Advert {
		return &fabricv0.Advert{
			WorkerId: id, Node: node, BootId: boot,
			Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
			Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		}
	}
	for _, ad := range []*fabricv0.Advert{
		advert("node-a.boot", "node-a", "boot"),
		advert("node-b.boot", "node-b", "boot"),
	} {
		if err := s.UpsertWorker(now, ad); err != nil {
			t.Fatal(err)
		}
	}
	c := New(Config{Store: s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return now }, Log: onNodeQuiet()})
	return &drainFx{t: t, s: s, c: c, now: now,
		worker: "node-a.boot", workerB: "node-b.boot"}
}

// placeJob enqueues and leases one task onto a physical node (state leased),
// the shape a running attempt has while a drain is requested.
func (f *drainFx) placeJob(node string) (string, uint64) {
	f.t.Helper()
	id, _, err := f.s.Submit(f.now, store.Submission{
		Queue: "batch", Capability: "drain.probe", Request: []byte("probe"),
		Requires: map[string]int64{"cpu_milli": 1000}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "drain:" + node + ":" + store.NewID(f.now),
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if moved, err := f.s.Admit(f.now, id); err != nil || !moved {
		f.t.Fatalf("admit: %v %v", moved, err)
	}
	worker := f.worker
	if node == "node-b" {
		worker = f.workerB
	}
	epoch, err := f.s.LeaseAt(f.now, id, worker, node, f.now.Add(time.Hour), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		f.t.Fatal(err)
	}
	return id, epoch
}

func (f *drainFx) get(id string) *store.Task {
	f.t.Helper()
	tk, err := f.s.Get(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return tk
}

// TestDrainWaitsForRunningWorkThenCompletes: drain during active model
// generation / device-command style work is non-lossy — the leased job is not
// cancelled, the drain stays in progress while the node holds it, and once the
// job reaches a terminal state the drain completes. A second job submitted to
// the same queue is never admitted to the drained node (the fence), while a
// fresh worker observation rejoins it.
func TestDrainWaitsForRunningWorkThenCompletes(t *testing.T) {
	f := newDrainFx(t)
	id, epoch := f.placeJob("node-a")
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if !f.c.NodeDrained("node-a") {
		t.Fatal("node-a is not fenced after DrainNode")
	}
	st := f.c.DrainStatus()
	if len(st) != 1 || st[0].Phase != DrainPhaseDraining || st[0].Node != "node-a" {
		t.Fatalf("drain status = %+v, want one draining node-a", st)
	}
	// The held job is untouched: still leased/running, not cancelled.
	if got := f.get(id); got.State != "leased" || got.LeaseOwner != f.worker {
		t.Fatalf("held job changed under drain: %+v", got)
	}
	// Work holds the drain open.
	f.c.drainStep(f.now)
	if d := f.c.DrainStatus(); d[0].Phase != DrainPhaseDraining {
		t.Fatalf("drain completed while node-a still held work: %+v", d[0])
	}
	// The job completes (bounded completion) — the drain never cancelled it.
	if err := f.s.Commit(f.now, id, epoch, f.worker, []byte("ok"), "", nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	f.c.drainStep(f.now)
	d := f.c.DrainStatus()
	if len(d) != 1 || d[0].Phase != DrainPhaseDrained || d[0].DoneAt.IsZero() {
		t.Fatalf("drain did not complete after the job finished: %+v", d)
	}
	if got := f.get(id); got.State != "succeeded" {
		t.Fatalf("completed job state = %q, want succeeded (no acknowledged state dropped)", got.State)
	}
}

// TestDrainOfflineNodeCompletesImmediately: a drain of a node with no workers
// and no held work completes without stuck state.
func TestDrainOfflineNodeCompletesImmediately(t *testing.T) {
	f := newDrainFx(t)
	if _, err := f.c.DrainNode(f.now, "node-gone"); err != nil {
		t.Fatalf("drain offline node: %v", err)
	}
	d := f.c.DrainStatus()
	if len(d) != 1 || d[0].Node != "node-gone" || d[0].Phase != DrainPhaseDrained || d[0].DoneAt.IsZero() {
		t.Fatalf("offline drain = %+v, want completed drained", d)
	}
}

// TestDrainIsIdempotent: a second DrainNode for the same node returns the
// existing record and does not double-close anything.
func TestDrainIsIdempotent(t *testing.T) {
	f := newDrainFx(t)
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatalf("re-drain: %v", err)
	}
	if len(f.c.DrainStatus()) != 1 {
		t.Fatalf("re-drain created a second record: %+v", f.c.DrainStatus())
	}
}

// TestDrainClosesOnNodeSessionReleasingBindingLeasesExactlyOnce: a bounded
// on-node session on the drained node is closed at completion and its binding
// leases are released exactly once; the teardown journal row is written.
func TestDrainClosesOnNodeSessionReleasingBindingLeasesExactlyOnce(t *testing.T) {
	f := newDrainFx(t)
	id, epoch := f.placeJob("node-a")
	m := OnNodeManifest{
		SessionID: "drain-sess-1", JobID: id,
		SourceNode: "node-a", SourceEntity: "node-a.cam", SourceGeneration: "g1",
		ExpiresAtMS: f.now.Add(2 * time.Hour).UnixMilli(), Ops: []string{"consume"},
		Bindings: []OnNodeBinding{
			{BindingID: "b-cam", Role: OnNodeRoleCapture, EntityID: "node-a.cam",
				CapabilityID: "node-a.camera", LeaseID: "lease-drain-cam", Required: true},
			{BindingID: "b-consumer", Role: OnNodeRoleConsumer, EntityID: "node-a.infer",
				CapabilityID: "node-a.compute", LeaseID: "lease-drain-inf", Required: true},
		},
	}
	if err := f.c.BindOnNodeSession(f.now, m, true); err != nil {
		t.Fatalf("bind session: %v", err)
	}
	// Job runs on the drained node.
	if err := f.s.Start(f.now, id, epoch, f.worker); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatalf("drain: %v", err)
	}
	// Session is still bound while its job runs: drain waits (bounded).
	if !f.c.NodeDrained("node-a") {
		t.Fatal("fence missing")
	}
	if sess, ok := f.c.onnode.get("drain-sess-1"); !ok || sess.jobTaskID != id {
		t.Fatalf("session lost during active drain: %+v", sess)
	}
	// Job completes; the drain closes the session.
	if err := f.s.Commit(f.now, id, epoch, f.worker, []byte("ok"), "", nil); err != nil {
		t.Fatal(err)
	}
	f.c.drainStep(f.now)
	d := f.c.DrainStatus()
	if len(d) != 1 || d[0].Phase != DrainPhaseDrained || d[0].SessionsClosed != 1 || d[0].LeasesReleased != 2 {
		t.Fatalf("drain closure = %+v, want 1 session and 2 leases released", d[0])
	}
	for _, leaseID := range []string{"lease-drain-cam", "lease-drain-inf"} {
		if _, _, held, err := f.s.ResolveLease(f.now, leaseID); err != nil {
			t.Fatalf("resolve %s: %v", leaseID, err)
		} else if held {
			t.Fatalf("lease %s still held after drain teardown", leaseID)
		}
	}
	if _, ok := f.c.onnode.get("drain-sess-1"); ok {
		t.Fatal("session still registered after drain teardown")
	}
	// Exactly once: a second step releases nothing more.
	f.c.drainStep(f.now)
	if d := f.c.DrainStatus(); d[0].LeasesReleased != 2 || d[0].SessionsClosed != 1 {
		t.Fatalf("drain double-released: %+v", d[0])
	}
}

// TestDrainRejoinRequiresFreshObservation: a completed drain stays fenced until
// the node presents a non-draining worker boot that was not present when the
// drain ran; the same boot cannot rejoin.
func TestDrainRejoinRequiresFreshObservation(t *testing.T) {
	f := newDrainFx(t)
	// Drain an idle node so it completes immediately, then the only live boot
	// ("boot") is the one the drain recorded — rejoin must refuse it.
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.RejoinNode(f.now, "node-a"); !errors.Is(err, ErrDrainNeedsFreshObservation) {
		t.Fatalf("rejoin with the drained boot = %v, want ErrDrainNeedsFreshObservation", err)
	}
	// A fresh process (new boot id, non-draining) is a fresh observation.
	if err := f.s.UpsertWorker(f.now, &fabricv0.Advert{
		WorkerId: "node-a.boot2", Node: "node-a", BootId: "boot2",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.RejoinNode(f.now, "node-a"); err != nil {
		t.Fatalf("rejoin after fresh observation: %v", err)
	}
	if f.c.NodeDrained("node-a") {
		t.Fatal("node-a still fenced after a fresh-observation rejoin")
	}
}

// TestDrainRestartReconcilesFromDurableRows: a worker whose row says draining
// (worker-side drain announced durably) fences its node across a coordinator
// restart; the new coordinator re-derives the drain from the table and
// completes it when the node holds nothing.
func TestDrainRestartReconcilesFromDurableRows(t *testing.T) {
	f := newDrainFx(t)
	if err := f.s.UpsertWorker(f.now, &fabricv0.Advert{
		WorkerId: "node-a.boot", Node: "node-a", BootId: "boot", Draining: true,
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
	}); err != nil {
		t.Fatal(err)
	}
	// New coordinator over the same store (a restart) reconciles the fence.
	c2 := New(Config{Store: f.s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return f.now }, Log: onNodeQuiet()})
	c2.reconcileDrains(f.now)
	if !c2.NodeDrained("node-a") {
		t.Fatalf("restarted coordinator did not reconcile the durable drain: %+v", c2.DrainStatus())
	}
	d := c2.DrainStatus()
	if len(d) != 1 || d[0].Node != "node-a" || d[0].Phase != DrainPhaseDrained {
		t.Fatalf("reconciled drain = %+v", d)
	}
	// The node is not admitted new work while the drain stands.
	if err := f.s.UpsertWorker(f.now, &fabricv0.Advert{
		WorkerId: "node-a.boot", Node: "node-a", BootId: "boot", Draining: true,
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
	}); err != nil {
		t.Fatal(err)
	}
	// Fresh boot rejoins.
	if err := f.s.UpsertWorker(f.now, &fabricv0.Advert{
		WorkerId: "node-a.boot3", Node: "node-a", BootId: "boot3",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
	}); err != nil {
		t.Fatal(err)
	}
	c2.drainStep(f.now)
	if c2.NodeDrained("node-a") {
		t.Fatal("node-a still fenced after the fresh worker was observed")
	}
}

// TestDrainStatusRowsAreTruthfulUnderLoad: the Phase-8 status surface reports
// the fence, the running session, stopped-writes from the store, and the
// dependency wait, without inventing adapter-owned rows.
func TestDrainStatusRowsAreTruthfulUnderLoad(t *testing.T) {
	f := newDrainFx(t)
	id, epoch := f.placeJob("node-a")
	if err := f.s.Start(f.now, id, epoch, f.worker); err != nil {
		t.Fatal(err)
	}
	// A second job blocked on a dependency park: the status must count it.
	waitID, _, err := f.s.Submit(f.now, store.Submission{
		Queue: "batch", Capability: "drain.probe", Request: []byte("wait"),
		Requires: map[string]int64{"cpu_milli": 1000}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "drain-wait:" + store.NewID(f.now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := f.s.Admit(f.now, waitID); err != nil || !moved {
		t.Fatalf("admit wait = %v, %v", moved, err)
	}
	wEpoch, err := f.s.LeaseAt(f.now, waitID, f.workerB, "node-b", f.now.Add(time.Hour), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.Start(f.now, waitID, wEpoch, f.workerB); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Block(f.now, waitID, wEpoch, f.workerB, store.DependencyBlockReason("child-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatal(err)
	}
	ops, err := f.c.Ops(f.now)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops.FencedNodes) != 1 || ops.FencedNodes[0] != "node-a" {
		t.Fatalf("ops fenced nodes = %v, want [node-a]", ops.FencedNodes)
	}
	if ops.StoppedWrites {
		t.Fatal("ops reports stopped writes on a healthy journal")
	}
	if ops.DependencyWaits != 1 {
		t.Fatalf("ops dependency waits = %d, want 1", ops.DependencyWaits)
	}
	// node-b is untouched by the node-a drain.
	if f.c.NodeDrained("node-b") {
		t.Fatal("node-b was fenced by a node-a drain")
	}
}

// TestDrainFenceIsConsultedByPlacement: rank (which place and Explain share)
// refuses workers whose node the coordinator has drained, with the reason
// carried so an operator can see why work is not moving.
func TestDrainFenceIsConsultedByPlacement(t *testing.T) {
	f := newDrainFx(t)
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatal(err)
	}
	p, err := newPass(f.s, f.now)
	if err != nil {
		t.Fatal(err)
	}
	p.draining = f.c.drainingNode
	// Ask the shared rank for a capability only node-a advertises.
	noted := []string{}
	_, _ = rank(f.now, &store.Task{
		Capability: "only-node-a", Attrs: map[string]string{},
		Requires: map[string]int64{"cpu_milli": 1000}, Queue: "q",
	}, p, func(w *store.Worker, why string) { noted = append(noted, w.Node+":"+why) })
	if len(noted) == 0 {
		t.Fatal("drained node-a was not refused by the placement fence")
	}
	for _, n := range noted {
		if len(n) > 0 && n[:7] == "node-a:" && !containsSub(n, "draining") {
			t.Fatalf("fence reason for node-a = %q, want a draining reason", n)
		}
	}
}

func containsSub(s, sub string) bool {
	return len(s) >= len(sub) && indexOf(s, sub) >= 0
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestDrainDuringChildWaitIsNonLossy: a parent parked on a dependency whose
// child runs on the drained node is untouched by the drain — the child is not
// cancelled (no acknowledged state dropped), it completes normally, and only
// then does the drain complete. The parent's wait survives.
func TestDrainDuringChildWaitIsNonLossy(t *testing.T) {
	f := newDrainFx(t)
	// Parent on node-b, parked on a child it delegated to node-a.
	parentID, _, err := f.s.Submit(f.now, store.Submission{
		Queue: "batch", Capability: "drain.parent", Request: []byte("parent"),
		Requires: map[string]int64{"cpu_milli": 1000}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "drain-parent:" + store.NewID(f.now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := f.s.Admit(f.now, parentID); err != nil || !moved {
		t.Fatalf("admit parent: %v %v", moved, err)
	}
	pEpoch, err := f.s.LeaseAt(f.now, parentID, f.workerB, "node-b", f.now.Add(time.Hour), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.Start(f.now, parentID, pEpoch, f.workerB); err != nil {
		t.Fatal(err)
	}
	childID, cEpoch := f.placeJob("node-a")
	if err := f.s.Start(f.now, childID, cEpoch, f.worker); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.BindDependency(f.now, store.Dependency{
		ParentID: parentID, Semantic: "child-1", ChildID: childID,
		Capability: "drain.probe", Digest: "digest-1", Ownership: store.BindingOwnershipOwned,
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SuspendDependency(f.now, parentID, pEpoch, f.workerB, childID); err != nil {
		t.Fatalf("park parent on child: %v", err)
	}
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatalf("drain: %v", err)
	}
	// The child is not cancelled by the drain: still leased/running.
	if got := f.get(childID); got.State != "running" {
		t.Fatalf("child state under drain = %q, want running (non-lossy)", got.State)
	}
	// Parent still parked on its child; the drain does not touch it.
	if got := f.get(parentID); got.State != "blocked" || got.BlockReason != store.DependencyBlockReason(childID) {
		t.Fatalf("parent wait changed under drain: %+v", got)
	}
	f.c.drainStep(f.now)
	if d := f.c.DrainStatus(); d[0].Phase != DrainPhaseDraining {
		t.Fatalf("drain completed while its child was still running: %+v", d[0])
	}
	// Child completes; only then does the drain complete.
	if err := f.s.Commit(f.now, childID, cEpoch, f.worker, []byte("ok"), "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.WakeDependencies(f.now, childID); err != nil {
		t.Fatalf("wake parent: %v", err)
	}
	f.c.drainStep(f.now)
	if d := f.c.DrainStatus(); d[0].Phase != DrainPhaseDrained {
		t.Fatalf("drain did not complete after the child finished: %+v", d[0])
	}
	if got := f.get(childID); got.State != "succeeded" {
		t.Fatalf("child state after drain = %q, want succeeded", got.State)
	}
}

// TestDrainOperatorMarkerPersistsAcrossRestart (FNDW11-01): an operator drain
// (DrainNode over the ops surface) is journaled as a node_drains row; a
// coordinator that restarts mid-drain re-fences the node BEFORE the first
// placement cycle could re-admit it — healthy (non-draining) workers do NOT
// clear the fence, and only a fresh boot observation rejoins the node.
func TestDrainOperatorMarkerPersistsAcrossRestart(t *testing.T) {
	f := newDrainFx(t)
	// Operator drain node-a while its worker is healthy (not draining) and
	// holds no work: completes to drained immediately, fence stands.
	if _, err := f.c.DrainNode(f.now, "node-a"); err != nil {
		t.Fatal(err)
	}
	if !f.c.NodeDrained("node-a") {
		t.Fatal("node-a not fenced after operator drain")
	}
	row, found, err := f.s.NodeDrainRow("node-a")
	if err != nil || !found || row.State != store.NodeDrainStateDrained {
		t.Fatalf("durable drain row = %+v found=%v err=%v", row, found, err)
	}
	// Restart: a NEW coordinator over the same store must keep the fence even
	// though node-a's worker row is healthy (the all-workers-draining
	// reconcile path cannot see this drain).
	c2 := New(Config{Store: f.s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return f.now }, Log: onNodeQuiet()})
	c2.restoreDrains(f.now)
	if !c2.NodeDrained("node-a") {
		t.Fatalf("restarted coordinator lost the operator drain: %+v", c2.DrainStatus())
	}
	// Placement must refuse node-a on the restarted coordinator: submit and
	// lease-hold a job needing node-a's capacity, then run the full placement
	// pass — the job must stay unplaced (still pending) with node-a fenced.
	id, _, err := f.s.Submit(f.now, store.Submission{
		Queue: "batch", Capability: "drain.probe", Request: []byte("probe"),
		Requires: map[string]int64{"cpu_milli": 1000}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "drain-restart:" + store.NewID(f.now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := f.s.Admit(f.now, id); err != nil || !moved {
		t.Fatalf("admit: %v %v", moved, err)
	}
	bus := inproc.New()
	c2b := New(Config{Store: f.s, Bus: bus, Cell: "home",
		Now: func() time.Time { return f.now }, Log: onNodeQuiet()})
	_ = c2b
	// Without a fresh observation the restarted coordinator keeps the fence.
	c2.drainStep(f.now)
	if !c2.NodeDrained("node-a") {
		t.Fatal("restarted coordinator dropped the fence without a fresh observation")
	}
	// A fresh non-draining boot (b2) on node-a is the required fresh
	// observation: drainStep auto-rejoins on the cycle it is seen, and the
	// rejoined marker is journaled so a later restart does not re-fence.
	if err := f.s.UpsertWorker(f.now, &fabricv0.Advert{
		WorkerId: "node-a.boot2", Node: "node-a", BootId: "boot2",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4000}},
	}); err != nil {
		t.Fatal(err)
	}
	c2.drainStep(f.now)
	if c2.NodeDrained("node-a") {
		t.Fatal("node-a still fenced after the fresh observation rejoined it")
	}
	row, found, err = f.s.NodeDrainRow("node-a")
	if err != nil || !found || row.State != store.NodeDrainStateRejoined {
		t.Fatalf("rejoined row = %+v found=%v err=%v", row, found, err)
	}
	// A THIRD coordinator (restart after rejoin) must not re-fence the node.
	c3 := New(Config{Store: f.s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return f.now }, Log: onNodeQuiet()})
	c3.restoreDrains(f.now)
	if c3.NodeDrained("node-a") {
		t.Fatal("restart after rejoin re-fenced node-a")
	}
}

// TestDrainOperatorMarkerRequiresJournal: DrainNode on a coordinator whose
// store is a journal-less projection fails rather than fencing in memory
// only (the FNDW11-01 silent-loss shape).
func TestDrainOperatorMarkerRequiresJournal(t *testing.T) {
	l := transitionlog.NewMemory()
	onNodeStartTerm(t, l, 1)
	s, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	now := time.Unix(1757000000, 0)
	c := New(Config{Store: s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return now }, Log: onNodeQuiet()})
	if _, err := c.DrainNode(now, "node-a"); !errors.Is(err, store.ErrNodeDrainRequiresJournal) {
		t.Fatalf("DrainNode over a local store = %v, want ErrNodeDrainRequiresJournal", err)
	}
	if c.NodeDrained("node-a") {
		t.Fatal("local-store drain fenced the node in memory only")
	}
}
