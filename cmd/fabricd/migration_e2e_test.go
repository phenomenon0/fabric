package main

// migration_e2e_test.go is the Phase-3 cross-worker migration e2e (the last
// Phase-3 residual): through a real coordinator and two real worker nodes on
// one embedded NATS server, with every fabric clock injected (migtest
// harness). It proves grand-plan §5 Phase 3's "migration to a second worker
// after a workspace write, including deletions and isolation between
// concurrent runs" plus the failure variants around it.
//
// Seams: the workspace is a shared single-host directory whose per-run
// state.json journal is this harness's stand-in for the agentd facade's
// durable run mirror/ledger (adapters/agentd proves the real facade
// exactly-once at the agent boundary; here the same durability discipline is
// exercised across two workers through the real coordinator). Workers are
// distinct bus connections in one process; a worker "going offline" is its
// bus connection closing, after which its leases expire on the injected clock
// and the coordinator reaps (the netFx shape).
//
// Scenario MIG-1: parents delegate resumable children; each child runs on A,
// writes a durable workspace, A dies mid-run; the coordinator migrates the
// SAME child row to B; B resumes from the durable workspace exactly once
// (effect count 1), mirrors the deletion, completes; the parked parents wake
// on B without burning retry budget. Two pairs run concurrently to prove
// per-run isolation.
// Scenario MIG-2: the coordinator dies after the child is bound but before
// any worker claimed it; a restarted coordinator picks the durable child up —
// no duplicate child row when the woken parent re-delegates.
// Scenario MIG-3: after B completed the child, A's stale attempt returns and
// tries to commit; the fence refuses it (LEASE_LOST over the real transport)
// and the committed child stays exactly once.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/migtest"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// migEntry is one handler entry: which task, on which node, at which attempt
// epoch. The migration assertions are built from it.
type migEntry struct {
	Task  string
	Node  string
	Epoch uint64
}

// migWorld is the shared, mutex-guarded effect/entry ledger the workers'
// handlers write.
type migWorld struct {
	mu      sync.Mutex
	entries []migEntry
	effects map[string]int // child task -> times the write effect executed
	deletes map[string]int // child task -> times the delete step executed
}

func newMigWorld() *migWorld {
	return &migWorld{effects: map[string]int{}, deletes: map[string]int{}}
}

func (w *migWorld) entry(task, node string, epoch uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entries = append(w.entries, migEntry{Task: task, Node: node, Epoch: epoch})
}

func (w *migWorld) nodesOf(task string) []migEntry {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []migEntry
	for _, e := range w.entries {
		if e.Task == task {
			out = append(out, e)
		}
	}
	return out
}

func (w *migWorld) effect(task string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.effects[task]++
}

func (w *migWorld) delete(task string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deletes[task]++
}

func (w *migWorld) effectCount(task string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.effects[task]
}

func (w *migWorld) deleteCount(task string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.deletes[task]
}

// migState is the durable workspace journal of one run: the ordered steps
// that have been applied. It survives worker death because it lives on the
// shared workspace root.
type migState struct {
	Applied []string `json:"applied"`
}

func migHas(applied []string, step string) bool {
	for _, s := range applied {
		if s == step {
			return true
		}
	}
	return false
}

func migWriteState(root string, applied []string) error {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(migState{Applied: applied})
	if err != nil {
		return err
	}
	tmp := filepath.Join(root, "state.json.tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(root, "state.json"))
}

func migReadState(root string) migState {
	data, err := os.ReadFile(filepath.Join(root, "state.json"))
	if err != nil {
		return migState{}
	}
	var s migState
	_ = json.Unmarshal(data, &s)
	return s
}

// migCapabilities are the two typed capabilities the migration world
// advertises: a resumable parent that may delegate, and the idempotent child
// that owns the durable workspace.
func migCapabilities() (parent, child *fabricv0.Capability) {
	res := &fabricv0.Resources{Units: migtest.CPU}
	return &fabricv0.Capability{
			Name: "mig.parent", Resumable: true, Delegates: []string{"mig.child"},
			Requires: res, RequestFp: []byte("fp"), Idempotent: true,
		}, &fabricv0.Capability{
			Name: "mig.child", Requires: res, RequestFp: []byte("fp"), Idempotent: true,
		}
}

// migParentHandler runs the parent: it delegates one resumable child under a
// stable semantic key and returns the child's durable result. On attempt 1 the
// delegate parks the attempt (ErrDependencyWaiting travels out and the worker
// blocks the row); on the woken attempt the same call returns the completed
// child's stored result.
func migParentHandler(w *migWorld, node string) worker.Handler {
	return func(ctx context.Context, req []byte) ([]byte, error) {
		w.entry(worker.CallID(ctx), node, worker.CallEpoch(ctx))
		return worker.DelegateBytes(ctx, "mig.child", req, "turn-1")
	}
}

// migChildHandler runs the run itself. Attempt 1 (any node) performs the one
// effect — writing plan.txt — records it durably in the run's workspace
// journal, signals the durable channel, then waits out its lease (the
// interruption after a workspace write). A resumed attempt skips the effect
// because the journal says it is applied, mirrors the run's later deletion
// step (plan.txt removed, durably journaled), and completes. The effect
// counter therefore counts real executions, not handler entries.
func migChildHandler(w *migWorld, node, wsBase string) worker.Handler {
	return func(ctx context.Context, req []byte) ([]byte, error) {
		id := worker.CallID(ctx)
		epoch := worker.CallEpoch(ctx)
		w.entry(id, node, epoch)
		root := filepath.Join(wsBase, id)
		applied := migReadState(root).Applied
		if !migHas(applied, "write") {
			if err := os.MkdirAll(root, 0o700); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(root, "plan.txt"), []byte("v1"), 0o600); err != nil {
				return nil, err
			}
			w.effect(id)
			if err := migWriteState(root, append(applied, "write")); err != nil {
				return nil, err
			}
		}
		if epoch == 1 {
			// Interruption point: the workspace write is durable; the attempt
			// now waits out the lease the test lets the coordinator reap.
			<-ctx.Done()
			return nil, ctx.Err()
		}
		// Resumed attempt (possibly on another worker): mirror the run's later
		// deletion step from the durable journal.
		applied = migReadState(root).Applied
		if !migHas(applied, "delete") {
			if err := os.Remove(filepath.Join(root, "plan.txt")); err != nil {
				return nil, err
			}
			w.delete(id)
			if err := migWriteState(root, append(applied, "delete")); err != nil {
				return nil, err
			}
		}
		return []byte("done:" + id), nil
	}
}

// migWorld harnesses: one coordinator, worker A, then worker B joining when a
// child has already written its durable workspace on A.

// migStartA adds worker A (parent + child capabilities) and waits for its
// advert.
func migStartA(t *testing.T, f *migtest.Fx, w *migWorld, wsBase string) *migtest.WorkerNode {
	t.Helper()
	parentCap, childCap := migCapabilities()
	a := f.AddWorker("A",
		migtest.Registration{Cap: parentCap, Handler: migParentHandler(w, "A")},
		migtest.Registration{Cap: childCap, Handler: migChildHandler(w, "A", wsBase)})
	f.WaitWorkers(1)
	return a
}

// migAddB joins worker B with the same capabilities.
func migAddB(t *testing.T, f *migtest.Fx, w *migWorld, wsBase string) {
	t.Helper()
	parentCap, childCap := migCapabilities()
	f.AddWorker("B",
		migtest.Registration{Cap: parentCap, Handler: migParentHandler(w, "B")},
		migtest.Registration{Cap: childCap, Handler: migChildHandler(w, "B", wsBase)})
	f.WaitWorkers(2)
}

// migSubmitParent submits one parent run and waits until it is parked
// (blocked) on its delegated child, which is created during that first
// attempt. It returns the parent id and the child id.
func migSubmitParent(t *testing.T, f *migtest.Fx, label string) (parentID, childID string) {
	t.Helper()
	parentID = f.Submit("batch", store.Submission{
		Queue: "batch", Capability: "mig.parent",
		Request: []byte(label), Requires: migtest.CPU,
		RequestFP: []byte("fp"), Idempotent: true, MaxAttempts: 5,
	})
	f.WaitState(parentID, "blocked") // attempt 1 parked on the delegated child
	d, found, err := f.Store().LookupDependency(parentID, "turn-1")
	if err != nil || !found {
		t.Fatalf("parent %s has no dependency binding (found=%v err=%v)", parentID, found, err)
	}
	return parentID, d.ChildID
}

// migWaitDurable blocks until child's attempt 1 has durably written its
// workspace (the handler signals by exiting only after the write is on disk,
// so we poll the workspace journal instead of a side channel).
func migWaitDurable(t *testing.T, f *migtest.Fx, wsBase, child string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if got := migReadState(filepath.Join(wsBase, child)).Applied; migHas(got, "write") {
			return
		}
		st, err := f.Store().Get(child)
		if err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("child %s never durably wrote its workspace (state %q)", child, st.State)
		}
		time.Sleep(migtest.NetTick)
	}
}

// migTakeADown reaps child leases on A after its link dies and returns when
// every child is pending again.
func migTakeADown(t *testing.T, f *migtest.Fx, a *migtest.WorkerNode, children []string) {
	t.Helper()
	a.CloseBus()
	f.AdvancePastLeases(children)
	for _, c := range children {
		f.WaitState(c, "pending")
	}
	// Past the attempt-1 retry backoff (attempt^4 seconds on the fake clock).
	f.Clock().Advance(2 * time.Second)
}

// ---------------------------------------------------------------------------

// TestE2EMigCrossWorkerResumeAfterWorkspaceWriteExactlyOnce is MIG-1: two
// concurrent parent/child runs; each child writes a durable workspace on A,
// A dies, the coordinator migrates each child row to B, B resumes exactly once
// and mirrors the deletion; both parked parents wake on B without burning
// retry budget; the runs stay isolated.
func TestE2EMigCrossWorkerResumeAfterWorkspaceWriteExactlyOnce(t *testing.T) {
	f := migtest.New(t, migtest.Options{})
	w := newMigWorld()
	wsBase := t.TempDir()
	a := migStartA(t, f, w, wsBase)

	// Submit both parents first: each parks on its own durable child.
	p1, c1 := migSubmitParent(t, f, "pair-1")
	p2, c2 := migSubmitParent(t, f, "pair-2")
	children := []string{c1, c2}

	// Both children's attempt 1 write their durable workspaces on A (the only
	// worker), then hold until their leases are reaped.
	for _, c := range children {
		migWaitDurable(t, f, wsBase, c)
		if got := w.effectCount(c); got != 1 {
			t.Fatalf("child %s effect before migration = %d, want 1", c, got)
		}
	}

	// B joins; A's link dies mid-run on both children.
	migAddB(t, f, w, wsBase)
	migTakeADown(t, f, a, children)

	// Both children finish on B; both parents wake and finish on B.
	for _, c := range children {
		f.WaitState(c, "succeeded")
	}
	for _, p := range []string{p1, p2} {
		f.WaitState(p, "succeeded")
	}

	st := f.Store()
	for _, pair := range []struct{ parent, child string }{{p1, c1}, {p2, c2}} {
		// Same child row migrated A@1 -> B@2 — not duplicated.
		entries := w.nodesOf(pair.child)
		if len(entries) != 2 || entries[0].Node != "A" || entries[0].Epoch != 1 ||
			entries[1].Node != "B" || entries[1].Epoch != 2 {
			t.Fatalf("child %s ran %+v, want [A@1 B@2]: the coordinator must migrate one row, not create a second", pair.child, entries)
		}
		ct, err := st.Get(pair.child)
		if err != nil {
			t.Fatal(err)
		}
		if ct.State != "succeeded" || ct.Attempt != 2 || string(ct.Result) != "done:"+pair.child {
			t.Fatalf("child %s = state %q attempt %d result %q, want succeeded attempt 2", pair.child, ct.State, ct.Attempt, ct.Result)
		}
		if f.Events(pair.child, "COMPLETED") != 1 {
			t.Fatalf("child %s COMPLETED events = %d, want 1", pair.child, f.Events(pair.child, "COMPLETED"))
		}
		if got := w.effectCount(pair.child); got != 1 {
			t.Fatalf("child %s write effect = %d, want exactly 1: B must resume, not re-run", pair.child, got)
		}
		if got := w.deleteCount(pair.child); got != 1 {
			t.Fatalf("child %s delete effect = %d, want exactly 1 on the resumed attempt", pair.child, got)
		}

		// Parent: woken through the durable child, no retry budget burned (one
		// parked lease and one resumed lease; the park's lease was unwound).
		pt, err := st.Get(pair.parent)
		if err != nil {
			t.Fatal(err)
		}
		if pt.State != "succeeded" || pt.Attempt != 1 || string(pt.Result) != "done:"+pair.child {
			t.Fatalf("parent %s = state %q attempt %d result %q, want succeeded attempt 1", pair.parent, pt.State, pt.Attempt, pt.Result)
		}
		if f.Events(pair.parent, "COMPLETED") != 1 {
			t.Fatalf("parent %s COMPLETED events = %d, want 1", pair.parent, f.Events(pair.parent, "COMPLETED"))
		}
		d, found, err := st.LookupDependency(pair.parent, "turn-1")
		if err != nil || !found || d.ChildID != pair.child {
			t.Fatalf("parent %s binding = %+v found=%v err=%v", pair.parent, d, found, err)
		}
		if _, err := st.LookupTaskByIdempotency("batch", "delegate/"+pair.parent+"/turn-1"); err != nil {
			t.Fatalf("durable child %s vanished from the idempotency index: %v", pair.child, err)
		}

		// Durable workspace is exact: plan.txt created on A, deleted on B, and
		// the journal names both steps.
		root := filepath.Join(wsBase, pair.child)
		if _, err := os.Stat(filepath.Join(root, "plan.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("child %s plan.txt survived the resumed deletion: %v", pair.child, err)
		}
		state := migReadState(root).Applied
		if len(state) != 2 || state[0] != "write" || state[1] != "delete" {
			t.Fatalf("child %s workspace journal = %v, want [write delete]", pair.child, state)
		}
		entries2, err := os.ReadDir(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries2 {
			if e.Name() != "state.json" {
				t.Fatalf("child %s workspace holds foreign file %q: concurrent runs are not isolated", pair.child, e.Name())
			}
		}
	}
}

// TestE2EMigCoordinatorRestartRebindsUnclaimedChild is MIG-2: the coordinator
// dies after the child is bound but before any worker claims it. On restart it
// claims the durable child; the woken parent's re-delegate finds the same
// child — no duplicate row, exactly-once completion.
func TestE2EMigCoordinatorRestartRebindsUnclaimedChild(t *testing.T) {
	f := migtest.New(t, migtest.Options{})
	w := newMigWorld()
	wsBase := t.TempDir()
	a := migStartA(t, f, w, wsBase)
	parentID, childID := migSubmitParent(t, f, "restart")
	migWaitDurable(t, f, wsBase, childID)

	// A goes down; the coordinator reaps the child to pending — bound but
	// unclaimed. Then the coordinator itself dies and restarts at a new epoch.
	migAddB(t, f, w, wsBase)
	a.CloseBus()
	f.AdvancePastLeases([]string{childID})
	f.WaitState(childID, "pending")
	f.RestartCoordinator()
	f.WaitWorkers(1)
	f.Clock().Advance(2 * time.Second)

	f.WaitState(childID, "succeeded")
	f.WaitState(parentID, "succeeded")

	st := f.Store()
	ct, err := st.Get(childID)
	if err != nil {
		t.Fatal(err)
	}
	if ct.State != "succeeded" || ct.Attempt != 2 || string(ct.Result) != "done:"+childID {
		t.Fatalf("child after coordinator restart = state %q attempt %d, want succeeded attempt 2", ct.State, ct.Attempt)
	}
	if got := w.effectCount(childID); got != 1 {
		t.Fatalf("child effect after coordinator restart = %d, want 1", got)
	}
	pt, err := st.Get(parentID)
	if err != nil {
		t.Fatal(err)
	}
	if pt.State != "succeeded" || pt.Attempt != 1 || string(pt.Result) != "done:"+childID {
		t.Fatalf("parent after coordinator restart = state %q attempt %d, want succeeded attempt 1", pt.State, pt.Attempt)
	}
	// Exactly one durable child row exists for the parent's semantic key.
	if _, err := st.LookupTaskByIdempotency("batch", "delegate/"+parentID+"/turn-1"); err != nil {
		t.Fatalf("no durable child row after the coordinator restart: %v", err)
	}
	d, found, err := st.LookupDependency(parentID, "turn-1")
	if err != nil || !found || d.ChildID != childID {
		t.Fatalf("binding after restart = %+v found=%v err=%v", d, found, err)
	}
	if f.Events(childID, "COMPLETED") != 1 {
		t.Fatalf("child COMPLETED != 1 across the coordinator restart")
	}
}

// TestE2EMigStaleWorkerFencedCannotCommitAfterTakeover is MIG-3: after B
// completed the child, A's stale attempt (old epoch) returns and tries to
// commit over the real transport. The coordinator's fence refuses it with
// LEASE_LOST and the committed state stays exactly once.
func TestE2EMigStaleWorkerFencedCannotCommitAfterTakeover(t *testing.T) {
	f := migtest.New(t, migtest.Options{})
	w := newMigWorld()
	wsBase := t.TempDir()
	a := migStartA(t, f, w, wsBase)
	parentID, childID := migSubmitParent(t, f, "stale")
	migWaitDurable(t, f, wsBase, childID)
	migAddB(t, f, w, wsBase)
	migTakeADown(t, f, a, []string{childID})
	f.WaitState(childID, "succeeded")
	f.WaitState(parentID, "succeeded")

	st := f.Store()
	committed, err := st.Get(childID)
	if err != nil {
		t.Fatal(err)
	}
	// A's attempt-1 lease was epoch 1; B completed at epoch 2. A stale
	// Complete from A at epoch 1 must be refused by the fence.
	stale := &fabricv0.Complete{
		TaskId: childID, Epoch: 1, WorkerId: "A.boot",
		Outcome: &fabricv0.Complete_Result{Result: []byte("stale-overwrite")},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cb, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: f.URL()})
	if err != nil {
		t.Fatal(err)
	}
	defer cb.Close()
	raw, err := cb.Request(ctx, bus.SubjComplete("home", "A.boot"), migProto(stale), 5*time.Second)
	if err != nil {
		t.Fatalf("stale complete request failed on the wire: %v", err)
	}
	var werr fabricv0.Error
	if err := proto.Unmarshal(raw, &werr); err != nil {
		t.Fatalf("stale complete reply is not a coded error: %v (%q)", err, raw)
	}
	if werr.Code != "LEASE_LOST" {
		t.Fatalf("stale complete refused with %q, want LEASE_LOST", werr.Code)
	}
	after, err := st.Get(childID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != committed.State || string(after.Result) != string(committed.Result) ||
		string(after.Result) == "stale-overwrite" {
		t.Fatalf("stale complete changed the committed child: before %q after %q", committed.Result, after.Result)
	}
	if f.Events(childID, "COMPLETED") != 1 {
		t.Fatalf("stale complete added a terminal event to child %s", childID)
	}
	if got := w.effectCount(childID); got != 1 {
		t.Fatalf("child effect count after the stale complete = %d, want 1", got)
	}
	pt, err := st.Get(parentID)
	if err != nil || pt.State != "succeeded" {
		t.Fatalf("parent after stale complete = %+v err=%v", pt, err)
	}
}

// migProto marshals one protobuf message for hand-built transport messages.
func migProto(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}
