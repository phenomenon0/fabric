package sched

// Phase-3 delegation-continuation scenarios that live at the coordinator's
// dependency surface. delegate_test.go covers the happy-path dedupe and the
// digest conflict; this file covers the crash window, the durable-result read
// back after the provider is gone, and the shared-child cancellation rule
// (CT07: cancelling one parent's wait preserves another live parent's
// dependency on the same child, and does not cancel the child itself).

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/capcontract"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

const contNow = 1_700_000_000

func continuationWorkerCaps() (*fabricv0.Capability, *fabricv0.Capability) {
	parentCap := &fabricv0.Capability{
		Name: "agent.run", Delegates: []string{"llm.generate"}, Idempotent: true,
		RequestFp: []byte("parent-request"), ReplyFp: []byte("parent-reply"),
		RequestType: "parent.Request", ReplyType: "parent.Reply",
		Requires: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 1}},
	}
	childCap := &fabricv0.Capability{
		Name: "llm.generate", Attrs: map[string]string{"model": "qwen3.6"}, Idempotent: true,
		RequestFp: []byte("child-request"), ReplyFp: []byte("child-reply"),
		RequestType: "child.Request", ReplyType: "child.Reply",
		Requires: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 2}},
		Cost:     &fabricv0.Cost{PerCallMicro: 7},
	}
	return parentCap, childCap
}

func continuationFx(t *testing.T, now time.Time) (*store.Store, *Coordinator, string, string, *fabricv0.Delegate) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	parentCap, childCap := continuationWorkerCaps()
	workerID := "omen.boot"
	if err := st.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: workerID, Node: "omen", BootId: "boot",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Caps:  []*fabricv0.Capability{parentCap, childCap},
	}); err != nil {
		t.Fatal(err)
	}
	parentID, _, err := st.Submit(now, store.Submission{
		Queue: "batch", Capability: parentCap.GetName(), Request: []byte("parent"),
		Attrs: parentCap.GetAttrs(), Requires: parentCap.GetRequires().GetUnits(),
		RequestFP: parentCap.GetRequestFp(), RequestType: parentCap.GetRequestType(),
		ReplyFP: parentCap.GetReplyFp(), ReplyType: parentCap.GetReplyType(),
		ContractFP: capcontract.Fingerprint(parentCap), Idempotent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := st.Admit(now, parentID); err != nil || !moved {
		t.Fatalf("admit parent = %v, %v", moved, err)
	}
	epoch, err := st.Lease(now, parentID, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := st.Get(parentID)
	if err != nil {
		t.Fatal(err)
	}
	c := New(Config{Store: st, Bus: inproc.New(), Cell: "home", Now: func() time.Time { return now }})
	msg := &fabricv0.Delegate{TaskId: parentID, Epoch: epoch, WorkerId: workerID, RunToken: parent.RunToken,
		Capability: childCap.GetName(), Request: []byte("child request"), SemanticKey: "turn-1",
		Attrs: map[string]string{"model": "qwen3.6"}}
	return st, c, workerID, parentID, msg
}

// TestDelegateCrashGapRebindsOrphanChild: the coordinator committed the child
// row (Submit) and died before BindDependency landed. A replayed delegate for
// the same parent+semantic key must find that orphan through tasks' own
// queue/idempotency uniqueness and bind it — one logical child, never a second
// row behind a live provider advert.
func TestDelegateCrashGapRebindsOrphanChild(t *testing.T) {
	now := time.Unix(contNow, 0)
	st, c, workerID, parentID, msg := continuationFx(t, now)
	key := "delegate/" + parentID + "/" + msg.GetSemanticKey()
	seeded, _, err := st.Submit(now, store.Submission{
		Queue: "batch", Capability: msg.GetCapability(), Request: msg.GetRequest(),
		Attrs: msg.GetAttrs(), Requires: map[string]int64{"cpu_milli": 2},
		RequestFP: []byte("child-request"), RequestType: "child.Request",
		ReplyFP: []byte("child-reply"), ReplyType: "child.Reply",
		IdempotencyKey: key, Idempotent: true, // what delegate() itself would have submitted
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := st.LookupDependency(parentID, msg.GetSemanticKey()); err != nil || found {
		t.Fatalf("precondition: dependency must be missing (found=%v err=%v)", found, err)
	}
	var reply fabricv0.DelegateReply
	if err := c.delegate(msg, &reply); err != nil {
		t.Fatalf("delegate over crash gap: %v", err)
	}
	if reply.GetChildTaskId() != seeded {
		t.Fatalf("crash-gap child = %q, want the orphan %q (a duplicate was created)", reply.GetChildTaskId(), seeded)
	}
	d, found, err := st.LookupDependency(parentID, msg.GetSemanticKey())
	if err != nil || !found || d.ChildID != seeded {
		t.Fatalf("binding after crash gap = %+v found=%v err=%v", d, found, err)
	}
	if _, err := st.LookupTaskByIdempotency("batch", key); err != nil {
		t.Fatalf("orphan child vanished: %v", err)
	}
	// And it is still the durable child on a second replay: provider discovery
	// was never consulted for the crash gap, and is not consulted now.
	parentCap, _ := continuationWorkerCaps()
	if err := st.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: workerID, Node: "omen", BootId: "boot",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Caps:  []*fabricv0.Capability{parentCap},
	}); err != nil {
		t.Fatal(err)
	}
	var again fabricv0.DelegateReply
	if err := c.delegate(msg, &again); err != nil {
		t.Fatalf("replay after crash gap with every provider gone: %v", err)
	}
	if again.GetChildTaskId() != seeded {
		t.Fatalf("replay child = %q, want %q", again.GetChildTaskId(), seeded)
	}
}

// TestDelegateReplayReadsDurableResultWithoutProvider: once the child is
// terminal, a resumed parent must receive the stored result from the durable
// binding — removing the child capability from every live advert changes
// nothing (contract §5: a completed child is a durable result and must remain
// readable during a provider outage).
func TestDelegateReplayReadsDurableResultWithoutProvider(t *testing.T) {
	now := time.Unix(contNow, 0)
	st, c, workerID, _, msg := continuationFx(t, now)
	var first fabricv0.DelegateReply
	if err := c.delegate(msg, &first); err != nil {
		t.Fatalf("delegate: %v", err)
	}
	childID := first.GetChildTaskId()
	if childID == "" || first.GetDone() {
		t.Fatalf("delegate reply = %s, want a pending child id", first.String())
	}
	if moved, err := st.Admit(now, childID); err != nil || !moved {
		t.Fatalf("admit child = %v, %v", moved, err)
	}
	epoch, err := st.Lease(now, childID, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(now, childID, epoch, workerID, []byte("durable-result"), "", nil); err != nil {
		t.Fatal(err)
	}
	// The child provider disappears between the child's completion and the
	// parent's wake: the resumed parent must still read the result. The
	// parent's own capability stays advertised (it is the caller's authority
	// boundary); only the delegated target is gone.
	parentCap, _ := continuationWorkerCaps()
	if err := st.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: workerID, Node: "omen", BootId: "boot",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Caps:  []*fabricv0.Capability{parentCap},
	}); err != nil {
		t.Fatal(err)
	}
	var replay fabricv0.DelegateReply
	if err := c.delegate(msg, &replay); err != nil {
		t.Fatalf("replay after child completion with provider gone: %v", err)
	}
	if replay.GetChildTaskId() != childID || !replay.GetDone() {
		t.Fatalf("replay = %s, want done on %s", replay.String(), childID)
	}
	if string(replay.GetResult()) != "durable-result" {
		t.Fatalf("replayed result = %q, want the stored child result", replay.GetResult())
	}
}

// TestSharedChildCancelPreservesLiveParentDependency exercises the durable
// dependency graph the coordinator wakes on (DependenciesForChild +
// WakeDependencies at onComplete): two live parents parked on one child, one
// parent cancelled. Cancelling one parent's wait must not cancel the shared
// child and must not disturb the other live parent's dependency — the child
// terminal event still wakes exactly the surviving parent (CT07).
func TestSharedChildCancelPreservesLiveParentDependency(t *testing.T) {
	now := time.Unix(contNow, 0)
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	submit := func(key string) string {
		t.Helper()
		id, _, err := st.Submit(now, store.Submission{
			Queue: "batch", Capability: "child", Request: []byte(key),
			Requires: map[string]int64{"cpu_milli": 1}, RequestFP: []byte("fp"),
			Idempotent: true, IdempotencyKey: key,
		})
		if err != nil {
			t.Fatal(err)
		}
		if moved, err := st.Admit(now, id); err != nil || !moved {
			t.Fatalf("admit %s = %v, %v", key, moved, err)
		}
		return id
	}
	parentA, parentB, child := submit("a"), submit("b"), submit("child")
	for _, d := range []store.Dependency{
		{ParentID: parentA, Semantic: "wait-1", ChildID: child, Capability: "child", Digest: "digest-A"},
		{ParentID: parentB, Semantic: "wait-2", ChildID: child, Capability: "child", Digest: "digest-B"},
	} {
		if _, err := st.BindDependency(now, d); err != nil {
			t.Fatalf("bind %s: %v", d.ParentID, err)
		}
	}
	leaseAndPark := func(parent string) {
		t.Helper()
		epoch, err := st.Lease(now, parent, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.SuspendDependency(now, parent, epoch, "worker", child); err != nil {
			t.Fatalf("suspend %s: %v", parent, err)
		}
	}
	leaseAndPark(parentA)
	leaseAndPark(parentB)
	for _, p := range []string{parentA, parentB} {
		if got, err := st.Get(p); err != nil {
			t.Fatal(err)
		} else if got.State != "blocked" {
			t.Fatalf("parent %s state = %q, want blocked", p, got.State)
		}
	}
	// User cancel of parent A only: B's dependency on the child stays live and
	// the child itself is untouched.
	if _, _, err := st.Cancel(now, parentA, "operator changed their mind"); err != nil {
		t.Fatalf("cancel parent A: %v", err)
	}
	if got, err := st.Get(parentA); err != nil {
		t.Fatal(err)
	} else if got.State != "cancelled" {
		t.Fatalf("parent A after cancel = %q, want cancelled", got.State)
	}
	if got, err := st.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("cancelling parent A cancelled the shared child")
	}
	if got, err := st.Get(parentB); err != nil {
		t.Fatal(err)
	} else if got.State != "blocked" {
		t.Fatalf("parent B after A's cancel = %q, want still blocked", got.State)
	}
	// The child reaches terminal state: the surviving parent wakes, the
	// cancelled one does not, and no cancellation is retroactive.
	epoch, err := st.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(now, child, epoch, "worker", []byte("done"), "", nil); err != nil {
		t.Fatal(err)
	}
	woken, err := st.WakeDependencies(now, child)
	if err != nil {
		t.Fatal(err)
	}
	if len(woken) != 1 || woken[0] != parentB {
		t.Fatalf("woken = %v, want only the surviving parent %s", woken, parentB)
	}
	if got, err := st.Get(parentA); err != nil {
		t.Fatal(err)
	} else if got.State != "cancelled" {
		t.Fatalf("cancelled parent A resurrected after child completion: %q", got.State)
	}
	if got, err := st.Get(parentB); err != nil {
		t.Fatal(err)
	} else if got.State != "eligible" {
		t.Fatalf("parent B after wake = %q, want eligible", got.State)
	}
	if got, err := st.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("child after completion = %q, want succeeded", got.State)
	}
}
