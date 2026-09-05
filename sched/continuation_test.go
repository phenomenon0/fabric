package sched

// Phase-3 delegation-continuation scenarios that live at the coordinator's
// dependency surface. delegate_test.go covers the happy-path dedupe and the
// digest conflict; this file covers the crash window, the durable-result read
// back after the provider is gone, and the shared-child cancellation rule
// (CT07: cancelling one parent's wait preserves another live parent's
// dependency on the same child, and does not cancel the child itself).

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/capcontract"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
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

// TestDependencyParkEligibilityUsesTheResumableMarker: the coordinator's
// parking gate (dependencyEligible, the Block-lane check) reads the typed
// Capability.Resumable marker off the live parent advert, not a capability
// name allow-list. A non-resumable capability (whatever its name) is refused
// the park; the same capability declared resumable — as the agentd adapter
// declares agent.run — is admitted to the dependency wait.
func TestDependencyParkEligibilityUsesTheResumableMarker(t *testing.T) {
	now := time.Unix(contNow, 7)
	for _, resumable := range []bool{false, true} {
		resumable := resumable
		t.Run(map[bool]string{false: "non_resumable_refused", true: "resumable_admitted"}[resumable], func(t *testing.T) {
			st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			parentCap, _ := continuationWorkerCaps()
			parentCap.Resumable = resumable
			workerID := "omen.boot"
			if err := st.UpsertWorker(now, &fabricv0.Advert{
				WorkerId: workerID, Node: "omen", BootId: "boot",
				Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
				Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
				Caps:  []*fabricv0.Capability{parentCap},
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
				t.Fatalf("admit = %v, %v", moved, err)
			}
			if _, err := st.Lease(now, parentID, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1}); err != nil {
				t.Fatal(err)
			}
			child, _, err := st.Submit(now, store.Submission{
				Queue: "batch", Capability: "llm.generate", Request: []byte("child request"),
				Requires: map[string]int64{"cpu_milli": 2}, RequestFP: []byte("child-request"),
				IdempotencyKey: "delegate/" + parentID + "/turn-1", Idempotent: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.BindDependency(now, store.Dependency{ParentID: parentID,
				Semantic: "turn-1", ChildID: child, Capability: "llm.generate", Digest: "digest"}); err != nil {
				t.Fatal(err)
			}
			c := New(Config{Store: st, Bus: inproc.New(), Cell: "home", Now: func() time.Time { return now }})
			err = c.dependencyEligible(parentID, child)
			if resumable && err != nil {
				t.Fatalf("resumable parent park refused: %v", err)
			}
			if !resumable && !errors.Is(err, errDependencyUnsupported) {
				t.Fatalf("non-resumable parent park = %v, want errDependencyUnsupported", err)
			}
		})
	}
}

// TestDependencyRefusalTerminalAndWakeShareTheDurableChild pins FNDW3-06 at
// the deepest owned boundary (the coordinator's Complete handling, driven
// through onComplete exactly as a worker's fenced write arrives):
//
//   - a dependency-park refusal (DEPENDENCY_UNSUPPORTED, non-retryable —
//     FNDW3-01) terminalizes the parent attempt: the task row is 'failed', not
//     re-queued, so no retry budget is spent on a refusal that would refuse
//     again; the already-durable child is NOT cancelled and its binding stays.
//   - a genuinely parked parent (blocked on the same durable child, the
//     resumable flow) wakes when the child completes: the coordinator moves it
//     to eligible without consuming an attempt, and the binding still names the
//     same child, which is what a resumed attempt re-asks for instead of
//     creating a duplicate.
func TestDependencyRefusalTerminalAndWakeShareTheDurableChild(t *testing.T) {
	now := time.Unix(contNow, 8)
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	max8 := int64(8)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &max8}); err != nil {
		t.Fatal(err)
	}
	c := New(Config{Store: st, Bus: inproc.New(), Cell: "home", Now: func() time.Time { return now }})
	workerID := "w1.boot"
	submit := func(key string) string {
		t.Helper()
		id, _, err := st.Submit(now, store.Submission{
			Queue: "batch", Capability: "pipeline.run", Request: []byte(key),
			Requires: map[string]int64{"cpu_milli": 1}, RequestFP: []byte("fp"),
			Idempotent: true, IdempotencyKey: "fndw3-" + key,
		})
		if err != nil {
			t.Fatal(err)
		}
		if moved, err := st.Admit(now, id); err != nil || !moved {
			t.Fatalf("admit %s = %v, %v", key, moved, err)
		}
		return id
	}
	complete := func(id string, epoch uint64, werr *fabricv0.Error, result []byte) {
		t.Helper()
		var msg fabricv0.Complete
		if werr != nil {
			msg.Outcome = &fabricv0.Complete_Error{Error: werr}
		} else {
			msg.Outcome = &fabricv0.Complete_Result{Result: result}
		}
		b, merr := proto.Marshal(&fabricv0.Complete{
			TaskId: id, Epoch: epoch, WorkerId: workerID, Outcome: msg.Outcome,
		})
		if merr != nil {
			t.Fatal(merr)
		}
		if err := c.onComplete(bus.Msg{Subject: bus.SubjComplete("home", workerID), Data: b}); err != nil {
			t.Fatalf("onComplete for %s: %v", id, err)
		}
	}

	// --- Refusal half: a non-continuation parent whose child is pending. ---
	refusedParent := submit("refused")
	orphan := submit("orphan-child")
	if _, err := st.BindDependency(now, store.Dependency{ParentID: refusedParent,
		Semantic: "turn-1", ChildID: orphan, Capability: "child.work", Digest: "digest-refused"}); err != nil {
		t.Fatal(err)
	}
	epochP, err := st.Lease(now, refusedParent, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	// The worker reports the park refusal: DEPENDENCY_UNSUPPORTED, not
	// retryable. The coordinator must terminalize it — a retry of the same
	// handler would refuse the same way — and must not touch the child.
	complete(refusedParent, epochP, &fabricv0.Error{
		Code:    "DEPENDENCY_UNSUPPORTED",
		Message: "capability has no continuation contract; cannot park on the pending child",
	}, nil)
	if got, err := st.Get(refusedParent); err != nil {
		t.Fatal(err)
	} else if got.State != "failed" {
		t.Fatalf("refused parent = %q, want terminal failed (not re-queued)", got.State)
	} else if got.Error == nil || got.Error.Code != "DEPENDENCY_UNSUPPORTED" {
		t.Fatalf("refused parent error = %+v, want the DEPENDENCY_UNSUPPORTED it carried", got.Error)
	} else if got.Error.Retryable {
		t.Fatal("the DEPENDENCY_UNSUPPORTED refusal was recorded retryable")
	}
	if got, err := st.Get(orphan); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" || got.State == "failed" {
		t.Fatalf("orphaned durable child after refusal = %q, want it still live", got.State)
	}
	if _, found, err := st.LookupDependency(refusedParent, "turn-1"); err != nil || !found {
		t.Fatalf("binding after refusal = found %v, err %v; want the durable binding intact", found, err)
	}
	// The child completes later: nothing is woken (the refused parent is
	// terminal — no resurrection) and the child itself succeeds.
	childEpoch, err := st.Lease(now, orphan, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	complete(orphan, childEpoch, nil, []byte("orphan-result"))
	if got, err := st.Get(orphan); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("orphaned child = %q, want succeeded", got.State)
	}
	if got, err := st.Get(refusedParent); err != nil {
		t.Fatal(err)
	} else if got.State != "failed" {
		t.Fatalf("refused parent resurrected after child completion: %q", got.State)
	}

	// --- Park half: a genuinely parked parent wakes on the same durable child
	// without spending an attempt, and re-asks the same binding. ---
	parkedParent := submit("parked")
	shared := submit("shared-child")
	if _, err := st.BindDependency(now, store.Dependency{ParentID: parkedParent,
		Semantic: "turn-1", ChildID: shared, Capability: "child.work", Digest: "digest-parked"}); err != nil {
		t.Fatal(err)
	}
	parkEpoch, err := st.Lease(now, parkedParent, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SuspendDependency(now, parkedParent, parkEpoch, workerID, shared); err != nil {
		t.Fatalf("park: %v", err)
	}
	// The child's terminal event arrives through the coordinator (onComplete's
	// success branch calls WakeDependencies): the parked parent wakes.
	sharedEpoch, err := st.Lease(now, shared, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	complete(shared, sharedEpoch, nil, []byte("shared-result"))
	if got, err := st.Get(parkedParent); err != nil {
		t.Fatal(err)
	} else if got.State != "eligible" {
		t.Fatalf("parked parent after child completion = %q, want eligible (woken, not failed)", got.State)
	} else if got.Attempt != 0 {
		t.Fatalf("dependency wake consumed an attempt: got %d, want 0 before the next lease", got.Attempt)
	}
	if d, found, err := st.LookupDependency(parkedParent, "turn-1"); err != nil || !found {
		t.Fatalf("parked binding = found %v, err %v", found, err)
	} else if d.ChildID != shared {
		t.Fatalf("parked binding names %q, want the same durable child %q", d.ChildID, shared)
	}
	if got, err := st.Get(shared); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("shared child = %q, want succeeded", got.State)
	}
}

// FNDW4-03: the coordinator's delegate-binding builder records ownership
// 'shared' when the durable child already has a LIVE binding from a different
// parent (childSharedWithLiveParent), so the recorded ownership reflects
// reality instead of always saying 'owned'; and a child marked shared with a
// live co-parent is never cascaded under the first parent's cancel.
func TestCoordinatorRecordsSharedForSecondParentBinding(t *testing.T) {
	now := time.Unix(contNow, 9)
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	max8 := int64(8)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &max8}); err != nil {
		t.Fatal(err)
	}
	c := New(Config{Store: st, Bus: inproc.New(), Cell: "home", Now: func() time.Time { return now }})
	submit := func(key string) string {
		t.Helper()
		id, _, err := st.Submit(now, store.Submission{
			Queue: "batch", Capability: "x", Request: []byte(key), Requires: map[string]int64{"cpu_milli": 1},
			RequestFP: []byte("fp"), Idempotent: true, IdempotencyKey: "fndw4-" + key,
			CancellationPolicy: store.TaskPolicyOwnedDescendants,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	parentA := submit("a")
	parentB := submit("b")
	child := submit("shared-child")

	aRow, err := st.Get(parentA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.st.BindDependency(now, delegateBinding(aRow, "wait-1",
		child, "x", "digest-a", nil, false)); err != nil {
		t.Fatal(err)
	}
	// The coordinator's own detection sees A's live binding: B is the second
	// parent of the same durable child, so its binding is 'shared'.
	bRow, err := st.Get(parentB)
	if err != nil {
		t.Fatal(err)
	}
	shared, err := c.childSharedWithLiveParent(child, parentB)
	if err != nil {
		t.Fatal(err)
	}
	if !shared {
		t.Fatal("childSharedWithLiveParent said false for a child A already binds live")
	}
	if _, err := c.st.BindDependency(now, delegateBinding(bRow, "wait-2",
		child, "x", "digest-b", nil, shared)); err != nil {
		t.Fatal(err)
	}
	deps, err := st.DependenciesForChild(child)
	if err != nil {
		t.Fatal(err)
	}
	ownership := map[string]string{}
	for _, d := range deps {
		ownership[d.ParentID] = d.Ownership
	}
	if ownership[parentA] != store.BindingOwnershipOwned || ownership[parentB] != store.BindingOwnershipShared {
		t.Fatalf("recorded ownership = %v, want A owned and B shared", ownership)
	}
	// The first parent's cancel must not cascade the shared child (live rule
	// + shared belt), and the child stays runnable for B.
	if _, _, err := st.Cancel(now, parentA, "cancel A"); err != nil {
		t.Fatal(err)
	}
	if dropped, err := c.st.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(dropped) != 0 {
		t.Fatalf("cascade under first parent's cancel = %+v, want no-op for the shared child", dropped)
	}
	if got, err := st.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("shared child cancelled under parent A's cancel")
	}
}

// TestRequiredNodeScopeParserIsCanonical (FNDW5-02): the placer's parser reads
// the same exported worker.RequiredNodeScopePrefix the root writer and the
// worker parser use, so the fence cannot drift between writer and readers.
func TestRequiredNodeScopeParserIsCanonical(t *testing.T) {
	scope := worker.RequiredNodeScopePrefix + "node-x"
	if node, ok := requiredNodeOfScope(scope); !ok || node != "node-x" {
		t.Fatalf("parser(%q) = %q, %v; want node-x", scope, node, ok)
	}
	if _, ok := requiredNodeOfScope(worker.RequiredNodeScopePrefix); ok {
		t.Fatal("empty required-node: scope parsed as a pin")
	}
	if _, ok := requiredNodeOfScope("node-x"); ok {
		t.Fatal("a non-pin scope parsed as a pin")
	}
}
