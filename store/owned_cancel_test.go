package store

// §5 owned-descendant cancellation (grand-plan Phase 3 residuals). These tests
// drive the durable graph exactly as the coordinator and root Cancel see it:
// tasks carry cancellation_policy ('detach'|'owned_descendants'), bindings
// carry cancel_policy ('cancel_when_unreferenced'|'leave_running'), and
// CascadeCanceledOwners implements the policy — shared children survive one
// parent's cancel while another live parent depends on them, the final
// dependent's cancel decides per its own binding, and attempt loss never
// cascades because it never cancels the parent row.

import (
	"path/filepath"
	"testing"
	"time"
)

func ownedCancelFx(t *testing.T, now time.Time) (*Store, func(policy string, key string) string, func(id string)) {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxRunning: ptr[int64](4)}); err != nil {
		t.Fatal(err)
	}
	submit := func(policy, key string) string {
		t.Helper()
		id, _, err := s.Submit(now, Submission{
			Queue: "batch", Capability: "x", Request: []byte(key), Requires: map[string]int64{"cpu_milli": 1},
			RequestFP: []byte("fp"), Idempotent: true, IdempotencyKey: "owned-" + key,
			CancellationPolicy: policy,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	admit := func(id string) {
		t.Helper()
		if moved, err := s.Admit(now, id); err != nil || !moved {
			t.Fatalf("admit %s = %v, %v", id, moved, err)
		}
	}
	return s, submit, admit
}

func bindCancelFx(s *Store, now time.Time, t *testing.T, parent, semantic, child string, cancelPolicy string) {
	t.Helper()
	if _, err := s.BindDependency(now, Dependency{ParentID: parent, Semantic: semantic, ChildID: child,
		Capability: "x", Digest: "digest-" + semantic + "-" + parent,
		Ownership: BindingOwnershipOwned, CancelPolicy: cancelPolicy}); err != nil {
		t.Fatal(err)
	}
}

// TestCancelCascadeOwnedUnreferencedChild: an owned_descendants parent whose
// binding says cancel_when_unreferenced and whose child has no other live
// parent cancels that child when the parent is cancelled. The cascade is a
// separate pass (it is what a crash between Cancel and the cascade loses), so
// the child is still pending right after the parent Cancel and cancelled after
// CascadeCanceledOwners.
func TestCancelCascadeOwnedUnreferencedChild(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s, submit, _ := ownedCancelFx(t, now)
	parent := submit(TaskPolicyOwnedDescendants, "p")
	child := submit(TaskPolicyDetach, "c")
	bindCancelFx(s, now, t, parent, "s1", child, BindingCancelWhenUnreferenced)
	if _, _, err := s.Cancel(now, parent, "operator said stop"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State != "pending" {
		t.Fatalf("child state right after parent cancel = %q, want pending (cascade has not run)", got.State)
	}
	cancelled, err := s.CascadeCanceledOwners(now)
	if err != nil {
		t.Fatal(err)
	}
	if len(cancelled) != 1 || cancelled[0].TaskID != child {
		t.Fatalf("cascade = %+v, want exactly the child %s", cancelled, child)
	}
	for _, id := range []string{parent, child} {
		if got, err := s.Get(id); err != nil {
			t.Fatal(err)
		} else if got.State != "cancelled" {
			t.Fatalf("%s state after cascade = %q, want cancelled", id, got.State)
		}
	}
	// Idempotent: a second pass (the coordinator's next cycle) cancels nothing.
	if again, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(again) != 0 {
		t.Fatalf("second cascade = %+v, want no-op", again)
	}
}

// TestDetachParentCancelNeverCascades: with the default policy (detach) the
// parent does not own its children — cancelling the parent leaves the child
// running even though the parent was its only dependent.
func TestDetachParentCancelNeverCascades(t *testing.T) {
	now := time.Unix(1_700_000_000, 1)
	s, submit, admit := ownedCancelFx(t, now)
	parent := submit(TaskPolicyDetach, "p")
	child := submit(TaskPolicyDetach, "c")
	// A leave_running binding is what a detach parent's delegate records; even
	// a manually cancel_when_unreferenced binding must not fire without the
	// task-level ownership declaration.
	bindCancelFx(s, now, t, parent, "s1", child, BindingCancelWhenUnreferenced)
	if _, _, err := s.Cancel(now, parent, "stop"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 0 {
		t.Fatalf("detach parent cascade = %+v, want no-op", cancelled)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("detach parent cancel cancelled its child")
	}
	// The child is not stuck: it runs to a terminal state of its own.
	admit(child)
	epoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, epoch, "worker", []byte("done"), "", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("orphaned child = %q, want succeeded", got.State)
	}
}

// TestSharedChildSurvivesOneParentCancel: two live parents bind one child.
// Cancelling the first parent must not cancel the child (the second parent
// still depends on it); cancelling the second — the final dependent, whose
// binding is cancel_when_unreferenced — cancels the child.
func TestSharedChildSurvivesOneParentCancel(t *testing.T) {
	now := time.Unix(1_700_000_000, 2)
	s, submit, admit := ownedCancelFx(t, now)
	parentA := submit(TaskPolicyOwnedDescendants, "a")
	parentB := submit(TaskPolicyOwnedDescendants, "b")
	child := submit(TaskPolicyDetach, "shared")
	bindCancelFx(s, now, t, parentA, "wait-1", child, BindingCancelWhenUnreferenced)
	bindCancelFx(s, now, t, parentB, "wait-2", child, BindingCancelWhenUnreferenced)

	if _, _, err := s.Cancel(now, parentA, "cancel A"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 0 {
		t.Fatalf("cascade after one parent cancel = %+v, want no-op: parent B still depends on the child", cancelled)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("cancelling parent A cancelled the shared child while parent B depends on it")
	}
	// Parent B is parked on the child (a dependency wait): its live dependency
	// means the child stays runnable, and when the child completes B wakes.
	admit(parentB)
	epochB, err := s.Lease(now, parentB, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SuspendDependency(now, parentB, epochB, "worker", child); err != nil {
		t.Fatal(err)
	}
	admit(child)
	childEpoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, childEpoch, "worker", []byte("done"), "", nil); err != nil {
		t.Fatal(err)
	}
	woken, err := s.WakeDependencies(now, child)
	if err != nil {
		t.Fatal(err)
	}
	if len(woken) != 1 || woken[0] != parentB {
		t.Fatalf("woken = %v, want the surviving parent %s", woken, parentB)
	}
}

// TestFinalDependentLeaveRunningKeepsChild: when the last live dependent is
// cancelled but ITS binding says leave_running, the child is not cancelled —
// the policy is per binding, and only cancel_when_unreferenced takes the child
// down with the final dependent.
func TestFinalDependentLeaveRunningKeepsChild(t *testing.T) {
	now := time.Unix(1_700_000_000, 3)
	s, submit, admit := ownedCancelFx(t, now)
	parentA := submit(TaskPolicyOwnedDescendants, "a")
	parentB := submit(TaskPolicyOwnedDescendants, "b")
	child := submit(TaskPolicyDetach, "shared")
	bindCancelFx(s, now, t, parentA, "wait-1", child, BindingCancelWhenUnreferenced)
	bindCancelFx(s, now, t, parentB, "wait-2", child, BindingLeaveRunning)

	if _, _, err := s.Cancel(now, parentA, "cancel A"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Cancel(now, parentB, "cancel B (final dependent, leave_running)"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 0 {
		t.Fatalf("cascade = %+v, want no-op: the final dependent's leave_running policy keeps the child", cancelled)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("leave_running final dependent still cancelled the child")
	}
	// The child runs on to its own terminal state.
	admit(child)
	epoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, epoch, "worker", []byte("done"), "", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("child = %q, want succeeded", got.State)
	}
}

// TestAttemptLossDoesNotCascade: a lease expiry is an attempt loss, not a user
// cancel — the parent row is re-queued, never cancelled, so the cascade must
// not touch its children.
func TestAttemptLossDoesNotCascade(t *testing.T) {
	now := time.Unix(1_700_000_000, 4)
	s, submit, _ := ownedCancelFx(t, now)
	parent := submit(TaskPolicyOwnedDescendants, "p")
	child := submit(TaskPolicyDetach, "c")
	bindCancelFx(s, now, t, parent, "s1", child, BindingCancelWhenUnreferenced)
	if moved, err := s.Admit(now, parent); err != nil || !moved {
		t.Fatalf("admit parent = %v, %v", moved, err)
	}
	until := now.Add(time.Minute)
	if _, err := s.LeaseAt(now, parent, "worker", "node", until, map[string]int64{"cpu_milli": 1}); err != nil {
		t.Fatal(err)
	}
	// The lease expires without a renew: the reaper requeues the idempotent
	// task. It is not cancelled.
	reaped, err := s.Reap(until.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 1 || reaped[0].ID != parent {
		t.Fatalf("reaped = %v, want parent only", reaped)
	}
	if got, err := s.Get(parent); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatalf("attempt loss cancelled the parent: %q", got.State)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 0 {
		t.Fatalf("attempt loss cascaded: %+v", cancelled)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("attempt loss cancelled the child")
	}
}

// TestDeadlineExpiryCascadesLikeUserCancel: ExpireDeadlines is the second
// writer of state='cancelled'; a deadline-expired owned parent's unreferenced
// child must be cancelled by the same cascade the coordinator runs each cycle.
func TestDeadlineExpiryCascadesLikeUserCancel(t *testing.T) {
	now := time.Unix(1_700_000_000, 5)
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxRunning: ptr[int64](4)}); err != nil {
		t.Fatal(err)
	}
	submit := func(policy, key string, deadline time.Time) string {
		t.Helper()
		id, _, err := s.Submit(now, Submission{
			Queue: "batch", Capability: "x", Request: []byte(key), Requires: map[string]int64{"cpu_milli": 1},
			RequestFP: []byte("fp"), Idempotent: true, IdempotencyKey: "dl-" + key,
			CancellationPolicy: policy, Deadline: deadline,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	parent := submit(TaskPolicyOwnedDescendants, "p", now.Add(-time.Minute))
	child := submit(TaskPolicyDetach, "c", time.Time{})
	bindCancelFx(s, now, t, parent, "s1", child, BindingCancelWhenUnreferenced)
	expired, err := s.ExpireDeadlines(now)
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 1 || expired[0] != parent {
		t.Fatalf("expired = %v, want the parent", expired)
	}
	if got, err := s.Get(parent); err != nil {
		t.Fatal(err)
	} else if got.State != "cancelled" {
		t.Fatalf("deadline-expired parent = %q, want cancelled", got.State)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 1 || cancelled[0].TaskID != child {
		t.Fatalf("deadline cascade = %+v, want the child", cancelled)
	}
}

// TestCrashMidCascadeReconcilesWithoutDoubleCancel: a crash between the
// parent's Cancel and the cascade leaves the subtree running; the next pass
// (coordinator cycle or a later user Cancel) repairs the whole unreferenced
// subtree in one call, and a repeated pass is a no-op — no double cancel, no
// stuck children.
func TestCrashMidCascadeReconcilesWithoutDoubleCancel(t *testing.T) {
	now := time.Unix(1_700_000_000, 6)
	s, submit, _ := ownedCancelFx(t, now)
	parent := submit(TaskPolicyOwnedDescendants, "p")
	mid := submit(TaskPolicyOwnedDescendants, "m")
	leaf := submit(TaskPolicyDetach, "l")
	bindCancelFx(s, now, t, parent, "s1", mid, BindingCancelWhenUnreferenced)
	bindCancelFx(s, now, t, mid, "s2", leaf, BindingCancelWhenUnreferenced)
	// "Crash": the parent row is cancelled but CascadeCanceledOwners never ran.
	if _, _, err := s.Cancel(now, parent, "stop"); err != nil {
		t.Fatal(err)
	}
	// The repairing pass cancels the whole unreferenced subtree: mid because
	// its only parent is gone, then leaf because mid (now cancelled) was its
	// only parent — one call reaches the fixpoint.
	cancelled, err := s.CascadeCanceledOwners(now)
	if err != nil {
		t.Fatal(err)
	}
	if len(cancelled) != 2 {
		t.Fatalf("repair cascade = %+v, want mid and leaf", cancelled)
	}
	for _, id := range []string{parent, mid, leaf} {
		if got, err := s.Get(id); err != nil {
			t.Fatal(err)
		} else if got.State != "cancelled" {
			t.Fatalf("%s after repair = %q, want cancelled", id, got.State)
		}
	}
	// Idempotent repair: nothing is left to cancel and nothing was cancelled
	// twice.
	if again, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(again) != 0 {
		t.Fatalf("repeat repair = %+v, want no-op", again)
	}
}

// FNDW4-02: the cascade's per-child cancel is journal-atomic against the
// live-parent rule. Between the cascade's read and the cancel write a new live
// parent may durably bind the child; CancelIfUnreferenced re-checks the rule
// inside the same transaction as the cancel and refuses, so the CT07
// invariant ("a shared child survives while any live parent depends on it")
// holds even under the bind-vs-cancel race.
func admitCascade(s *Store, now time.Time, t *testing.T, id string) {
	t.Helper()
	if moved, err := s.Admit(now, id); err != nil || !moved {
		t.Fatalf("admit %s = %v, %v", id, moved, err)
	}
}

func TestCancelIfUnreferencedRefusesWhenLiveParentBindsMidCascade(t *testing.T) {
	now := time.Unix(1_700_000_100, 0)
	s, submit, _ := ownedCancelFx(t, now)
	parentA := submit(TaskPolicyOwnedDescendants, "a")
	parentB := submit(TaskPolicyOwnedDescendants, "b")
	child := submit(TaskPolicyDetach, "c")
	bindCancelFx(s, now, t, parentA, "wait-1", child, BindingCancelWhenUnreferenced)

	// A's cancel is durably committed (the cascade's read would see the child
	// unreferenced) ...
	if _, _, err := s.Cancel(now, parentA, "cancel A"); err != nil {
		t.Fatal(err)
	}
	// ... and THEN, before the cascade's cancel write, parent B durably binds
	// the same child as a live (shared) co-parent — the racing bind.
	if _, err := s.BindDependency(now, Dependency{ParentID: parentB, Semantic: "wait-2",
		ChildID: child, Capability: "x", Digest: "digest-b",
		Ownership: BindingOwnershipShared, CancelPolicy: BindingCancelWhenUnreferenced}); err != nil {
		t.Fatal(err)
	}
	// The journal-atomic cancel must refuse: the child survives with its live
	// parent. Plain store.Cancel would have cancelled it underneath B.
	moved, _, _, err := s.CancelIfUnreferenced(now, child, "cascade")
	if err != nil {
		t.Fatal(err)
	}
	if moved {
		t.Fatal("CancelIfUnreferenced cancelled a child under a live parent that bound mid-cascade")
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("the child was cancelled despite its live parent")
	}
	// The cascade pass agrees (live rule + shared belt): nothing moves, and
	// the child runs to completion under B.
	if again, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(again) != 0 {
		t.Fatalf("cascade = %+v, want no-op while B is live", again)
	}
	admitCascade(s, now, t, child)
	epoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, epoch, "worker", []byte("done"), "", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State != "succeeded" {
		t.Fatalf("child after refused cancel = %q, want succeeded", got.State)
	}
}

// FNDW4-03 belt: a child recorded 'shared' with a live co-parent is never
// cascaded under a single parent's cancel, and the shared mark does not block
// the final dependent's own cancel_when_unreferenced policy.
func TestCascadeNeverCancelsSharedMarkedChildUnderSingleParentCancel(t *testing.T) {
	now := time.Unix(1_700_000_101, 0)
	s, submit, _ := ownedCancelFx(t, now)
	parentA := submit(TaskPolicyOwnedDescendants, "a")
	parentB := submit(TaskPolicyOwnedDescendants, "b")
	child := submit(TaskPolicyDetach, "shared")
	// A owns the child; B's binding to the same durable child is recorded
	// 'shared' (the ownership the coordinator's delegateBinding now writes).
	if _, err := s.BindDependency(now, Dependency{ParentID: parentA, Semantic: "wait-1",
		ChildID: child, Capability: "x", Digest: "digest-a",
		Ownership: BindingOwnershipOwned, CancelPolicy: BindingCancelWhenUnreferenced}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindDependency(now, Dependency{ParentID: parentB, Semantic: "wait-2",
		ChildID: child, Capability: "x", Digest: "digest-b",
		Ownership: BindingOwnershipShared, CancelPolicy: BindingCancelWhenUnreferenced}); err != nil {
		t.Fatal(err)
	}
	deps, err := s.DependenciesForChild(child)
	if err != nil {
		t.Fatal(err)
	}
	ownership := map[string]string{}
	for _, d := range deps {
		ownership[d.ParentID] = d.Ownership
	}
	if ownership[parentA] != BindingOwnershipOwned || ownership[parentB] != BindingOwnershipShared {
		t.Fatalf("binding ownership = %v, want A owned, B shared", ownership)
	}
	if _, _, err := s.Cancel(now, parentA, "cancel A"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 0 {
		t.Fatalf("cascade under single-parent cancel = %+v, want no-op for a shared child", cancelled)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("shared child cancelled under one parent's cancel")
	}
	// The final dependent (B) cancels with its own cancel_when_unreferenced:
	// the shared mark does not freeze the child forever.
	if _, _, err := s.Cancel(now, parentB, "cancel B (final dependent)"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CascadeCanceledOwners(now); err != nil {
		t.Fatal(err)
	} else if len(cancelled) != 1 || cancelled[0].TaskID != child {
		t.Fatalf("final-dependent cascade = %+v, want the child", cancelled)
	}
}
