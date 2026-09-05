package fabric_test

// Phase-3 residuals: root fabric.Cancel wired to the §5 owned-descendant
// cascade. The rows are seeded through a second store pool exactly as the
// coordinator's delegate() records them (owned parent → cancel_when_unreferenced
// binding), and fabric.Cancel is what moves both the parent and its orphaned
// child to cancelled and tells the child's lease owner to let go.

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/store"
)

// seedOwnedGraph writes a parent owned_descendants task, a child task, and the
// binding a delegate() of that parent would have recorded, into the store.
func seedOwnedGraph(t *testing.T, s *store.Store, now time.Time, policy, bindPolicy string) (parent, child string) {
	t.Helper()
	submit := func(policy, key string) string {
		id, _, err := s.Submit(now, store.Submission{
			Queue: "batch", Capability: "owner.work", Request: []byte(key), Requires: map[string]int64{"cpu_milli": 1},
			RequestFP: []byte("fp"), Idempotent: true, IdempotencyKey: "cascade-" + key,
			CancellationPolicy: policy,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	parent = submit(policy, "parent")
	child = submit("", "child")
	if _, err := s.BindDependency(now, store.Dependency{ParentID: parent, Semantic: "turn-1",
		ChildID: child, Capability: "child.work", Digest: "digest", AttrsJSON: "{}",
		Ownership: store.BindingOwnershipOwned, CancelPolicy: bindPolicy}); err != nil {
		t.Fatal(err)
	}
	return parent, child
}

func openOwnedCancelFabric(t *testing.T, ctx context.Context) (*fabric.Fabric, *store.Store) {
	t.Helper()
	db := filepath.Join(t.TempDir(), "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 4000}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	s, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return f, s
}

// TestCancelCascadesToOrphanedOwnedChild: fabric.Cancel(parent) must cancel the
// parent and, because the parent owns its descendants (cancel_when_unreferenced
// binding) and the child has no other live parent, cancel the child too — and
// tell the child's lease owner to let go, exactly as the parent's own Cancel
// does.
func TestCancelCascadesToOrphanedOwnedChild(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, s := openOwnedCancelFabric(t, ctx)
	now := time.Now()
	parent, child := seedOwnedGraph(t, s, now, store.TaskPolicyOwnedDescendants, store.BindingCancelWhenUnreferenced)
	// The child is running somewhere: lease it to a worker identity. Its
	// worker must be told to let go, so fabric.Cancel addresses it a Cancel
	// (nothing subscribes in this process, which is exactly what a worker on
	// another node would look like from here — the publish must still succeed).
	if moved, err := s.Admit(now, child); err != nil || !moved {
		t.Fatalf("admit child = %v, %v", moved, err)
	}
	if _, err := s.LeaseAt(now, child, "zombie.boot", "zombie", now.Add(time.Minute), map[string]int64{"cpu_milli": 1}); err != nil {
		t.Fatal(err)
	}

	if err := fabric.Cancel(ctx, f, fabric.TaskID(parent), "operator said stop"); err != nil {
		t.Fatalf("fabric.Cancel on an owned parent: %v", err)
	}
	for id, want := range map[string]string{parent: "cancelled", child: "cancelled"} {
		got, err := s.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != want {
			t.Fatalf("task %s after fabric.Cancel = %q, want %s", id, got.State, want)
		}
	}
}

// TestCancelDoesNotCascadeWhenParentDetaches: the default policy leaves
// children running; fabric.Cancel cancels only the parent.
func TestCancelDoesNotCascadeWhenParentDetaches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, s := openOwnedCancelFabric(t, ctx)
	now := time.Now()
	parent, child := seedOwnedGraph(t, s, now, "", store.BindingCancelWhenUnreferenced)
	if err := fabric.Cancel(ctx, f, fabric.TaskID(parent), "stop"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(parent); err != nil {
		t.Fatal(err)
	} else if got.State != "cancelled" {
		t.Fatalf("parent = %q, want cancelled", got.State)
	}
	if got, err := s.Get(child); err != nil {
		t.Fatal(err)
	} else if got.State == "cancelled" {
		t.Fatal("a detach parent's cancel cancelled its child")
	}
	// The child is not stuck: it completes normally.
	if moved, err := s.Admit(now, child); err != nil || !moved {
		t.Fatalf("admit child = %v, %v", moved, err)
	}
	epoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, epoch, "worker", []byte("late"), "", nil); err != nil {
		t.Fatal(err)
	}
	out, err := fabric.AwaitBytes(ctx, f, fabric.TaskID(child))
	if err != nil {
		t.Fatalf("await orphaned child: %v", err)
	}
	if string(out) != "late" {
		t.Fatalf("orphaned child result = %q, want late", out)
	}
}
