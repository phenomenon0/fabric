package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestDependencySuspensionReleasesSingleRunningSlot(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetQueue(Queue{ID: "background", Weight: 1, MaxRunning: ptr[int64](1)}); err != nil {
		t.Fatal(err)
	}
	sub := func(key string) string {
		t.Helper()
		id, _, err := s.Submit(now, Submission{Queue: "background", Capability: "child",
			Request: []byte(key), RequestFP: []byte("request"), Idempotent: true,
			Requires: map[string]int64{"cpu_milli": 1}, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := s.Admit(now, id); err != nil || !ok {
			t.Fatalf("admit %s = %v, %v", key, ok, err)
		}
		return id
	}
	parent := sub("parent")
	child := sub("child")
	epoch, err := s.Lease(now, parent, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Pick(nil); err != nil {
		t.Fatal(err)
	} else if got != "" {
		t.Fatalf("pick while parent occupies max_running=1 = %q, want empty", got)
	}
	if err := s.SuspendDependency(now, parent, epoch, "worker", "unbound-child"); !errors.Is(err, ErrDependencyNotFound) {
		t.Fatalf("suspend without a durable binding = %v, want dependency-not-found", err)
	}
	if got, err := s.Get(parent); err != nil {
		t.Fatal(err)
	} else if got.State != "leased" || got.Reserved["cpu_milli"] != 1 {
		t.Fatalf("unbound suspension changed parent: state=%q reserved=%v", got.State, got.Reserved)
	}
	if _, err := s.BindDependency(now, Dependency{ParentID: parent, Semantic: "child", ChildID: child,
		Capability: "child", Digest: "digest", AttrsJSON: "{}"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SuspendDependency(now, parent, epoch, "worker", child); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Pick(nil); err != nil {
		t.Fatal(err)
	} else if got != "background" {
		t.Fatalf("pick after parent suspension = %q, want background", got)
	}
	if woken, err := s.WakeDependencies(now, child); err != nil {
		t.Fatal(err)
	} else if len(woken) != 0 {
		t.Fatalf("woke nonterminal dependency = %v", woken)
	}
	if _, err := s.BindDependency(now, Dependency{ParentID: parent, Semantic: "child", ChildID: child,
		Capability: "child", Digest: "different", AttrsJSON: "{}"}); !errors.Is(err, ErrDependencyConflict) {
		t.Fatalf("bind mismatch = %v, want dependency conflict", err)
	}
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
	if len(woken) != 1 || woken[0] != parent {
		t.Fatalf("woken = %v, want [%s]", woken, parent)
	}
	got, err := s.Get(parent)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "eligible" {
		t.Fatalf("parent state after child completion = %q, want eligible", got.State)
	}
	if got.Attempt != 0 {
		t.Fatalf("dependency continuation consumed attempt: got %d, want 0 before re-lease", got.Attempt)
	}
}

func TestDependencyBindingAndWakeSurviveStoreReopen(t *testing.T) {
	now := time.Unix(1_700_000_100, 0)
	path := filepath.Join(t.TempDir(), "fabric.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueue(Queue{ID: "background", Weight: 1, MaxRunning: ptr[int64](1)}); err != nil {
		s.Close()
		t.Fatal(err)
	}
	submit := func(key string) string {
		t.Helper()
		id, _, err := s.Submit(now, Submission{Queue: "background", Capability: "echo",
			Request: []byte(key), RequestFP: []byte("echo-request"), RequestType: "echo.Request",
			ReplyFP: []byte("echo-reply"), ReplyType: "echo.Reply", ContractFP: []byte("echo-contract"), Idempotent: true,
			Requires: map[string]int64{"cpu_milli": 1}, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		ok, err := s.Admit(now, id)
		if err != nil || !ok {
			t.Fatalf("admit %s = %v, %v", key, ok, err)
		}
		return id
	}
	parent, child := submit("parent"), submit("child")
	epoch, err := s.Lease(now, parent, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	if _, err := s.BindDependency(now, Dependency{ParentID: parent, Semantic: "turn-1", ChildID: child,
		Capability: "echo", Digest: "stable-digest", AttrsJSON: "{}"}); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.SuspendDependency(now, parent, epoch, "worker", child); err != nil {
		s.Close()
		t.Fatal(err)
	}
	childEpoch, err := s.Lease(now, child, "worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Commit(now, child, childEpoch, "worker", []byte("done"), "", nil); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	d, found, err := s.LookupDependency(parent, "turn-1")
	if err != nil || !found || d.ChildID != child {
		t.Fatalf("reopened dependency = %+v, found=%v, err=%v", d, found, err)
	}
	woken, err := s.WakeReadyDependencies(now)
	if err != nil {
		t.Fatal(err)
	}
	if len(woken) != 1 || woken[0] != parent {
		t.Fatalf("reopened wake = %v, want [%s]", woken, parent)
	}
	if got, err := s.Get(parent); err != nil {
		t.Fatal(err)
	} else if got.State != "eligible" {
		t.Fatalf("reopened parent state = %q, want eligible", got.State)
	} else if got.Attempt != 0 {
		t.Fatalf("reopened dependency continuation consumed attempt: got %d, want 0", got.Attempt)
	}
}
