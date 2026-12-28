//go:build linux

package agentd_test

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// TestCancelParkedAgentRunLeavesChildDurable is grand-plan Phase 3's "cancel a
// parked parent": an agent.run parent has checkpointed and parks (blocked) on
// its delegated llm.generate child under a max-running-one queue; the operator
// cancels the parked parent. Cancelling the parent's wait must not cancel the
// child — the child was created durably and keeps running to its own terminal
// state — and nothing may resurrect the cancelled parent or strand a
// reservation. A re-submitted identical request then gets its own single child
// (semantic keys are parent-scoped; one logical child per parent lifecycle).
func TestCancelParkedAgentRunLeavesChildDurable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")
	s, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: ptrInt64(1)}); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 4000},
		MaxConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })

	// The child provider is gated: the first delegated child signals that it
	// started and then waits, which holds the parked parent in blocked until
	// the test has observed and cancelled it. The gate releases once per run.
	release := make(chan struct{})
	var childStarted sync.Once
	childRan := make(chan struct{})
	if err := fabric.Provide[*fabricv0.GenerateRequest, *fabricv0.GenerateReply](f, fabric.Capability{
		Name: "llm.generate", Idempotent: true, Attrs: map[string]string{"model": "fake"},
	}, func(c context.Context, _ *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
		childStarted.Do(func() { close(childRan) })
		select {
		case <-release:
		case <-c.Done():
			return nil, c.Err()
		}
		return &fabricv0.GenerateReply{Model: "fake", FinishReason: "stop",
			Message: &fabricv0.ChatMessage{Role: "assistant", Content: "orphan result"}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := agentd.Register(ctx, f, agentd.Config{WorkspaceRoot: t.TempDir(), LLMModel: "fake", MaxSteps: 1}); err != nil {
		t.Fatal(err)
	}
	run := func() fabric.TaskID {
		t.Helper()
		id, err := fabric.Submit(ctx, f, agentd.Cap, &fabricv0.RunRequest{Prompt: "say hello", MaxSteps: 1})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	id := run()

	s2, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	// The child has started, which means the parent has durably created it and
	// is about to park. Wait for the parent to actually be blocked, then cancel
	// the parked parent. The parent stays blocked until the child is released,
	// so there is no window in which the parent can finish first.
	select {
	case <-childRan:
	case <-ctx.Done():
		t.Fatalf("delegated child never started: %v", ctx.Err())
	}
	var childID string
	for {
		st, err := s2.Get(string(id))
		if err != nil {
			t.Fatalf("read parent: %v", err)
		}
		if st.State == "blocked" && strings.HasPrefix(st.BlockReason, "dependency:") {
			childID = strings.TrimPrefix(st.BlockReason, "dependency:")
			break
		}
		if st.State == "failed" || st.State == "cancelled" || st.State == "succeeded" {
			t.Fatalf("parent reached %q before parking", st.State)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("parent never parked: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if childID == "" {
		t.Fatal("parent never parked on a delegated child")
	}
	if err := fabric.Cancel(ctx, f, id, "operator cancelled the parked run"); err != nil {
		t.Fatalf("cancel parked parent: %v", err)
	}
	if st, err := s2.Get(string(id)); err != nil {
		t.Fatal(err)
	} else if st.State != "cancelled" {
		t.Fatalf("parent after cancel = %q, want cancelled", st.State)
	} else if st.LeaseOwner != "" {
		t.Fatalf("cancelled parent still holds a reservation on %q", st.LeaseOwner)
	}
	// The already-created child keeps running to completion: cancelling the
	// parent's wait did not cancel the child.
	close(release)
	childDone := func() *store.Task {
		t.Helper()
		for {
			ch, err := s2.Get(childID)
			if err != nil {
				t.Fatalf("read child: %v", err)
			}
			if ch.State == "succeeded" || ch.State == "failed" || ch.State == "cancelled" {
				return ch
			}
			select {
			case <-ctx.Done():
				t.Fatalf("child never reached terminal state: %v", ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	if ch := childDone(); ch.State != "succeeded" {
		t.Fatalf("child after parent cancel = %q, want succeeded (a cancelled parent's wait must not cancel the child)", ch.State)
	} else if ch.LeaseOwner != "" {
		t.Fatalf("completed child still holds a reservation on %q", ch.LeaseOwner)
	}
	if st, err := s2.Get(string(id)); err != nil {
		t.Fatal(err)
	} else if st.State != "cancelled" {
		t.Fatalf("cancelled parent resurrected after child completion: %q", st.State)
	}

	// One logical child per parent lifecycle: an identical fresh request (a new
	// parent task) must not reuse the cancelled parent's binding, and must make
	// exactly one new child of its own. Status is polled rather than Await: an
	// agent.run parent checkpoints through blocked (dependency park) on its way
	// to completion, and Await treats blocked as terminal for the caller.
	id2 := run()
	for {
		st, err := s2.Get(string(id2))
		if err != nil {
			t.Fatalf("read second parent: %v", err)
		}
		if st.State == "succeeded" {
			break
		}
		if st.State == "failed" || st.State == "cancelled" {
			t.Fatalf("second run = %q, want succeeded", st.State)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("second run never finished: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	deps, err := s2.DependenciesForChild(childID)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range deps {
		if d.ParentID == string(id2) {
			t.Fatalf("the second parent reused the cancelled parent's child %q", childID)
		}
	}
	if st, err := s2.Get(string(id)); err != nil {
		t.Fatal(err)
	} else if st.State != "cancelled" {
		t.Fatalf("first parent left cancelled state: %q", st.State)
	}
}
