package agentd_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

func TestAgentRunDependencyReleasesSameQueueMaxRunningSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 1000},
		MaxConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	// Parent and delegated child intentionally share a queue whose active limit
	// is one. The child can run only after the parent has checkpointed and
	// released both coordinator and worker-side reservations.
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
	var childOnce sync.Once
	childRan := make(chan struct{})
	if err := fabric.Provide[*fabricv0.GenerateRequest, *fabricv0.GenerateReply](f, fabric.Capability{
		Name: "llm.generate", Idempotent: true, Attrs: map[string]string{"model": "fake"},
	}, func(context.Context, *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
		childOnce.Do(func() { close(childRan) })
		return &fabricv0.GenerateReply{Model: "fake", FinishReason: "stop",
			Message: &fabricv0.ChatMessage{Role: "assistant", Content: "delegated result"}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := agentd.Register(ctx, f, agentd.Config{WorkspaceRoot: t.TempDir(), LLMModel: "fake", MaxSteps: 1}); err != nil {
		t.Fatal(err)
	}
	id, err := fabric.Submit(ctx, f, agentd.Cap, &fabricv0.RunRequest{Prompt: "say hello", MaxSteps: 1})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-childRan:
	case <-ctx.Done():
		st, serr := fabric.Status(f, id)
		t.Fatalf("delegated child never ran under max_running=1: status=%+v status_err=%v: %v", st, serr, ctx.Err())
	}
	for {
		st, err := fabric.Status(f, id)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == "succeeded" {
			break
		}
		if st.State == "failed" || st.State == "cancelled" {
			t.Fatalf("agent run ended %q before resumed: %+v", st.State, st)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("agent run never resumed after child execution: %+v", st)
		case <-time.After(50 * time.Millisecond):
		}
	}
	out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != "completed" || out.GetSummary() != "delegated result" {
		t.Fatalf("agent run result = status %q summary %q", out.GetStatus(), out.GetSummary())
	}
}

func ptrInt64(v int64) *int64 { return &v }
