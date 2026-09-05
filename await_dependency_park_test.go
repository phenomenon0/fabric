package fabric_test

// Phase-3 residual: Await must distinguish a dependency park from a terminal
// (or human-gated) state. A parent that checkpoints and yields its reservation
// to a delegated child is not finished and needs no human: Await keeps polling
// through the blocked-dependency window (grand-plan Phase 3: dependency wait
// and approval wait are distinguishable) and completes when the child wakes
// the parent. Callers that poll Status see the park distinctly (blocked with a
// dependency: reason) and can keep polling.

import (
	"context"
	"io"
	"log/slog"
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

// TestAwaitWaitsThroughDependencyParkCompletes: submit an agent.run task that
// must delegate (the child provider is gated so the parent parks), call Await
// immediately — before the park even lands — and assert it still completes
// after the child finishes. Before the residual this returned ErrBlocked the
// instant the parent parked. Status meanwhile reports the park as blocked with
// a dependency: reason, never as a terminal state.
func TestAwaitWaitsThroughDependencyParkCompletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")
	s, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	maxRunning := int64(1)
	if err := s.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &maxRunning}); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 4000},
		MaxConcurrency: 1,
		Log:            slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })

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
			Message: &fabricv0.ChatMessage{Role: "assistant", Content: "delegated result"}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := agentd.Register(ctx, f, agentd.Config{WorkspaceRoot: t.TempDir(), LLMModel: "fake", MaxSteps: 1}); err != nil {
		t.Fatal(err)
	}
	id, err := fabric.Submit(ctx, f, agentd.Cap, &fabricv0.RunRequest{Prompt: "hi", MaxSteps: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Await starts immediately, before the parent has even parked.
	type awaitResult struct {
		out *fabricv0.RunReply
		err error
	}
	done := make(chan awaitResult, 1)
	go func() {
		out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
		done <- awaitResult{out, err}
	}()

	// Status distinguishes the park: blocked with a dependency: reason (a
	// continuation, not a failure and not an approval request).
	s2, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	select {
	case <-childRan:
	case <-ctx.Done():
		t.Fatalf("delegated child never started: %v", ctx.Err())
	}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		st, err := fabric.Status(f, id)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == "blocked" {
			if !strings.HasPrefix(st.BlockReason, "dependency:") {
				t.Fatalf("parked parent reason = %q, want a dependency: reason", st.BlockReason)
			}
			break
		}
		if st.State == "failed" || st.State == "cancelled" || st.State == "succeeded" {
			t.Fatalf("parent reached terminal %q while the child was still gated", st.State)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("parent never parked: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	// Release the child: the parent wakes and the still-open Await completes.
	close(release)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Await through a dependency park = %v, want completion", r.err)
		}
		if r.out.GetStatus() != "completed" || r.out.GetSummary() != "delegated result" {
			t.Fatalf("Await result = %q / %q, want completed / delegated result", r.out.GetStatus(), r.out.GetSummary())
		}
	case <-ctx.Done():
		t.Fatalf("Await never completed after the child finished: %v", ctx.Err())
	}
}
