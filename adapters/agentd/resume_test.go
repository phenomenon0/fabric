package agentd_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// The C4 resume, in-process and over the real path: attempt 1 starts the run
// and is interrupted mid-tool (its lease is reaped out from under it, exactly
// what a node death does); the task is re-placed; attempt 2's handler sees a
// journal that started but never ended and RESUMES from the ledger instead of
// starting over — step 1's LLM turn is replayed, not re-called, and the
// idempotent tool that was interrupted mid-flight is re-run exactly once.
//
// The fake LLM drives one tool step then finishes: calls == 2 means step 1
// was replayed (attempt 2 never re-asked for it), effects == 1 means the
// interrupted tool ran exactly once in total.
func TestAnInterruptedRunResumesFromTheLedgerOnTheNextAttempt(t *testing.T) {
	started := make(chan struct{}) // attempt 1's tool is in flight
	var calls, effects atomic.Int32
	var toolCalls atomic.Int32
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		last := req.Messages[len(req.Messages)-1]
		msg := map[string]any{"role": "assistant", "content": "done"}
		finish := "stop"
		if last.Role != "tool" {
			msg = map[string]any{
				"role": "assistant", "content": "",
				"tool_calls": []map[string]any{{
					"id": "call_1", "type": "function",
					"function": map[string]any{"name": "touch", "arguments": "{}"},
				}},
			}
			finish = "tool_calls"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "fake",
			"choices": []map[string]any{{"message": msg, "finish_reason": finish}},
		})
	}))
	defer llm.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Store: db,
		Resources:      fabric.Resources{"cpu_milli": 4000},
		MaxConcurrency: 1, // one attempt at a time on the worker
		Log:            slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close() })

	touch := facade.Tool{
		Name: "touch", Description: "write a marker", Parameters: map[string]any{"type": "object"},
		Risk: facade.RiskSafe, Idempotent: true,
		Run: func(c context.Context, _ map[string]any) (string, error) {
			n := toolCalls.Add(1)
			if n == 1 {
				// Attempt 1: hold the tool in flight until the lease is reaped
				// (the interruption), never performing the effect.
				close(started)
				<-c.Done()
				return "", c.Err()
			}
			// Attempt 2's re-run of the interrupted tool: the effect lands.
			effects.Add(1)
			return "ok", nil
		},
	}
	workspaceBase := t.TempDir()
	var rootsMu sync.Mutex
	var toolRoots []string
	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: workspaceBase, LLMBaseURL: llm.URL, LLMModel: "fake", MaxSteps: 5,
		// A root-bound factory is what the worker uses for facade.Builtins.
		// Record its input so this test proves both the fresh attempt and the
		// recovered attempt receive the run's private durable root rather than
		// the worker's shared workspace base.
		ToolFactory: func(root string) ([]facade.Tool, error) {
			rootsMu.Lock()
			toolRoots = append(toolRoots, root)
			rootsMu.Unlock()
			return []facade.Tool{touch}, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "agent.run", &fabricv0.RunRequest{Prompt: "touch it", MaxSteps: 5})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// Wait until attempt 1 is genuinely mid-tool, then reap its lease: the
	// interruption a kill -9 causes on a real node. The coordinator's own
	// cycle reaps expired leases; this second pool reaps on the same store so
	// the task becomes re-placeable immediately.
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("attempt 1 never reached the tool")
	}
	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("second pool: %v", err)
	}
	defer s2.Close()
	if _, err := s2.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap attempt 1: %v", err)
	}

	// The worker notices the lost lease on its next renew, cancels attempt 1,
	// and the re-placement runs attempt 2 — which must resume, not restart.
	out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
	if err != nil {
		t.Fatalf("await after interruption: %v", err)
	}
	if out.GetStatus() != "completed" {
		t.Fatalf("run status = %q, want completed (%q)", out.GetStatus(), out.GetSummary())
	}
	if calls.Load() != 2 {
		t.Errorf("LLM calls = %d, want 2: step 1's turn was journaled and replayed, not re-called (no-recall)", calls.Load())
	}
	if effects.Load() != 1 {
		t.Errorf("tool effects = %d, want exactly 1: the interrupted idempotent tool ran once (no-rerun)", effects.Load())
	}
	if n := toolCalls.Load(); n != 2 {
		t.Errorf("tool invocations = %d, want 2 (interrupted attempt + one re-run)", n)
	}

	rootsMu.Lock()
	roots := append([]string(nil), toolRoots...)
	rootsMu.Unlock()
	if len(roots) != 2 {
		t.Fatalf("tool factory calls = %d, want 2 (fresh and resumed attempt)", len(roots))
	}
	privatePrefix := filepath.Join(workspaceBase, ".fabric-agentd") + string(filepath.Separator)
	for i, root := range roots {
		if root == workspaceBase || !strings.HasPrefix(root, privatePrefix) {
			t.Errorf("tool factory root[%d] = %q, want a private run root below %q", i, root, privatePrefix)
		}
	}
	if roots[0] != roots[1] {
		t.Errorf("fresh root %q != resumed root %q; one run must keep one durable private workspace", roots[0], roots[1])
	}
}
