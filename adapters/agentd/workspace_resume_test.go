//go:build linux

package agentd_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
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

// TestResumeAfterWorkspaceWriteReplaysExactlyOnce drives the Phase-3
// checkpoint-publication crash shape at the workspace boundary: attempt 1
// completes a file-writing tool (the mirror has made the MANIFEST durable),
// then dies mid-run on a later step. The resumed attempt must (a) materialize
// the durable workspace, (b) replay journaled turns instead of re-calling the
// model, and (c) never re-run the completed tool — its workspace effect
// happened exactly once. The post-resume deletion proves the mirror keeps the
// durable file set exact after a resumed attempt writes again.
func TestResumeAfterWorkspaceWriteReplaysExactlyOnce(t *testing.T) {
	started := make(chan struct{}) // attempt 1 is inside the interrupted tool
	var llmCalls, edits, deletes, holdInvocations atomic.Int32
	var steps atomic.Int32

	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llmCalls.Add(1)
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var msg map[string]any
		finish := "tool_calls"
		tool := "edit"
		if len(req.Messages) > 0 {
			last := req.Messages[len(req.Messages)-1]
			switch {
			case last.Role == "tool" && strings.Contains(last.Content, "edited"):
				tool = "hold"
			case last.Role == "tool" && strings.Contains(last.Content, "held"):
				tool = "cleanup"
			case last.Role == "tool" && strings.Contains(last.Content, "cleaned"):
				msg = map[string]any{"role": "assistant", "content": "done"}
				finish = "stop"
			}
		}
		if msg == nil {
			msg = map[string]any{
				"role": "assistant", "content": "",
				"tool_calls": []map[string]any{{
					"id": "call_x", "type": "function",
					"function": map[string]any{"name": tool, "arguments": "{}"},
				}},
			}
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
		MaxConcurrency: 1,
		Log:            slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close() })

	workspaceBase := t.TempDir()
	var mu sync.Mutex
	var roots []string
	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: workspaceBase, LLMBaseURL: llm.URL, LLMModel: "fake", MaxSteps: 8,
		ToolFactory: func(root string) ([]facade.Tool, error) {
			mu.Lock()
			roots = append(roots, root)
			mu.Unlock()
			return []facade.Tool{
				{
					Name: "edit", Description: "write plan.txt", Parameters: map[string]any{"type": "object"},
					Risk: facade.RiskSafe, Idempotent: true,
					Run: func(context.Context, map[string]any) (string, error) {
						edits.Add(1)
						if err := os.WriteFile(filepath.Join(root, "plan.txt"), []byte("v1"), 0o600); err != nil {
							return "", err
						}
						return "edited plan.txt", nil
					},
				},
				{
					Name: "hold", Description: "hold the run", Parameters: map[string]any{"type": "object"},
					Risk: facade.RiskSafe, Idempotent: true,
					Run: func(c context.Context, _ map[string]any) (string, error) {
						n := holdInvocations.Add(1)
						if n == 1 {
							// Attempt 1: hold the run mid-flight after the
							// edit's MANIFEST row is durable; the lease is
							// reaped out from under it (the interruption).
							select {
							case <-started:
							default:
								close(started)
							}
							<-c.Done()
							return "", c.Err()
						}
						steps.Add(1)
						return "held", nil
					},
				},
				{
					Name: "cleanup", Description: "delete plan.txt", Parameters: map[string]any{"type": "object"},
					Risk: facade.RiskSafe, Idempotent: true,
					Run: func(context.Context, map[string]any) (string, error) {
						deletes.Add(1)
						if err := os.Remove(filepath.Join(root, "plan.txt")); err != nil {
							return "", err
						}
						return "cleaned plan.txt", nil
					},
				},
			}, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	id, err := fabric.Submit(ctx, f, agentd.Cap, &fabricv0.RunRequest{Prompt: "plan it", MaxSteps: 8})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// Wait until attempt 1 is genuinely mid-run (inside the interrupted tool,
	// after the edit's workspace state is mirror-durable), then reap its lease.
	select {
	case <-started:
	case <-ctx.Done():
		if st, serr := fabric.Status(f, id); serr == nil {
			t.Fatalf("attempt 1 never reached the interrupted tool (llm=%d edits=%d state=%q): %v",
				llmCalls.Load(), edits.Load(), st.State, ctx.Err())
		}
		t.Fatal("attempt 1 never reached the interrupted tool")
	}
	if edits.Load() != 1 {
		t.Fatalf("edit effects before reap = %d, want 1", edits.Load())
	}
	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("second pool: %v", err)
	}
	defer s2.Close()
	if _, err := s2.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap attempt 1: %v", err)
	}

	out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
	if err != nil {
		t.Fatalf("await after interruption: %v", err)
	}
	if out.GetStatus() != "completed" {
		t.Fatalf("run status = %q, want completed (summary %q)", out.GetStatus(), out.GetSummary())
	}
	if edits.Load() != 1 {
		t.Errorf("edit effects = %d, want exactly 1: the completed tool re-ran after resume", edits.Load())
	}
	if deletes.Load() != 1 {
		t.Errorf("cleanup effects = %d, want exactly 1", deletes.Load())
	}
	if n := holdInvocations.Load(); n != 2 {
		t.Errorf("hold invocations = %d, want 2 (attempt 1's interruption + one resumed re-run)", n)
	}
	// Journal replay: the resumed attempt never re-asked the model for the
	// turns attempt 1 already completed (edit + hold request = calls 1-2), so
	// the only fresh model calls are the post-resume transcript (calls 3-4).
	if n := llmCalls.Load(); n != 4 {
		t.Errorf("LLM calls = %d, want 4: journaled turns must be replayed, not re-called", n)
	}

	mu.Lock()
	gotRoots := append([]string(nil), roots...)
	mu.Unlock()
	if len(gotRoots) != 2 {
		t.Fatalf("tool factory calls = %d, want 2 (fresh + resumed attempt)", len(gotRoots))
	}
	for i, root := range gotRoots {
		if !strings.HasPrefix(root, filepath.Join(workspaceBase, ".fabric-agentd")) {
			t.Errorf("tool factory root[%d] = %q, want a private run root below the workspace base", i, root)
		}
	}
	if gotRoots[0] != gotRoots[1] {
		t.Errorf("fresh root %q != resumed root %q; one run keeps one durable private workspace", gotRoots[0], gotRoots[1])
	}
	// The resumed attempt materialized the durable workspace, then the cleanup
	// tool deleted the file; the mirror walked the deletion, so the run's root
	// is exact: plan.txt is gone.
	final := gotRoots[len(gotRoots)-1]
	if _, err := os.Stat(filepath.Join(final, "plan.txt")); !os.IsNotExist(err) {
		t.Errorf("plan.txt survived the post-resume deletion in the durable workspace: %v", err)
	}
}
