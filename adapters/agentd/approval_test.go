package agentd_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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

// The other half of C4, and the reason §14 makes approval a task *state*: the
// same interruption as TestAnInterruptedRunResumesFromTheLedgerOnTheNextAttempt
// but with a NON-idempotent tool, where "resume from the ledger" would be the
// wrong answer. The effect already landed and was never journaled, so replaying
// the call would do it twice; agentd refuses to guess and parks the run
// needs_review, and the adapter turns that into fabric.RequireApproval, so the
// TASK sits blocked — not failed, not retried, not holding a lease — until a
// human calls Resume. The approval then means "go on without that tool", which
// is why the effect counter must still read 1 after the run completes.
//
// Delete the FailInterruptedTools call in resumeRun and this hangs on the same
// review forever; delete the RequireApproval mapping and the task fails instead
// of parking; make the tool idempotent and it never parks at all.
func TestANonIdempotentInterruptionParksTheTaskUntilAHumanApproves(t *testing.T) {
	started := make(chan struct{}) // attempt 1's effect has landed
	var calls, effects, toolCalls atomic.Int32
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
					"function": map[string]any{"name": "reboot", "arguments": "{}"},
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
		MaxConcurrency: 1,
		Log:            slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close() })

	reboot := facade.Tool{
		Name: "reboot", Description: "reboot the node", Parameters: map[string]any{"type": "object"},
		Risk: facade.RiskSafe, Idempotent: false, // the whole point: re-running is not free
		Run: func(c context.Context, _ map[string]any) (string, error) {
			toolCalls.Add(1)
			// The effect lands FIRST, then the node dies before the result is
			// journaled: the exact window in which a replay would do it twice.
			effects.Add(1)
			select {
			case <-started:
			default:
				close(started)
			}
			<-c.Done()
			return "", c.Err()
		},
	}
	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: t.TempDir(), LLMBaseURL: llm.URL, LLMModel: "fake", MaxSteps: 5,
		Tools: []facade.Tool{reboot},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "agent.run", &fabricv0.RunRequest{Prompt: "reboot it", MaxSteps: 5})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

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

	// Attempt 2 resumes, finds the half-done non-idempotent call, and parks.
	st := waitBlockedTask(ctx, t, f, id)
	if !strings.Contains(st.BlockReason, "reboot") {
		t.Errorf("block reason = %q, want it to name the tool the human has to rule on", st.BlockReason)
	}
	if st.Worker != "" {
		t.Errorf("parked task still holds worker %q: blocked must hand the lease back", st.Worker)
	}
	if n := toolCalls.Load(); n != 1 {
		t.Fatalf("tool invocations before approval = %d, want 1: parking must not re-run it", n)
	}

	// The human approves: go on WITHOUT redoing the reboot.
	if err := fabric.Resume(ctx, f, id); err != nil {
		t.Fatalf("resume: %v", err)
	}
	out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
	if err != nil {
		t.Fatalf("await after approval: %v", err)
	}
	if out.GetStatus() != "completed" {
		t.Fatalf("run status = %q, want completed (%q)", out.GetStatus(), out.GetSummary())
	}
	if effects.Load() != 1 {
		t.Errorf("effects = %d, want exactly 1: approval means continue, never repeat the reboot", effects.Load())
	}
	if n := toolCalls.Load(); n != 1 {
		t.Errorf("tool invocations = %d, want 1: the interrupted call is journaled failed, not retried", n)
	}
	if calls.Load() != 2 {
		t.Errorf("LLM calls = %d, want 2: step 1 is replayed from the ledger, only the post-tool turn is new", calls.Load())
	}

	// Approving a task that is no longer blocked is a no-op, not a second run:
	// the retry button a human leans on twice must not resurrect a finished task.
	var ferr *fabric.Error
	if err := fabric.Resume(ctx, f, id); !errors.As(err, &ferr) || ferr.Code != "NOT_FOUND" {
		t.Errorf("second resume = %v, want NOT_FOUND: double-approve must not re-place a settled task", err)
	}
	if effects.Load() != 1 {
		t.Errorf("effects after double-approve = %d, want 1", effects.Load())
	}
}

func waitBlockedTask(ctx context.Context, t *testing.T, f *fabric.Fabric, id fabric.TaskID) fabric.TaskStatus {
	t.Helper()
	for {
		st, err := fabric.Status(f, id)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		switch st.State {
		case "blocked":
			return st
		case "succeeded", "failed", "cancelled":
			t.Fatalf("task reached %q without ever parking for approval (reason %v)", st.State, st.Reason)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task never parked (last state %q)", st.State)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
