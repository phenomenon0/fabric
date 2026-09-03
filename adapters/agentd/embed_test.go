package agentd_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// The C3 embed: a real agentd runtime runs inside an agent.run task handler,
// in one in-process fabric. The run's journal rows land in the task's own
// task_events ledger through the fence (worker → coordinator RunAppend op →
// store.AppendRunEvent) — the run is the task, the journal is the ledger.
// The fake LLM drives one tool step then finishes; the counters are the
// no-recall/no-rerun witnesses.
func TestAnAgentdRunExecutesInsideAnAgentRunTask(t *testing.T) {
	var calls, effects atomic.Int32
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
			// First turn: ask for the touch tool.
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

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")

	f, err := fabric.Open(ctx, fabric.Config{
		Node:      "omen",
		Store:     db,
		Resources: fabric.Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close() })

	touch := facade.Tool{
		Name: "touch", Description: "write a marker", Parameters: map[string]any{"type": "object"},
		Risk: facade.RiskSafe, Idempotent: true,
		Run: func(c context.Context, _ map[string]any) (string, error) {
			effects.Add(1)
			return "ok", nil
		},
	}
	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: t.TempDir(),
		LLMBaseURL:    llm.URL,
		LLMModel:      "fake",
		MaxSteps:      5,
		Tools:         []facade.Tool{touch},
	}); err != nil {
		t.Fatalf("register agentd: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "agent.run",
		&fabricv0.RunRequest{Prompt: "touch it", MaxSteps: 5})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if out.GetStatus() != "completed" {
		t.Fatalf("run status = %q, want completed (summary %q)", out.GetStatus(), out.GetSummary())
	}
	if calls.Load() != 2 {
		t.Errorf("LLM calls = %d, want 2 (one per step)", calls.Load())
	}
	if effects.Load() != 1 {
		t.Errorf("tool effects = %d, want exactly 1", effects.Load())
	}

	// The ledger is the journal: read the run's rows from the task's own
	// task_events, through a second pool the way an operator's console would.
	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("open second pool: %v", err)
	}
	defer s2.Close()
	evs, err := s2.Events(string(id), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	count := func(typ string) int {
		n := 0
		for _, e := range evs {
			if e.Type == typ {
				n++
			}
		}
		return n
	}
	for _, want := range []struct {
		typ  string
		want int
	}{
		{"RUN_STARTED", 1},
		{"LLM_CALL_COMPLETED", 2}, // one per step; the dedupe keys llm:1/llm:2 held
		{"TOOL_CALL_COMPLETED", 1},
		{"RUN_COMPLETED", 1},
	} {
		if got := count(want.typ); got != want.want {
			t.Errorf("%s = %d, want %d — the run's journal did not land in the ledger", want.typ, got, want.want)
		}
	}
	// The reply the fabric returned is the run's own: task id is the run id.
	if out.GetSteps() != 2 {
		t.Errorf("reply steps = %d, want 2", out.GetSteps())
	}
}
