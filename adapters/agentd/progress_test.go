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
	"testing"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// PROGRESS was built end to end — wire message, subject, coordinator handler,
// fenced store write, dedupe — and had no producer in production code. The
// adapter's own hook was wired to fail: UpdateRunProgress returned "unreadable"
// and agentd ignored the error, so the one thing that knows whether an agent
// run is advancing said nothing and no one noticed.
//
// This is what having a producer buys. A run's journal now records that it
// moved, per step, which is the evidence a stall check reads: an agent loop
// stuck inside an LLM call that accepted the request and went quiet renews its
// lease forever, and the lease cannot tell that apart from a long step. The
// PROGRESS rows can, because they stop.
//
// It goes through a real fabric — Submit, place, lease, handler, fenced write —
// because the fence is the point: the report is a worker-to-coordinator write
// on {task, epoch, worker} like Complete, and a report that does not survive it
// is not evidence of anything.
func TestAnAgentRunReportsProgressPerStep(t *testing.T) {
	// Two steps: the first asks for the tool, the second finishes. One
	// PROGRESS row per step is the count the assertion below is about.
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		msg := map[string]any{"role": "assistant", "content": "done"}
		finish := "stop"
		if req.Messages[len(req.Messages)-1].Role != "tool" {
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
		Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 4000},
		Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close() })

	touch := facade.Tool{
		Name: "touch", Description: "write a marker", Parameters: map[string]any{"type": "object"},
		Risk: facade.RiskSafe, Idempotent: true,
		Run: func(context.Context, map[string]any) (string, error) { return "ok", nil },
	}
	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: t.TempDir(), LLMBaseURL: llm.URL, LLMModel: "fake",
		MaxSteps: 5, Tools: []facade.Tool{touch},
	}); err != nil {
		t.Fatalf("register agentd: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "agent.run", &fabricv0.RunRequest{Prompt: "touch it", MaxSteps: 5})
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

	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("open second pool: %v", err)
	}
	defer s2.Close()
	evs, err := s2.Events(string(id), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	var notes []string
	for _, e := range evs {
		if e.Type != "PROGRESS" {
			continue
		}
		// A row that survived the fence carries the epoch it was written under;
		// a report the fence rejected leaves no row at all, which is why the
		// count below is the whole assertion.
		if e.Epoch == 0 {
			t.Errorf("a PROGRESS row at seq %d carries epoch 0: it was written outside the attempt's fence", e.Seq)
		}
		var p struct {
			Note string `json:"note"`
		}
		if err := json.Unmarshal([]byte(e.Payload), &p); err != nil {
			t.Fatalf("PROGRESS payload at seq %d: %v (%s)", e.Seq, err, e.Payload)
		}
		notes = append(notes, p.Note)
	}
	if len(notes) < 2 {
		t.Fatalf("the run journaled %d PROGRESS rows over a 2-step run, want one per step: %v; "+
			"with none, nothing downstream can tell a wedged agent loop from a slow one", len(notes), notes)
	}
	for i, n := range notes {
		// The step number is what makes a note evidence rather than a
		// heartbeat: two identical notes in a row are a loop going round, and
		// a reader cannot see that if the note never says which step it is.
		if !strings.HasPrefix(n, "step ") {
			t.Errorf("PROGRESS note %d is %q, want it to name the step it reports", i, n)
		}
	}
	if notes[0] == notes[len(notes)-1] {
		t.Errorf("every PROGRESS note is %q: the step counter is not moving, so a run stuck on one "+
			"step is indistinguishable from one making progress", notes[0])
	}
}
