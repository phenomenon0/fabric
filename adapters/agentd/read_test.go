package agentd_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// The ledger round-trips: events journaled through the fence decode back into
// run events with their correlation, dedupe keys and typed payloads intact,
// and the run's status derives from what it journaled. This is the read half
// of C4 — what recovery replays over when a run resumes on another attempt.
func TestLedgerStoreReadsBackWhatTheRunJournaled(t *testing.T) {
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "fake",
			"choices": []map[string]any{{
				"message":       map[string]any{"role": "assistant", "content": "done"},
				"finish_reason": "stop",
			}},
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

	if err := agentd.Register(ctx, f, agentd.Config{
		WorkspaceRoot: t.TempDir(), LLMBaseURL: llm.URL, LLMModel: "fake", MaxSteps: 5,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	id, err := fabric.Submit(ctx, f, "agent.run", &fabricv0.RunRequest{Prompt: "hi"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.RunReply](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	}

	// Read the run's journal back, the way a resume would: a fresh
	// ledger-backed store with an in-process reader over the ledger file.
	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("second pool: %v", err)
	}
	defer s2.Close()
	ls := agentd.NewLedgerStoreWithReader(context.Background(), string(id), s2)

	evs, err := ls.Query(facade.RunID(id), 0, 0)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(evs) < 3 {
		t.Fatalf("decoded run events = %d, want the run's journal (RUN_STARTED, LLM_CALL_COMPLETED, RUN_COMPLETED at least)", len(evs))
	}
	// Fabric lifecycle rows are filtered out of the agentd view.
	for _, e := range evs {
		switch e.Type {
		case "SUBMITTED", "ASSIGNED", "COMPLETED", "BLOCKED":
			t.Errorf("fabric lifecycle row %s leaked into the run journal view", e.Type)
		}
		if e.SeqNum == 0 {
			t.Errorf("event %s decoded with seq 0", e.Type)
		}
	}
	// The run's own terminal status derives from its journal.
	info, err := ls.GetRunInfo(context.Background(), facade.RunID(id))
	if err != nil {
		t.Fatalf("run info: %v", err)
	}
	if info.Status != facade.RunStatus("completed") {
		t.Errorf("run status = %q, want completed (derived from RUN_COMPLETED)", info.Status)
	}
	if info.LastSeq == 0 {
		t.Errorf("last seq = 0, want the final journal seq")
	}
}
