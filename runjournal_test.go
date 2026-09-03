package fabric_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// The write half of BLUEPRINT §17 row 5 (NORTHSTAR.md single truth), over the
// real path: a task handler journals its run's semantic events through
// fabric.JournalRunEvent — worker → coordinator RunAppend op → the fenced
// store.AppendRunEvent — and the rows land in the task's own task_events
// ledger, deduped by agentd's per-run keys. The fence is not something the
// handler asserts: the task id and lease epoch are read from the handler's
// ctx, so the only thing a handler can journal to is its own task under its
// own lease.
//
// Delete the fence from RunAppend's store statement and this still passes
// (the handler is honest); delete the dedupe index, or have the worker send
// twice on two epochs, and the count assertions go red.
func TestARunJournalsThroughTheFenceToItsTasksLedger(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	err = fabric.Provide[*fabricv0.RunRequest, *fabricv0.RunReply](f, fabric.Capability{
		Name:       "agent.run",
		Idempotent: true, // §17 row 5: run-level resume is safe by journal dedupe
	}, func(ctx context.Context, in *fabricv0.RunRequest) (*fabricv0.RunReply, error) {
		// The run's life, journaled through the fence. Re-deliveries of the
		// same fact (a retried append) must dedupe to one row.
		if err := fabric.JournalRunEvent(ctx, "RUN_STARTED", `{"config":{"max_steps":1}}`, ""); err != nil {
			return nil, err
		}
		if err := fabric.JournalRunEvent(ctx, "LLM_CALL_COMPLETED", `{"message":"turn 1"}`, "llm:1"); err != nil {
			return nil, err
		}
		if err := fabric.JournalRunEvent(ctx, "LLM_CALL_COMPLETED", `{"message":"turn 1"}`, "llm:1"); err != nil {
			return nil, err // re-delivery: must be refused by the dedupe index
		}
		if err := fabric.JournalRunEvent(ctx, "TOOL_CALL_COMPLETED", `{"tool":"touch_1","output":"ok"}`, "tool:1:call_1"); err != nil {
			return nil, err
		}
		if err := fabric.JournalRunEvent(ctx, "TOOL_CALL_COMPLETED", `{"tool":"touch_1","output":"ok"}`, "tool:1:call_1"); err != nil {
			return nil, err // re-delivery again
		}
		return &fabricv0.RunReply{Summary: "done", Steps: 1, Status: "completed"}, nil
	})
	if err != nil {
		t.Fatalf("provide agent.run: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "agent.run", &fabricv0.RunRequest{Prompt: "go"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	} else if out.GetStatus() != "completed" {
		t.Fatalf("reply status = %q, want completed", out.GetStatus())
	}

	// Read the ledger the way an operator's console would: a second read-only
	// pool over the same file. The run's rows share the task's gapless journal
	// with the fabric's own lifecycle rows.
	s2, err := store.Open(db)
	if err != nil {
		t.Fatalf("open second pool: %v", err)
	}
	defer s2.Close()
	evs, err := s2.Events(string(id), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if len(evs) == 0 {
		t.Fatal("journal is empty; the handler's appends never landed")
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
	if got := count("RUN_STARTED"); got != 1 {
		t.Errorf("RUN_STARTED = %d, want 1", got)
	}
	if got := count("LLM_CALL_COMPLETED"); got != 1 {
		t.Errorf("LLM_CALL_COMPLETED = %d, want 1 (the re-delivered llm:1 deduped)", got)
	}
	if got := count("TOOL_CALL_COMPLETED"); got != 1 {
		t.Errorf("TOOL_CALL_COMPLETED = %d, want 1 (the re-delivered tool:1:call_1 deduped)", got)
	}
	for i, e := range evs {
		if i > 0 && e.Seq != evs[i-1].Seq+1 {
			t.Fatalf("journal seqs not gapless at %d: %d then %d", i, evs[i-1].Seq, e.Seq)
		}
	}

	// And the lane is closed: journaling from a context that is not a task
	// attempt (no worker, no task row) must fail loudly, not vanish.
	if err := fabric.JournalRunEvent(context.Background(), "RUN_STARTED", "{}", ""); err == nil {
		t.Error("JournalRunEvent outside an attempt = nil, want an error")
	} else if !strings.Contains(err.Error(), "no worker") && !strings.Contains(err.Error(), "no task") {
		t.Errorf("outside-attempt error = %v, want it to name the missing attempt", err)
	}
}

// The read half of the lane, over the real path: inside one task attempt, a
// handler journals events through the fence and then reads its own journal
// back from the coordinator over the bus. This is the replay path a resume
// uses on a later attempt — same wire, later epoch.
func TestAHandlerReadsItsRunJournalBackOverTheBus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	err = fabric.Provide[*fabricv0.RunRequest, *fabricv0.RunReply](f, fabric.Capability{
		Name: "journal.roundtrip", Idempotent: true,
	}, func(ctx context.Context, in *fabricv0.RunRequest) (*fabricv0.RunReply, error) {
		taskID := fabric.CallID(ctx)
		if taskID == "" {
			t.Fatal("no task id in handler ctx")
		}
		for _, e := range []struct {
			typ, payload, key string
		}{
			{"RUN_STARTED", `{"config":{"max_steps":1}}`, ""},
			{"LLM_CALL_COMPLETED", `{"message":"turn 1"}`, "llm:1"},
			{"LLM_CALL_COMPLETED", `{"message":"turn 1"}`, "llm:1"}, // dedupes
			{"RUN_COMPLETED", `{}`, ""},
		} {
			if err := fabric.JournalRunEvent(ctx, e.typ, e.payload, e.key); err != nil {
				return nil, err
			}
		}
		js, state, _, err := fabric.ReadRunJournal(ctx, taskID, 0)
		if err != nil {
			return nil, err
		}
		if !strings.Contains(js, "LLM_CALL_COMPLETED") || !strings.Contains(js, "RUN_STARTED") {
			return nil, fmt.Errorf("journal read back %q, want the run's events", js)
		}
		if state == "" {
			return nil, fmt.Errorf("task state not returned by the read")
		}
		// The dedupe held: exactly one llm:1 row on the wire.
		if n := strings.Count(js, "LLM_CALL_COMPLETED"); n != 1 {
			return nil, fmt.Errorf("LLM_CALL_COMPLETED rows = %d on the wire, want 1 (dedupe held)", n)
		}
		return &fabricv0.RunReply{Summary: "ok", Status: "completed"}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	id, err := fabric.Submit(ctx, f, "journal.roundtrip", &fabricv0.RunRequest{Prompt: "go"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if out, err := fabric.Await[*fabricv0.RunReply](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	} else if out.GetStatus() != "completed" {
		t.Fatalf("status = %q, want completed", out.GetStatus())
	}
}
