package store

import (
	"errors"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// C1 of BLUEPRINT §17 row 5 (NORTHSTAR.md): the run's journal IS the task's
// ledger. agentd's semantic events — RUN_STARTED, LLM_CALL_COMPLETED,
// TOOL_CALL_*, CONFIRMATION_REQUESTED/APPROVED — are rows in this task's
// task_events journal, written by the lease holder through the same fenced
// one-tx statement as every other fact, keyed per run (llm:<step>,
// tool:<step>:<id>, approval:<requestID>) so a resume after a node change — a
// new attempt at a new epoch — replays the rows the predecessor wrote.
//
// Delete seq-in-SQL, the dedupe index, or the fence and this goes red. The
// approval half is the subtle one: the decision is keyed by the agentd
// requestID, not by attempt, because the human approves once under attempt N
// and the resume that consumes the decision runs under N+1 — scoping the key
// to the attempt (fabric's own approval:<id>:<attempt>) would make the second
// epoch's re-delivery a second row and the run would ask the human again.
func TestAnAgentRunsJournalIsItsTasksEventLedger(t *testing.T) {
	s := open(t)
	reqFP := fp.FingerprintOf(&fabricv0.RunRequest{})
	id := submit(t, s, Submission{
		Queue:      "agents",
		Capability: "agent.run",
		RequestFP:  reqFP,
		Idempotent: true, // §17 row 5: run-level resume is safe by journal dedupe
	})
	mustAdmit(t, s, id)
	if got, err := s.Get(id); err != nil || string(got.RequestFP) != string(reqFP) {
		t.Fatalf("request_fp = %x (err %v), want the frozen agent.proto descriptor fingerprint", got.RequestFP, err)
	}

	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}

	// The run journals its life through AppendRunEvent, the §17-row-5 seam.
	run := func(typ, payload, key string) {
		t.Helper()
		if err := s.AppendRunEvent(t0, id, epoch, "omen/a", typ, payload, key); err != nil {
			t.Fatalf("append %s: %v", typ, err)
		}
	}
	run("RUN_STARTED", `{"config":{"max_steps":3}}`, "")
	run("LLM_CALL_COMPLETED", `{"message":"step 1 turn"}`, "llm:1")
	run("TOOL_CALL_STARTED", `{"tool":"touch_1"}`, "")
	run("TOOL_CALL_COMPLETED", `{"tool":"touch_1","output":"ok"}`, "tool:1:call_1")
	run("CONFIRMATION_REQUESTED", `{"tool":"bash","request_id":"req-abc"}`, "approval-req:req-abc")

	// Exactly one row per dedupe key: re-delivering the same fact (a retried
	// append, a replay) must not double the journal.
	if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "LLM_CALL_COMPLETED",
		`{"message":"step 1 turn"}`, "llm:1"); err != nil {
		t.Fatalf("re-append llm:1: %v", err)
	}
	if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "TOOL_CALL_COMPLETED",
		`{"tool":"touch_1","output":"ok"}`, "tool:1:call_1"); err != nil {
		t.Fatalf("re-append tool:1:call_1: %v", err)
	}

	// The node dies mid-run; the coordinator's reaper transitions the expired
	// lease back to pending (backoff via not_before), the queue re-admits it,
	// and it is re-leased to omen/b at a new epoch. The successor re-delivers
	// the decision it must honor: the same approval:<requestID> key at the new
	// epoch must dedupe to the row the predecessor wrote — keying by attempt
	// would make this a second row.
	reaped, err := s.Reap(t0.Add(35 * time.Second))
	if err != nil {
		t.Fatalf("reap the dead worker's lease: %v", err)
	}
	if len(reaped) != 1 || reaped[0].ID != id {
		t.Fatalf("reap returned %+v, want the one expired run", reaped)
	}
	admitted, err := s.Admit(t0.Add(37*time.Second), id) // past Reap's not_before
	if err != nil || !admitted {
		t.Fatalf("re-admit after reap: admitted=%v err=%v", admitted, err)
	}
	epoch2, err := s.Lease(t0.Add(40*time.Second), id, "omen/b", t0.Add(70*time.Second), nil)
	if err != nil {
		t.Fatalf("re-lease after reap: %v", err)
	}
	if epoch2 != epoch+1 {
		t.Fatalf("re-lease epoch = %d, want %d (the fence must mint a new epoch)", epoch2, epoch+1)
	}
	if err := s.AppendRunEvent(t0.Add(41*time.Second), id, epoch2, "omen/b", "CONFIRMATION_APPROVED",
		`{"request_id":"req-abc","approved":true}`, "approval:req-abc"); err != nil {
		t.Fatalf("append decision at the new epoch: %v", err)
	}
	// A second human answer to the same request is a no-op, not a second row.
	if err := s.AppendRunEvent(t0.Add(42*time.Second), id, epoch2, "omen/b", "CONFIRMATION_APPROVED",
		`{"request_id":"req-abc","approved":true}`, "approval:req-abc"); err != nil {
		t.Fatalf("re-append decision: %v", err)
	}

	// The journal is gapless and each run fact appears exactly once across the
	// epoch change.
	evs, err := s.Events(id, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	seen := map[uint64]string{} // seq -> type
	for _, e := range evs {
		if _, dup := seen[e.Seq]; dup {
			t.Fatalf("seq %d appears twice; seq is per task and gapless", e.Seq)
		}
		seen[e.Seq] = e.Type
	}
	if n := len(evs); n > 0 && evs[n-1].Seq != uint64(n) {
		t.Errorf("journal seqs are not gapless: last seq %d for %d rows", evs[n-1].Seq, n)
	}
	for typ, want := range map[string]int{
		"LLM_CALL_COMPLETED":     1, // llm:1 deduped across re-delivery
		"TOOL_CALL_COMPLETED":    1, // tool:1:call_1 deduped
		"CONFIRMATION_REQUESTED": 1,
		"CONFIRMATION_APPROVED":  1, // approval:req-abc deduped across the epoch change
		"LEASE_EXPIRED":          1, // exactly one reap of the dead node
		"ASSIGNED":               2, // attempts == expired + 1 (R2 round-3 rule)
	} {
		if got := countEvents(t, s, id, typ); got != want {
			t.Errorf("%s events = %d, want %d", typ, got, want)
		}
	}

	// And the fence applies to run-journal writes like any other: an append by
	// a worker that no longer holds the lease writes nothing at all.
	if err := s.AppendRunEvent(t0.Add(45*time.Second), id, epoch, "omen/a", "LLM_CALL_COMPLETED",
		`{"message":"stale"}`, "llm:9"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("stale-epoch run append err = %v, want ErrLeaseLost (the journal is fenced)", err)
	}
	if got := countEvents(t, s, id, "LLM_CALL_COMPLETED"); got != 1 {
		t.Errorf("LLM_CALL_COMPLETED = %d after a stale append, want 1", got)
	}
}
