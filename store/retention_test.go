package store

import (
	"testing"
	"time"
)

// TestPruningKeepsTheJournalOfEveryTaskThatCanStillResume is the test that
// makes PruneEvents safe to turn on.
//
// Replay is the resume path — BLUEPRINT §21, "the runlog is the ledger" — so a
// task's journal is not a log of what happened to it, it IS the task. Delete
// the journal of something that has not finished and the run is gone: the
// resumed attempt replays an empty history and redoes every tool call the first
// attempt already committed. That makes the predicate, not the deletion, the
// whole point of this code, and `finalized_at IS NOT NULL` is the predicate.
//
// `blocked` is the case that proves it, and the case a careless retention sweep
// gets wrong. It looks finished — no lease, no owner, nothing running, and it
// can sit that way for days waiting on a human — but it resumes the moment the
// human answers, so its journal is live state. If this test only used a
// `running` task the sweep could be written as "prune anything not leased" and
// still pass.
//
// Mutate `finalized_at IS NOT NULL` out of the DELETE and this goes red on the
// blocked task, which is exactly the row whose loss is silent in production.
func TestPruningKeepsTheJournalOfEveryTaskThatCanStillResume(t *testing.T) {
	s := open(t)

	// Two tasks that reach the same visible resting state — no lease, nothing
	// running — by opposite routes: one is over, one is waiting on a human.
	done := submit(t, s, Submission{Idempotent: true})
	waiting := submit(t, s, Submission{Idempotent: true})
	for _, id := range []string{done, waiting} {
		mustAdmit(t, s, id)
		epoch, err := s.Lease(t0, id, "omen.a", t0.Add(time.Minute), map[string]int64{"cpu_milli": 1000})
		if err != nil {
			t.Fatalf("lease %s: %v", id, err)
		}
		if err := s.Progress(t0, id, epoch, "omen.a", `{"note":"step 1"}`); err != nil {
			t.Fatalf("progress %s: %v", id, err)
		}
		if id == done {
			err = s.Commit(t0, id, epoch, "omen.a", []byte("result"), "", nil)
		} else {
			err = s.Block(t0, id, epoch, "omen.a", "NEEDS_APPROVAL")
		}
		if err != nil {
			t.Fatalf("finish %s: %v", id, err)
		}
	}

	before, err := s.Events(waiting, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if len(before) == 0 {
		t.Fatal("the blocked task has no journal rows to protect; this test would pass vacuously")
	}

	// A cutoff long after both tasks stopped moving: everything prunable is
	// prunable, so the only thing left deciding is the predicate.
	n, err := s.PruneEvents(t0.Add(24 * time.Hour))
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if n == 0 {
		t.Fatal("prune removed nothing; the succeeded task's journal should have gone")
	}

	if got, err := s.Events(done, 0); err != nil {
		t.Fatalf("events: %v", err)
	} else if len(got) != 0 {
		t.Errorf("succeeded task kept %d journal rows; nothing replays a finished task, so they grow forever", len(got))
	}

	if got, err := s.Events(waiting, 0); err != nil {
		t.Fatalf("events: %v", err)
	} else if len(got) != len(before) {
		t.Errorf("blocked task's journal went from %d rows to %d: it resumes by replay, so this deleted the run, "+
			"and the resumed attempt will redo every effect the first one already committed", len(before), len(got))
	}

	// The result outlives the journal. A caller can still Await a task whose
	// journal was pruned — the row is one row, the journal is the unbounded
	// part, and only the unbounded part is what retention is for.
	got, err := s.Get(done)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.State != "succeeded" || string(got.Result) != "result" {
		t.Errorf("state=%s result=%q after pruning; retention dropped the answer, not just the trail", got.State, got.Result)
	}
}

// TestNothingIsPrunedUntilRetentionSaysSo pins the cutoff itself. The sweep runs
// on every coordinator cycle once configured, so a cutoff that is off by a sign
// or a unit does not fail loudly — it silently deletes the journal of tasks that
// finished seconds ago, which is precisely the window an operator debugging a
// live incident is looking at.
func TestNothingIsPrunedUntilRetentionSaysSo(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen.a", t0.Add(time.Minute), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if err := s.Commit(t0, id, epoch, "omen.a", []byte("result"), "", nil); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// One second before it finalized: inside the retention window.
	if n, err := s.PruneEvents(t0.Add(-time.Second)); err != nil {
		t.Fatalf("prune: %v", err)
	} else if n != 0 {
		t.Fatalf("pruned %d rows of a task finalized after the cutoff; retention is not being honoured", n)
	}
	if got, err := s.Events(id, 0); err != nil {
		t.Fatalf("events: %v", err)
	} else if len(got) == 0 {
		t.Error("journal is empty inside the retention window")
	}
}
