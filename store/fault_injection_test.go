package store

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

// TestFaultCrashBeforeAppendLeavesNoCommittedTrace: a write whose journal
// append never happens must leave no local rows, advance nothing, and poison
// the writer so a subsequent append cannot silently proceed.
func TestFaultCrashBeforeAppendLeavesNoCommittedTrace(t *testing.T) {
	l := &failingJournal{Log: transitionlog.NewMemory()}
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	headBefore, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l.fail = true
	if _, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("fp"), Idempotent: true}); err == nil {
		t.Fatal("submit succeeded without a journal append")
	}
	headAfter, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if headAfter.Sequence != headBefore.Sequence {
		t.Fatalf("crash-before-append advanced the journal: %d -> %d", headBefore.Sequence, headAfter.Sequence)
	}
	var n int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("speculative task row visible: %d %v", n, err)
	}
	d, err := s.Durability()
	if err != nil {
		t.Fatal(err)
	}
	if !d.WriteStopped {
		t.Fatal("writer not poisoned after a refused append")
	}
	l.fail = false
	if err := s.SetQueue(Queue{ID: "after-crash", Weight: 1}); err == nil {
		t.Fatal("poisoned writer resumed silently")
	}
}

// TestFaultCrashAfterAppendBeforeLocalCommitRecoversRecord models the window
// between a durable journal append and its local SQLite commit. A process that
// dies there leaves the journal ahead of the projection's applied sequence.
// The deterministic equivalent is a second writer advancing the same journal
// past this projection's applied sequence: reopening the first projection (or
// recovering fresh) must replay every such record, and the writer must be
// able to continue at the new head.
func TestFaultCrashAfterAppendBeforeLocalCommitRecoversRecord(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	sA, pathA := openJournalAt(t, l, 1, true, nil)
	now := richNow
	idA, _, err := sA.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("a"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, sA, now.Add(time.Second), idA)
	appliedA, err := sA.Durability()
	if err != nil {
		t.Fatal(err)
	}
	// The crashed writer never applies anything past appliedA.AppliedSequence.
	if err := sA.Close(); err != nil {
		t.Fatal(err)
	}

	// A second writer (term unchanged) appends further records beyond A's view.
	sB, _ := openJournalAt(t, l, 1, false, nil)
	idB, _, err := sB.Submit(now.Add(time.Minute), Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("b"), Idempotent: true, IdempotencyKey: "post-crash-key"})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, sB, now.Add(time.Minute+time.Second), idB)
	if err := sB.Commit(now.Add(time.Minute+2*time.Second), idB, currentEpoch(t, sB, idB), "host-a.b1", []byte("answer-b"), "", nil); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := sB.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	head, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if head.Sequence <= appliedA.AppliedSequence {
		t.Fatalf("setup did not advance the journal past the crashed projection: head %d applied %d", head.Sequence, appliedA.AppliedSequence)
	}
	if err := sB.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the crashed writer's projection: the missing suffix replays.
	sA2, err := OpenJournal(t.Context(), pathA, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer sA2.Close()
	d, err := sA2.Durability()
	if err != nil {
		t.Fatal(err)
	}
	if d.AppliedSequence != head.Sequence {
		t.Fatalf("reopened projection applied %d, want journal head %d", d.AppliedSequence, head.Sequence)
	}
	gotDigest, err := sA2.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("replayed projection diverged from the acknowledged state\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	if _, err := sA2.Get(idB); err != nil {
		t.Fatalf("post-crash record missing after reopen: %v", err)
	}
	// The recovered writer appends at the new head instead of conflicting.
	headBefore, _ := l.Head(t.Context())
	if _, _, err := sA2.Submit(now.Add(2*time.Minute), Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("after"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence+1 {
		t.Fatalf("recovered writer did not resume at the new head: %d -> %d", headBefore.Sequence, headAfter.Sequence)
	}
}

// TestFaultLostAckResolvesByStableCommandIdentityNoDuplicateWork proves a lost
// append acknowledgment is resolved against the exact command identity, so
// neither the append nor the local work is duplicated across replay.
func TestFaultLostAckResolvesByStableCommandIdentityNoDuplicateWork(t *testing.T) {
	l := &failingJournal{Log: transitionlog.NewMemory()}
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	headBefore, _ := l.Head(t.Context())
	l.loseAck = true
	now := richNow
	id, existing, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "stable-command-key"})
	if err != nil {
		t.Fatalf("lost-ack submit: %v", err)
	}
	if existing {
		t.Fatal("fresh submit reported an existing task")
	}
	headAfter, _ := l.Head(t.Context())
	if headAfter.Sequence != headBefore.Sequence+1 {
		t.Fatalf("lost ack duplicated the append: %d -> %d", headBefore.Sequence, headAfter.Sequence)
	}
	// The local commit also proceeded after resolution; journal some run facts
	// with dedupe keys so re-delivery after recovery cannot double them.
	mustAdmit(t, s, id)
	epoch, err := s.Lease(now, id, "host-a.b1", now.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AppendRunEvent(now, id, epoch, "host-a.b1", "LLM_CALL_COMPLETED", `{"m":"1"}`, "llm:1"); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendRunEvent(now, id, epoch, "host-a.b1", "LLM_CALL_COMPLETED", `{"m":"1"}`, "llm:1"); err != nil {
		t.Fatal(err)
	}
	l.loseAck = false
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the same projection: exactly one task, exactly one journaled fact.
	same, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer same.Close()
	if n := countTasks(t, same); n != 1 {
		t.Fatalf("reopened projection has %d tasks, want 1", n)
	}
	if got := countEvents(t, same, id, "LLM_CALL_COMPLETED"); got != 1 {
		t.Fatalf("replayed dedupe key produced %d rows, want 1", got)
	}
	// Recovery onto a fresh database is identical, and the stable command
	// identity still dedupes a resubmission.
	fresh, _ := openJournalAt(t, l, 1, false, nil)
	if n := countTasks(t, fresh); n != 1 {
		t.Fatalf("fresh recovery has %d tasks, want 1", n)
	}
	if got := countEvents(t, fresh, id, "LLM_CALL_COMPLETED"); got != 1 {
		t.Fatalf("fresh recovery doubled the journaled fact: %d", got)
	}
	sameID, existing, err := fresh.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "stable-command-key"})
	if err != nil {
		t.Fatal(err)
	}
	if !existing || sameID != id {
		t.Fatalf("stable command identity did not dedupe: id %q existing %v", sameID, existing)
	}
}

func countTasks(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestFaultStaleWriterRestartFencedAfterTakeover: after a new term is
// established, a stale writer restart — on its old projection or on a fresh
// database — must be refused, never allowed to rebase across the barrier.
func TestFaultStaleWriterRestartFencedAfterTakeover(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	if _, _, err := s.Submit(richNow, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("fp"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	startJournalTerm(t, l, 2) // takeover by a newer term

	oldTerm := JournalConfig{Log: l, Term: 1}
	if got, err := OpenJournal(t.Context(), path, oldTerm); err == nil {
		got.Close()
		t.Fatal("stale writer restarted on its old projection")
	} else if !errors.Is(err, transitionlog.ErrFenced) {
		t.Fatalf("stale restart on old projection = %v, want ErrFenced", err)
	}
	if got, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "stale.db"), oldTerm); err == nil {
		got.Close()
		t.Fatal("stale writer restarted onto a fresh database")
	} else if !errors.Is(err, transitionlog.ErrFenced) {
		t.Fatalf("stale restart on fresh database = %v, want ErrFenced", err)
	}
	// The legitimate new-term writer can recover and write.
	current, _ := openJournalAt(t, l, 2, false, nil)
	if _, _, err := current.Submit(richNow.Add(time.Hour), Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("term2"), Idempotent: true}); err != nil {
		t.Fatalf("new-term writer refused: %v", err)
	}
}

// TestFaultRecoveryOntoFreshDatabaseComparesRowsAndArtifactHashes recovers a
// rich state (dependencies, MANIFEST artifacts, secrets, worker, export
// cursor) onto a fresh database by full replay and compares rows, dependency
// rows, artifact references and the full-row digest — not just task counts.
func TestFaultRecoveryOntoFreshDatabaseComparesRowsAndArtifactHashes(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, path0 := openJournalAt(t, l, 1, true, cas.verify)
	ids := populateRich(t, s0, cas)
	wantDigest, err := s0.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	// Reference: reopening the original projection (same journal, no suffix).
	ref, err := OpenJournal(t.Context(), path0, JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer ref.Close()
	// Recovery onto a brand-new database.
	rec, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fresh.db"), JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()
	gotDigest, err := rec.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("fresh recovery diverged\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	assertSameState(t, ref, rec, ids)
}

// TestFaultMissingArtifactFailsClosedAtCheckpointBuildAndRecovery: a
// checkpoint must not commit while a referenced artifact is missing, and a
// retained checkpoint whose referenced artifact disappears must fail closed at
// recovery instead of restoring rows that point at nothing.
func TestFaultMissingArtifactFailsClosedAtCheckpointBuildAndRecovery(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s, cas)
	e := newCkEngine(t, 0, cas.verify)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	list, err := e.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("checkpoint list = %d, %v", len(list), err)
	}
	refs := artifactRefs(t, s)
	if len(refs) == 0 {
		t.Fatal("fixture referenced no artifacts")
	}
	// The artifact store loses one referenced object (simulated host/disk loss
	// of the CAS): a fresh Build must fail closed and commit nothing new.
	delete(cas.have, refs[0])
	if _, err := e.Build(t.Context(), s, l); err == nil || !strings.Contains(err.Error(), "artifact") {
		t.Fatalf("build with missing artifact = %v, want artifact failure", err)
	}
	list, err = e.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("missing-artifact build committed a checkpoint: %d, %v", len(list), err)
	}
	// Recovery of the already-committed checkpoint must fail closed too.
	target := filepath.Join(t.TempDir(), "never.db")
	if _, err := e.Recover(t.Context(), l, target); err == nil || !strings.Contains(err.Error(), "artifact") {
		t.Fatalf("recovery with missing artifact = %v, want artifact failure", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fail-closed recovery materialized a database for missing artifacts")
	}
}

// TestFaultUnwritableRecoveryTargetFailsClosed exercises the disk-full /
// unwritable-target failure class: recovery must return an error and leave no
// partial database behind.
func TestFaultUnwritableRecoveryTargetFailsClosed(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s, l); err != nil {
		t.Fatal(err)
	}
	// Target inside a directory that does not exist: the materialize write
	// fails part-way and must not leave anything.
	missing := filepath.Join(t.TempDir(), "no", "such", "dir", "recovered.db")
	if _, err := e.Recover(t.Context(), l, missing); err == nil {
		t.Fatal("recovery into an unwritable target succeeded")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed recovery left a database at the unwritable target")
	}
	// Target whose parent is a regular file: refused before any write.
	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Recover(t.Context(), l, filepath.Join(blocker, "x.db")); err == nil {
		t.Fatal("recovery under a regular file succeeded")
	}
}
