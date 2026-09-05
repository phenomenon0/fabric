package store

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

func startJournalTerm(t *testing.T, l transitionlog.Log, term uint64) {
	t.Helper()
	h, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = l.Append(t.Context(), transitionlog.Record{Version: 1, CommandID: NewID(time.Now()), Term: term, ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm})
	if err != nil {
		t.Fatal(err)
	}
}

func TestJournalReconstructsAcknowledgedStateOnNewDisk(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	path := filepath.Join(t.TempDir(), "original.db")
	s, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1800000000, 123000000)
	id, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", Request: []byte{0, 1, 255}, RequestFP: []byte("request"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply", ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Admit(now, id); err != nil {
		t.Fatal(err)
	}
	epoch, err := s.Lease(now, id, "worker.boot", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(now, id, epoch, "worker.boot"); err != nil {
		t.Fatal(err)
	}
	if err = s.Commit(now, id, epoch, "worker.boot", []byte{0, 255, 128}, "", nil); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveSecret(now, id, "opaque", []byte{0, 255, 1}, "test-wrap"); err != nil {
		t.Fatal(err)
	}
	want, err := s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	events, err := s.Events(id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if accidental, err := Open(path); err == nil {
		accidental.Close()
		t.Fatal("unprotected writer opened a protected projection")
	}
	startJournalTerm(t, l, 2)
	restored, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "replacement.db"), JournalConfig{Log: l, Term: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	got, err := restored.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("task changed across recovery\nwant=%+v\ngot=%+v", want, got)
	}
	gotEvents, err := restored.Events(id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, gotEvents) {
		t.Fatal("journal changed across recovery")
	}
	secrets, err := restored.LoadSecrets(id)
	if err != nil || len(secrets) != 1 || !reflect.DeepEqual(secrets[0].Ciphertext, []byte{0, 255, 1}) {
		t.Fatalf("secrets=%v error=%v", secrets, err)
	}
}

type failingJournal struct {
	transitionlog.Log
	fail, loseAck bool
}

func (l *failingJournal) Append(ctx context.Context, r transitionlog.Record) (transitionlog.Receipt, error) {
	if l.fail {
		return transitionlog.Receipt{}, transitionlog.ErrNotReady
	}
	rc, err := l.Log.Append(ctx, r)
	if err == nil && l.loseAck {
		return transitionlog.Receipt{}, transitionlog.ErrAmbiguous
	}
	return rc, err
}

func TestJournalFailureRollsBackAndStopsFurtherMutations(t *testing.T) {
	l := &failingJournal{Log: transitionlog.NewMemory()}
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "projection.db"), JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	l.fail = true
	if err := s.SetQueue(Queue{ID: "must-not-exist", Weight: 1}); err == nil {
		t.Fatal("acknowledged mutation without journal")
	}
	var n int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM queues WHERE queue_id='must-not-exist'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("speculative write visible: %d %v", n, err)
	}
	l.fail = false
	if err := s.SetQueue(Queue{ID: "also-refused", Weight: 1}); err == nil {
		t.Fatal("poisoned writer continued")
	}
}

func TestJournalLostAppendAckResolvesOriginalRecord(t *testing.T) {
	l := &failingJournal{Log: transitionlog.NewMemory()}
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "projection.db"), JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	before, _ := l.Head(t.Context())
	l.loseAck = true
	if err := s.SetQueue(Queue{ID: "resolved", Weight: 1.125}); err != nil {
		t.Fatal(err)
	}
	after, _ := l.Head(t.Context())
	if after.Sequence != before.Sequence+1 {
		t.Fatalf("lost ack duplicated append: before=%v after=%v", before, after)
	}
}

func TestJournalOldTermCannotCommitAfterTakeover(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "projection.db"), JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startJournalTerm(t, l, 2)
	if err := s.SetQueue(Queue{ID: "stale", Weight: 1}); !errors.Is(err, transitionlog.ErrFenced) {
		t.Fatalf("old term returned %v", err)
	}
}
