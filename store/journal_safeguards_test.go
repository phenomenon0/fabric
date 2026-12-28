package store

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/object"
	"github.com/phenomenon0/fabric/transitionlog"
)

func TestRefusedProtectionDoesNotMarkLocalDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "local.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueue(Queue{ID: "untouched", Weight: 9}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	l := transitionlog.NewMemory()
	for _, barrier := range []bool{false, true} {
		if barrier {
			startJournalTerm(t, l, 1)
		}
		if got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1}); err == nil {
			got.Close()
			t.Fatal("unsafe open succeeded")
		}
		s, err = Open(path)
		if err != nil {
			t.Fatalf("refused protection poisoned local database: %v", err)
		}
		var weight float64
		if err := s.r.QueryRow(`SELECT weight FROM queues WHERE queue_id='untouched'`).Scan(&weight); err != nil || weight != 9 {
			t.Fatalf("local state changed: %v %v", weight, err)
		}
		s.Close()
	}
}

func TestRefusedJournalOpenDoesNotMigrateUntrackedTasks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := s.Submit(time.Now(), Submission{Queue: "batch", Capability: "legacy", RequestFP: []byte("request"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	if got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1}); err == nil {
		got.Close()
		t.Fatal("untracked open accepted")
	}
	s, err = OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Get(id)
	if err != nil || got.State != "pending" {
		t.Fatalf("refused recovery migrated legacy task: %+v, %v", got, err)
	}
}

func TestArtifactFailureDuringReplayCanResumeSameProjection(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	accept := func(context.Context, []string) error { return nil }
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "source.db"), JournalConfig{Log: l, Term: 1, Import: true, VerifyArtifacts: accept})
	if err != nil {
		t.Fatal(err)
	}
	ref := object.Address([]byte("remote bytes"))
	id, _, err := s.Submit(time.Now(), Submission{Queue: "batch", Capability: "probe.echo", RequestRef: ref,
		RequestFP: []byte("request"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply", ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	startJournalTerm(t, l, 2)
	path := filepath.Join(t.TempDir(), "recover.db")
	missing := errors.New("remote artifact missing")
	checks := 0
	deny := func(_ context.Context, refs []string) error {
		checks++
		if len(refs) != 1 || refs[0] != ref {
			t.Fatalf("wrong refs: %v", refs)
		}
		return missing
	}
	if got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 2, VerifyArtifacts: deny}); !errors.Is(err, missing) {
		if got != nil {
			got.Close()
		}
		t.Fatalf("replay ignored artifact failure: %v", err)
	}
	if checks == 0 {
		t.Fatal("replay did not verify references")
	}
	// The atomic initial marker lets recovery resume on the same path after
	// the remote artifact is repaired; no local state is silently overlaid.
	s, err = OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 2, VerifyArtifacts: accept})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Get(id)
	if err != nil || got.RequestRef != ref {
		t.Fatalf("restored task=%+v err=%v", got, err)
	}
}

type missingBarrierLog struct{ transitionlog.Log }

func (l missingBarrierLog) Read(ctx context.Context, from uint64, limit int) ([]transitionlog.Entry, error) {
	entries, err := l.Log.Read(ctx, from, limit)
	if len(entries) > 0 && entries[0].Receipt.Sequence == 1 {
		entries[0].Record.Kind = transitionlog.KindTransition
	}
	return entries, err
}

func TestJournalRequiresInitialAuthorityBarrier(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "bad.db"), JournalConfig{Log: missingBarrierLog{l}, Term: 1, Import: true})
	if s != nil {
		s.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "authority barrier") {
		t.Fatalf("missing barrier accepted: %v", err)
	}
}

func TestNoncanonicalGenesisIsRefusedBeforeJournalAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "custom.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.w.Exec(`CREATE INDEX custom_history ON tasks(updated_at)`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	if got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1, Import: true}); err == nil || !strings.Contains(err.Error(), "canonical migration") {
		if got != nil {
			got.Close()
		}
		t.Fatalf("unreproducible genesis accepted: %v", err)
	}
	h, err := l.Head(t.Context())
	if err != nil || h.Sequence != 1 {
		t.Fatalf("rejected import wrote journal state: %+v, %v", h, err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatalf("rejected schema import protected local DB: %v", err)
	}
	s.Close()
}

func TestJournalRecoversDependencyAndPendingWakeOnFreshDisk(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "source.db"), JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	makeTask := func() (string, uint64) {
		t.Helper()
		id, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("request"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply", ContractFP: []byte("contract"), Idempotent: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Admit(now, id); err != nil {
			t.Fatal(err)
		}
		epoch, err := s.Lease(now, id, "worker", now.Add(time.Minute), nil)
		if err != nil {
			t.Fatal(err)
		}
		return id, epoch
	}
	parent, epoch := makeTask()
	child, childEpoch := makeTask()
	if _, err := s.BindDependency(now, Dependency{ParentID: parent, Semantic: "turn", ChildID: child, Capability: "probe.echo", Digest: "stable", AttrsJSON: "{}"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SuspendDependency(now, parent, epoch, "worker", child); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, child, childEpoch, "worker", []byte("answer"), "", nil); err != nil {
		t.Fatal(err)
	}
	s.Close() // simulate loss before the coordinator records the parent's wake
	startJournalTerm(t, l, 2)
	s, err = OpenJournal(t.Context(), filepath.Join(t.TempDir(), "replacement.db"), JournalConfig{Log: l, Term: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d, found, err := s.LookupDependency(parent, "turn")
	if err != nil || !found || d.ChildID != child {
		t.Fatalf("replayed dependency=%+v found=%v err=%v", d, found, err)
	}
	woken, err := s.WakeReadyDependencies(now)
	if err != nil || len(woken) != 1 || woken[0] != parent {
		t.Fatalf("recovered wake=%v err=%v", woken, err)
	}
	p, err := s.Get(parent)
	if err != nil || p.State != "eligible" || p.Attempt != 0 {
		t.Fatalf("recovered continuation=%+v err=%v", p, err)
	}
}
