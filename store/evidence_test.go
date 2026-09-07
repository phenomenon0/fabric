package store

// Durable provider-outcome evidence tests (schema rev 4): append/read ordering
// and paging, journaled replay + checkpoint recovery, append-only API surface,
// and the pre-rev-4 shape-gate wording.

import (
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

func evidenceKeyA() EvidenceKey {
	return EvidenceKey{Provider: "provider-a", Capability: "llm.generate", Model: "qwen3.5-9b@0.2.0", Runtime: "ctx=1024"}
}

func evidenceKeyB() EvidenceKey {
	return EvidenceKey{Provider: "provider-b", Capability: "llm.generate", Model: "qwen3.5-9b@0.2.0", Runtime: "ctx=1024"}
}

func ev(key EvidenceKey, kind string, latency int64) EvidenceEvent {
	return EvidenceEvent{
		Key:           key,
		Kind:          kind,
		LatencyMS:     latency,
		PolicyVersion: 1,
		RecordedAtMS:  1800000000000 + int64(latency),
	}
}

func TestEvidenceAppendReadOrderingAndPaging(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	keyA, keyB := evidenceKeyA(), evidenceKeyB()
	// Interleave two keys: seq must stay globally monotonic.
	for i := int64(1); i <= 5; i++ {
		if _, err := s.AppendEvidenceEvent(ev(keyA, EvidenceSuccess, i*10)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.AppendEvidenceEvent(ev(keyB, EvidenceFailure, i*5)); err != nil {
			t.Fatal(err)
		}
	}
	// Wait kinds are recorded too.
	if _, err := s.AppendEvidenceEvent(ev(keyA, EvidenceUserCancel, 3)); err != nil {
		t.Fatal(err)
	}
	global, err := s.EvidenceHead(nil)
	if err != nil || global != 11 {
		t.Fatalf("global head = %d err %v, want 11", global, err)
	}
	headA, err := s.EvidenceHead(&keyA)
	if err != nil || headA != 11 {
		t.Fatalf("key A head = %d err %v, want 11", headA, err)
	}
	// Per-key ordered paging: first page of 2, then the rest.
	page, err := s.ReadEvidenceEvents(keyA, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !page.More || len(page.Events) != 2 || page.Events[0].Seq != 1 || page.Events[1].Seq != 3 {
		t.Fatalf("first page = %+v", page)
	}
	rest, err := s.ReadEvidenceEvents(keyA, page.NextSeq, 10)
	if err != nil {
		t.Fatal(err)
	}
	if rest.More || len(rest.Events) != 4 {
		t.Fatalf("rest page = %+v", rest)
	}
	if rest.Events[0].Seq != 5 || rest.Events[len(rest.Events)-1].Seq != 11 {
		t.Fatalf("rest ordering = %+v", rest.Events)
	}
	allB, err := s.ReadEvidenceEvents(keyB, 0, 100)
	if err != nil || len(allB.Events) != 5 {
		t.Fatalf("key B events = %d err %v", len(allB.Events), err)
	}
	for i, e := range allB.Events {
		if e.Event.Kind != EvidenceFailure || e.Event.LatencyMS != int64(i+1)*5 {
			t.Fatalf("key B event %d = %+v", i, e)
		}
	}
}

func TestEvidenceInvalidAndLocalRefusal(t *testing.T) {
	local := open(t)
	if _, err := local.AppendEvidenceEvent(ev(evidenceKeyA(), EvidenceSuccess, 1)); !errors.Is(err, ErrEvidenceRequiresJournal) {
		t.Fatalf("local append = %v, want ErrEvidenceRequiresJournal", err)
	}
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	bad := []EvidenceEvent{
		ev(EvidenceKey{Provider: "bad provider", Capability: "c", Model: "m", Runtime: "ctx=1"}, EvidenceSuccess, 1),
		ev(EvidenceKey{Provider: "p", Capability: "c", Model: "m", Runtime: "not-a-descriptor"}, EvidenceSuccess, 1),
		ev(evidenceKeyA(), "not-a-kind", 1),
		func() EvidenceEvent { e := ev(evidenceKeyA(), EvidenceSuccess, -1); return e }(),
		func() EvidenceEvent {
			e := ev(evidenceKeyA(), EvidenceSuccess, 1)
			v := 1.5
			e.Pressure = &v
			return e
		}(),
		func() EvidenceEvent {
			e := ev(evidenceKeyA(), EvidenceSuccess, 1)
			v := math.NaN()
			e.Pressure = &v
			return e
		}(),
		func() EvidenceEvent {
			e := ev(evidenceKeyA(), EvidenceSuccess, 1)
			e.Code = "raw error with spaces and secrets"
			return e
		}(),
	}
	for _, e := range bad {
		if _, err := s.AppendEvidenceEvent(e); !errors.Is(err, ErrEvidenceInvalid) {
			t.Fatalf("invalid event %+v = %v, want ErrEvidenceInvalid", e, err)
		}
	}
	if head, _ := s.EvidenceHead(nil); head != 0 {
		t.Fatalf("invalid appends wrote rows: head %d", head)
	}
}

func TestEvidenceReplayAndCheckpointRecovery(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	keyA := evidenceKeyA()
	for i := int64(1); i <= 4; i++ {
		if _, err := s.AppendEvidenceEvent(ev(keyA, EvidenceSuccess, i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AppendEvidenceEvent(ev(evidenceKeyB(), EvidenceDependencyWait, 7)); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil { // host lost
		t.Fatal(err)
	}
	assertRecovered := func(t *testing.T, recovered *Store) {
		t.Helper()
		digest, err := recovered.StateDigest(t.Context())
		if err != nil || digest != wantDigest {
			t.Fatalf("recovered digest %s vs %s err %v", digest, wantDigest, err)
		}
		pageA, err := recovered.ReadEvidenceEvents(keyA, 0, 100)
		if err != nil || len(pageA.Events) != 4 {
			t.Fatalf("replayed key A = %d err %v", len(pageA.Events), err)
		}
		for i, e := range pageA.Events {
			if e.Event.LatencyMS != int64(i+1) || e.Event.Kind != EvidenceSuccess {
				t.Fatalf("replayed event %d = %+v", i, e)
			}
		}
		if head, _ := recovered.EvidenceHead(nil); head != 5 {
			t.Fatalf("replayed global head = %d", head)
		}
	}
	// Fresh-DB full replay.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	assertRecovered(t, full)
	if err := full.Close(); err != nil {
		t.Fatal(err)
	}
	// Checkpoint recovery onto a fresh host.
	e := newCkEngine(t, 0, nil)
	reopened, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Build(t.Context(), reopened, l); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "rec.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	assertRecovered(t, recovered)
}

// TestEvidenceNoUpdateOrDeletePath pins the append-only design at the API
// surface: no exported store method can mutate an evidence row after it was
// recorded.
func TestEvidenceNoUpdateOrDeletePath(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	if _, err := s.AppendEvidenceEvent(ev(evidenceKeyA(), EvidenceSuccess, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendEvidenceEvent(ev(evidenceKeyA(), EvidenceFailure, 2)); err != nil {
		t.Fatal(err)
	}
	// Reflection over the exported Store method set: nothing that mutates
	// evidence rows (update/delete/revoke/prune/clear) may exist.
	typ := reflect.TypeOf(s)
	for i := 0; i < typ.NumMethod(); i++ {
		name := typ.Method(i).Name
		for _, prefix := range []string{"Update", "Delete", "Revoke", "Prune", "Clear"} {
			if strings.HasPrefix(name, prefix) && strings.Contains(name, "Evidence") {
				t.Fatalf("append-only violated: exported mutator %s exists", name)
			}
		}
	}
	// Rows are stable across reads: same events, same sequences.
	first, err := s.ReadEvidenceEvents(evidenceKeyA(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.ReadEvidenceEvents(evidenceKeyA(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("evidence rows changed between identical reads")
	}
}

// TestEvidenceSchemaRevision5ShapeGateWording: rev-4 projections (no
// onnode_sessions table) refuse naming the missing rev-5 table; rev-5 opens
// clean.
func TestEvidenceSchemaRevision5ShapeGateWording(t *testing.T) {
	// Rev-4 canonical shape: schema truncated at the rev-5 marker.
	idx := strings.Index(schemaSQL, "-- \u00a75 on-node session state (schema rev 5)")
	if idx <= 0 {
		t.Fatal("rev-5 marker not found")
	}
	path, l := buildShapeFixture(t, schemaSQL[:idx], "4")
	got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if got != nil {
		got.Close()
	}
	if !errors.Is(err, ErrSchemaMigrationRequired) {
		t.Fatalf("rev-4-shape open = %v, want ErrSchemaMigrationRequired", err)
	}
	if !strings.Contains(err.Error(), "missing revision-5 tables: onnode_sessions") {
		t.Fatalf("message %q does not name the missing rev-5 table", err)
	}
	if strings.Contains(err.Error(), "revision-3 tables") || strings.Contains(err.Error(), "revision-4 tables") {
		t.Fatalf("message %q wrongly claims rev-3/4 tables missing (they are present)", err)
	}
	if h, _ := l.Head(t.Context()); h.Sequence != 1 {
		t.Fatalf("refused rev-4 open advanced the journal to %d", h.Sequence)
	}
	// Rev-5 opens clean with the current revision recorded.
	l2 := transitionlog.NewMemory()
	startJournalTerm(t, l2, 1)
	s, _ := openJournalAt(t, l2, 1, true, nil)
	if rev, err := s.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("rev-5 open revision = %d %v, want %d", rev, err, CurrentSchemaRevision)
	}
}
