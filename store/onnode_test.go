package store

// On-node session seams tests (schema rev 5): event enumeration ordering and
// paging, journaled session-state transitions, boot scan over prior-handle
// ONNODE rows, full-row lease reads, and the shape gate for rev-4 DBs.

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/phenomenon0/fabric/transitionlog"
)

func onnodePayload(sessionID string) string {
	return `{"session_id":"` + sessionID + `","job_id":"t","source_node":"n","source_entity":"cam-1",` +
		`"source_generation":"g1","expires_at_ms":1800060000000,"ops":["consume"],"bindings":[]}`
}

func TestEventsByTypeOrderingAndPaging(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	now := richNow
	taskA, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("a"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, s, now, taskA)
	epoch := currentEpoch(t, s, taskA)
	appendRun := func(id, typ, payload, key string) {
		t.Helper()
		if err := s.AppendRunEvent(now, id, epoch, "host-a.b1", typ, payload, key); err != nil {
			t.Fatal(err)
		}
	}
	appendRun(taskA, OnNodeManifestEvent, onnodePayload("sess-a"), "onnode:m:a1")
	appendRun(taskA, "PROGRESS", `{"p":1}`, "p:1")
	appendRun(taskA, OnNodeTeardownEvent, `{"session_id":"sess-a"}`, "onnode:t:a1")
	taskB, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("b"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, s, now, taskB)
	epochB := currentEpoch(t, s, taskB)
	if err := s.AppendRunEvent(now, taskB, epochB, "host-a.b1", OnNodeManifestEvent, onnodePayload("sess-b"), "onnode:m:b1"); err != nil {
		t.Fatal(err)
	}
	// Per-task filtered read: ONNODE.* rows only, ascending seq, bounded.
	page, more, err := s.EventsByType(&taskA, "ONNODE.", nil, 1)
	if err != nil || !more || len(page) != 1 {
		t.Fatalf("per-task page = %v more=%v err=%v", page, more, err)
	}
	if page[0].Type != OnNodeManifestEvent || page[0].TaskID != taskA {
		t.Fatalf("first page row = %+v", page[0])
	}
	rest, more, err := s.EventsByType(&taskA, "ONNODE.", &EventCursor{TaskID: taskA, Seq: page[0].Seq}, 10)
	if err != nil || more || len(rest) != 1 || rest[0].Type != OnNodeTeardownEvent {
		t.Fatalf("second page = %v more=%v err=%v", rest, more, err)
	}
	if rest[0].Seq <= page[0].Seq {
		t.Fatalf("ordering violated: %d then %d", page[0].Seq, rest[0].Seq)
	}
	// Global boot scan filtered by prefix, ordered by (task_id, seq).
	all, more, err := s.EventsByType(nil, "ONNODE.", nil, 100)
	if err != nil || more {
		t.Fatalf("global scan err=%v more=%v", err, more)
	}
	if len(all) != 3 {
		t.Fatalf("global ONNODE rows = %d, want 3", len(all))
	}
	seenTask := map[string]bool{}
	var prev uint64
	for i, e := range all {
		if e.TaskID != taskA && e.TaskID != taskB {
			t.Fatalf("unexpected task %s", e.TaskID)
		}
		if e.TaskID != all[0].TaskID && i > 0 && all[i-1].TaskID == all[0].TaskID && seenTask[e.TaskID] {
			t.Fatalf("task ordering violated at %d", i)
		}
		if seenTask[e.TaskID] && e.Seq <= prev {
			t.Fatalf("seq not ascending within task %s", e.TaskID)
		}
		seenTask[e.TaskID] = true
		prev = e.Seq
	}
}

func TestOnNodeSessionStateTransitions(t *testing.T) {
	local := open(t)
	if err := local.RecordOnNodeSession(richNow, "task", "sess", OnNodeStateBound); !errors.Is(err, ErrOnNodeRequiresJournal) {
		t.Fatalf("local record = %v", err)
	}
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	rec := func(state string) error { return s.RecordOnNodeSession(richNow, "task-1", "sess-1", state) }
	if err := rec(OnNodeStateBound); err != nil {
		t.Fatal(err)
	}
	// torn-down is terminal.
	if err := rec(OnNodeStateRestored); err != nil {
		t.Fatal(err)
	}
	if err := rec(OnNodeStateTornDown); err != nil {
		t.Fatal(err)
	}
	if err := rec(OnNodeStateClosed); !errors.Is(err, ErrOnNodeSessionTransition) {
		t.Fatalf("restore after torn-down = %v, want transition refusal", err)
	}
	// A different session goes bound -> closed directly.
	if err := s.RecordOnNodeSession(richNow, "task-1", "sess-2", OnNodeStateBound); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordOnNodeSession(richNow, "task-1", "sess-2", OnNodeStateClosed); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordOnNodeSession(richNow, "task-1", "sess-2", OnNodeStateRestored); !errors.Is(err, ErrOnNodeSessionTransition) {
		t.Fatalf("restore after closed = %v", err)
	}
	// Unknown state and unsafe ids refused.
	if err := s.RecordOnNodeSession(richNow, "task-1", "sess-1", "half-open"); !errors.Is(err, ErrOnNodeSessionInvalid) {
		t.Fatalf("unknown state = %v", err)
	}
	if err := s.RecordOnNodeSession(richNow, "bad task", "sess", OnNodeStateBound); !errors.Is(err, ErrOnNodeSessionInvalid) {
		t.Fatalf("unsafe id = %v", err)
	}
	// Enumeration: filter + paging over (task_id, session_id).
	page, err := s.ListOnNodeSessions([]string{OnNodeStateTornDown}, nil, 10)
	if err != nil || len(page.Rows) != 1 || page.Rows[0].SessionID != "sess-1" {
		t.Fatalf("torn-down filter = %+v err %v", page.Rows, err)
	}
	all, err := s.ListOnNodeSessions(nil, nil, 10)
	if err != nil || len(all.Rows) != 2 {
		t.Fatalf("all rows = %+v err %v", all.Rows, err)
	}
	if all.Rows[0].SessionID != "sess-1" || all.Rows[1].SessionID != "sess-2" {
		t.Fatalf("ordering = %+v", all.Rows)
	}
}

// TestBootScanSeesManifestRowsWrittenByPriorHandle: a store handle closes after
// journaling ONNODE rows (bound/teardown/restore); a second handle over the
// same journal enumerates sessions by id/state without any registry.
func TestBootScanSeesManifestRowsWrittenByPriorHandle(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	now := richNow
	src, _ := openJournalAt(t, l, 1, true, nil)
	task, _, err := src.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("x"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, src, now, task)
	epoch := currentEpoch(t, src, task)
	appendRun := func(typ, payload, key string) {
		t.Helper()
		if err := src.AppendRunEvent(now, task, epoch, "host-a.b1", typ, payload, key); err != nil {
			t.Fatal(err)
		}
	}
	appendRun(OnNodeManifestEvent, onnodePayload("sess-bound"), "onnode:m:bound")
	appendRun(OnNodeTeardownEvent, `{"session_id":"sess-bound"}`, "onnode:t:bound")
	appendRun(OnNodeManifestEvent, onnodePayload("sess-restored"), "onnode:m:restored")
	appendRun(OnNodeRestoreEvent, `{"session_id":"sess-restored","state":"restored","missing_bindings":["b1"]}`, "onnode:r:restored")
	appendRun(OnNodeManifestEvent, onnodePayload("sess-live"), "onnode:m:live")
	if err := src.Close(); err != nil { // prior handle gone
		t.Fatal(err)
	}
	restarted, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fresh.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	rows, err := restarted.ScanOnNodeSessionsFromJournal(nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range rows {
		got[r.SessionID] = r.State
	}
	want := map[string]string{
		"sess-bound":    OnNodeStateTornDown, // teardown closes it: never listed as live
		"sess-restored": OnNodeStateRestored, // RESTORE note attaches to the bound session
		"sess-live":     OnNodeStateBound,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("boot scan = %v, want %v", got, want)
	}
	// State filter per the sched vocabulary.
	active, err := restarted.ScanOnNodeSessionsFromJournal([]string{OnNodeStateBound, OnNodeStateRestored})
	if err != nil || len(active) != 2 {
		t.Fatalf("active filter = %+v err %v", active, err)
	}
	for _, r := range active {
		if r.State == OnNodeStateTornDown {
			t.Fatalf("torn-down session leaked into active filter: %+v", r)
		}
	}
}

// TestLeaseFullRowReadSeam covers GetLease/ListLeases: holder/capability/entity
// are stored columns, so the read seam is row-based (no registry inference).
func TestLeaseFullRowReadSeam(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	mustIssueGrant(t, s, testGrant())
	lease := testLease("grant-1")
	lease.LeaseID = "lease-read"
	if err := s.IssueLease(authNow, lease); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetLease("lease-read")
	if err != nil {
		t.Fatal(err)
	}
	if got.HolderPrincipalID != "principal-a" || got.EntityID != "display-1" ||
		got.CapabilityID != "display.render" || got.State != LeaseActive ||
		got.AuthorityTerm != 5 || got.ResourceEpoch != 3 || len(got.GrantIDs) != 1 || got.GrantIDs[0] != "grant-1" {
		t.Fatalf("full lease row = %+v", got)
	}
	if _, err := s.GetLease("nope"); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("missing lease = %v", err)
	}
	active, more, err := s.ListLeases([]string{LeaseActive}, "", 10)
	if err != nil || more || len(active) != 1 || active[0].LeaseID != "lease-read" {
		t.Fatalf("active leases = %+v more=%v err=%v", active, more, err)
	}
	// Issue a second lease and verify ordering + state filter.
	lease2 := testLease("grant-1")
	lease2.LeaseID = "lease-b"
	lease2.EntityID = "display-2"
	lease2.CapabilityID = "display.render"
	if err := s.IssueLease(authNow, lease2); err != nil {
		t.Fatal(err)
	}
	if err := s.ReleaseLease(authNow, "lease-b"); err != nil {
		t.Fatal(err)
	}
	released, _, err := s.ListLeases([]string{LeaseReleased}, "", 10)
	if err != nil || len(released) != 1 || released[0].LeaseID != "lease-b" {
		t.Fatalf("released filter = %+v err %v", released, err)
	}
	all, _, err := s.ListLeases(nil, "", 10)
	if err != nil || len(all) != 2 || all[0].LeaseID != "lease-b" || all[1].LeaseID != "lease-read" {
		t.Fatalf("all leases ordered = %+v err %v", all, err)
	}
}

// TestOnNodeSessionRowsSurviveRecovery: journaled session rows + boot-derived
// scan are identical after fresh-DB replay and checkpoint recovery.
func TestOnNodeSessionRowsSurviveRecovery(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	if err := s.RecordOnNodeSession(richNow, "task-x", "sess-1", OnNodeStateBound); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordOnNodeSession(richNow, "task-x", "sess-1", OnNodeStateRestored); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertRows := func(t *testing.T, r *Store) {
		t.Helper()
		digest, err := r.StateDigest(t.Context())
		if err != nil || digest != wantDigest {
			t.Fatalf("digest %s vs %s err %v", digest, wantDigest, err)
		}
		rows, err := r.ListOnNodeSessions(nil, nil, 10)
		if err != nil || len(rows.Rows) != 1 || rows.Rows[0].SessionID != "sess-1" || rows.Rows[0].State != OnNodeStateRestored {
			t.Fatalf("recovered rows = %+v err %v", rows.Rows, err)
		}
	}
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	assertRows(t, full)
	if err := full.Close(); err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	reopened, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "reopen.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Build(t.Context(), reopened, l); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	rec, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "rec.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()
	assertRows(t, rec)
}
