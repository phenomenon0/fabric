package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/transitionlog"
)

// casSim simulates replicated artifact storage for artifact verification
// tests. It records every verification call and fails when a referenced
// address was never registered (or has since been lost).
type casSim struct {
	have  map[string]bool
	calls int
}

func newCAS() *casSim { return &casSim{have: map[string]bool{}} }

func (c *casSim) add(refs ...string) {
	for _, r := range refs {
		c.have[r] = true
	}
}

func (c *casSim) verify(_ context.Context, refs []string) error {
	c.calls++
	for _, r := range refs {
		if !c.have[r] {
			return errors.New("artifact missing: " + r)
		}
	}
	return nil
}

// newCkEngine builds one engine over a fresh temp directory.
func newCkEngine(t *testing.T, maxPartBytes int, verify func(context.Context, []string) error) *CheckpointEngine {
	t.Helper()
	opts := CheckpointOptions{MaxPartBytes: maxPartBytes, VerifyArtifacts: verify}
	e, err := NewCheckpointEngine(filepath.Join(t.TempDir(), "checkpoints"), opts)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func openJournalAt(t *testing.T, l transitionlog.Log, term uint64, importGenesis bool, verify func(context.Context, []string) error) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "store.db")
	s, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: term, Import: importGenesis, VerifyArtifacts: verify})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, path
}

// richIDs names the tasks a populateRich run creates.
type richIDs struct {
	done, parent, child, runner string
}

var richNow = time.Unix(1800000000, 123000000)

// populateRich drives one journal-backed store through a rich, recoverable
// state: a worker, a succeeded task with request/result artifact references, a
// parent/child dependency, a vault secret, a runner whose MANIFEST run event
// references an artifact, and the tape retention guard + export cursor. Every
// artifact address is registered in cas before the write that references it.
// The store must have been opened with cas.verify as its artifact verifier.
func populateRich(t *testing.T, s *Store, cas *casSim) richIDs {
	t.Helper()
	now := richNow
	if err := s.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: "host-a.b1", Node: "host-a", BootId: "b1",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 8000}},
	}); err != nil {
		t.Fatal(err)
	}
	doneRef := object.Address([]byte("request-bytes-done"))
	resRef := object.Address([]byte("result-bytes-done"))
	cas.add(doneRef, resRef)
	done, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", Request: []byte("req"),
		RequestRef: doneRef, RequestFP: []byte("request"), RequestType: "request",
		ReplyFP: []byte("reply"), ReplyType: "reply", ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Admit(now, done); err != nil {
		t.Fatal(err)
	}
	epoch, err := s.Lease(now, done, "host-a.b1", now.Add(time.Minute), map[string]int64{"cpu_milli": 500})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(now, done, epoch, "host-a.b1"); err != nil {
		t.Fatal(err)
	}
	if err = s.Progress(now, done, epoch, "host-a.b1", `{"step":1}`); err != nil {
		t.Fatal(err)
	}
	if err = s.Commit(now, done, epoch, "host-a.b1", []byte("result"), resRef, nil); err != nil {
		t.Fatal(err)
	}

	parent, _, err := s.Submit(now.Add(time.Second), Submission{Queue: "agents", Capability: "agent.run",
		RequestFP: []byte("parent-fp"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply",
		ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	child, _, err := s.Submit(now.Add(2*time.Second), Submission{Queue: "agents", Capability: "agent.run",
		RequestFP: []byte("child-fp"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply",
		ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	parentEpoch := leaseAdmitRun(t, s, now.Add(3*time.Second), parent)
	childEpoch := leaseAdmitRun(t, s, now.Add(4*time.Second), child)
	if _, err = s.BindDependency(now.Add(5*time.Second), Dependency{ParentID: parent, Semantic: "turn",
		ChildID: child, Capability: "agent.run", Digest: "stable-dep-digest", AttrsJSON: `{"k":"v"}`}); err != nil {
		t.Fatal(err)
	}
	if err = s.SuspendDependency(now.Add(6*time.Second), parent, parentEpoch, "host-a.b1", child); err != nil {
		t.Fatal(err)
	}
	if err = s.Commit(now.Add(7*time.Second), child, childEpoch, "host-a.b1", []byte("child-result"), "", nil); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveSecret(now.Add(8*time.Second), parent, "opaque", []byte{0, 255, 1, 2}, "test-wrap"); err != nil {
		t.Fatal(err)
	}

	manifestRef := object.Address([]byte("manifest-bytes-runner"))
	cas.add(manifestRef)
	runner, _, err := s.Submit(now.Add(9*time.Second), Submission{Queue: "batch", Capability: "probe.echo",
		RequestFP: []byte("runner-fp"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	runnerEpoch := leaseAdmitRun(t, s, now.Add(10*time.Second), runner)
	payload := `{"manifest":{"files":{"input.bin":{"addr":"` + manifestRef + `"}}}}`
	if err = s.AppendRunEvent(now.Add(11*time.Second), runner, runnerEpoch, "host-a.b1", "MANIFEST", payload, "manifest:1"); err != nil {
		t.Fatal(err)
	}
	if err = s.Commit(now.Add(12*time.Second), runner, runnerEpoch, "host-a.b1", []byte("runner-result"), "", nil); err != nil {
		t.Fatal(err)
	}

	if err := s.EnableTapeRetention(); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveTapeCursor(ExportCursor{FinalizedMS: now.Add(13 * time.Second).UnixMilli(), TaskID: done}); err != nil {
		t.Fatal(err)
	}
	return richIDs{done: done, parent: parent, child: child, runner: runner}
}

func leaseAdmitRun(t *testing.T, s *Store, now time.Time, id string) uint64 {
	t.Helper()
	if _, err := s.Admit(now, id); err != nil {
		t.Fatal(err)
	}
	epoch, err := s.Lease(now, id, "host-a.b1", now.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(now, id, epoch, "host-a.b1"); err != nil {
		t.Fatal(err)
	}
	return epoch
}

func currentEpoch(t *testing.T, s *Store, id string) uint64 {
	t.Helper()
	task, err := s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return task.LeaseEpoch
}

// assertSameState compares two stores structurally — task rows, event
// journals, secrets, dependencies, tape state, artifact references and the
// full-row StateDigest — never just row counts.
func assertSameState(t *testing.T, want, got *Store, ids richIDs) {
	t.Helper()
	wantDigest, err := want.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	gotDigest, err := got.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if wantDigest != gotDigest {
		t.Fatalf("state digest differs across recovery\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	for _, id := range []string{ids.done, ids.parent, ids.child, ids.runner} {
		w, err := want.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		g, err := got.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(w, g) {
			t.Fatalf("task %s changed across recovery\nwant=%+v\ngot =%+v", id, w, g)
		}
		wantEvents, err := want.Events(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		gotEvents, err := got.Events(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(wantEvents, gotEvents) {
			t.Fatalf("task %s event journal changed across recovery", id)
		}
	}
	d, found, err := want.LookupDependency(ids.parent, "turn")
	if err != nil {
		t.Fatal(err)
	}
	gd, gfound, err := got.LookupDependency(ids.parent, "turn")
	if err != nil {
		t.Fatal(err)
	}
	if !found || !gfound || !reflect.DeepEqual(d, gd) {
		t.Fatalf("dependency changed across recovery: want=%+v/%v got=%+v/%v", d, found, gd, gfound)
	}
	wantSecrets, err := want.LoadSecrets(ids.parent)
	if err != nil {
		t.Fatal(err)
	}
	gotSecrets, err := got.LoadSecrets(ids.parent)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(wantSecrets, gotSecrets) {
		t.Fatalf("secrets changed across recovery")
	}
	wantCursor, err := want.TapeCursor()
	if err != nil {
		t.Fatal(err)
	}
	gotCursor, err := got.TapeCursor()
	if err != nil {
		t.Fatal(err)
	}
	if wantCursor != gotCursor {
		t.Fatalf("export cursor changed across recovery: %+v vs %+v", wantCursor, gotCursor)
	}
	wantWorkers, err := want.Workers()
	if err != nil {
		t.Fatal(err)
	}
	gotWorkers, err := got.Workers()
	if err != nil {
		t.Fatal(err)
	}
	if len(wantWorkers) != len(gotWorkers) || (len(wantWorkers) > 0 && wantWorkers[0].ID != gotWorkers[0].ID) {
		t.Fatalf("workers changed across recovery: %d vs %d", len(wantWorkers), len(gotWorkers))
	}
	wantRefs := artifactRefs(t, want)
	gotRefs := artifactRefs(t, got)
	if !reflect.DeepEqual(wantRefs, gotRefs) {
		t.Fatalf("artifact references changed across recovery\nwant=%v\ngot =%v", wantRefs, gotRefs)
	}
}

// artifactRefs collects every artifact address referenced by task rows and
// MANIFEST run events, so recovery comparison checks the referenced artifact
// hashes — not just whether rows came back.
func artifactRefs(t *testing.T, s *Store) []string {
	t.Helper()
	set := map[string]bool{}
	rows, err := s.r.Query(`SELECT COALESCE(request_ref,''), COALESCE(result_ref,'') FROM tasks`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var req, res string
		if err := rows.Scan(&req, &res); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		for _, ref := range []string{req, res} {
			if ref != "" {
				set[ref] = true
			}
		}
	}
	rows.Close()
	evRows, err := s.r.Query(`SELECT COALESCE(payload_json,'') FROM task_events WHERE type='MANIFEST'`)
	if err != nil {
		t.Fatal(err)
	}
	for evRows.Next() {
		var payload string
		if err := evRows.Scan(&payload); err != nil {
			evRows.Close()
			t.Fatal(err)
		}
		var parsed struct {
			Manifest struct {
				Files map[string]struct {
					Addr string `json:"addr"`
				} `json:"files"`
			} `json:"manifest"`
		}
		if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
			evRows.Close()
			t.Fatal(err)
		}
		for _, f := range parsed.Manifest.Files {
			if f.Addr != "" {
				set[f.Addr] = true
			}
		}
	}
	if err := evRows.Err(); err != nil {
		evRows.Close()
		t.Fatal(err)
	}
	evRows.Close()
	refs := make([]string, 0, len(set))
	for ref := range set {
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	return refs
}

func TestCheckpointSchemaFingerprintMatchesCanonical(t *testing.T) {
	canonical, err := canonicalJournalSchema()
	if err != nil {
		t.Fatal(err)
	}
	got, err := ckSchemaFingerprint(t.Context(), schemaTestDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if got != canonical {
		t.Fatalf("checkpoint schema fingerprint %s != canonical %s", got, canonical)
	}
}

func TestBuildCheckpointTiesManifestToJournal(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s, cas)
	e := newCkEngine(t, 0, nil)
	m, err := e.Build(t.Context(), s, l)
	if err != nil {
		t.Fatal(err)
	}
	head, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if m.Format != CheckpointFormatVersion || m.AppliedSeq != head.Sequence || m.Term != 1 {
		t.Fatalf("manifest not tied to journal head: %+v head=%+v", m, head)
	}
	first, err := journalFirst(t.Context(), l)
	if err != nil {
		t.Fatal(err)
	}
	if m.JournalID != first {
		t.Fatalf("manifest journal id %s != first record digest %s", m.JournalID, first)
	}
	canonical, err := canonicalJournalSchema()
	if err != nil {
		t.Fatal(err)
	}
	if m.SchemaHash != canonical {
		t.Fatalf("manifest schema hash %s != canonical %s", m.SchemaHash, canonical)
	}
	if m.ContentHash == "" || len(m.Parts) == 0 {
		t.Fatalf("manifest missing content: %+v", m)
	}
	list, err := e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].AppliedSeq != m.AppliedSeq {
		t.Fatalf("engine list = %+v, want the single committed checkpoint", list)
	}
}

func TestBuildRequiresJournalBackedProjection(t *testing.T) {
	s := open(t)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s, transitionlog.NewMemory()); !errors.Is(err, ErrNotJournalProjection) {
		t.Fatalf("local store checkpoint = %v, want ErrNotJournalProjection", err)
	}
}

// TestRecoverCheckpointPlusJournalSuffixMatchesFullReplay is the centerpiece
// recovery proof: a verified checkpoint captured on the lost host, a takeover
// with further committed work in a new term, and recovery onto a fresh
// database that replays the journal suffix. Recovered rows, dependencies,
// artifact references and the full-row digest must equal a full replay.
func TestRecoverCheckpointPlusJournalSuffixMatchesFullReplay(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l, 1, true, cas.verify)
	ids := populateRich(t, s0, cas)
	e := newCkEngine(t, 0, cas.verify)
	m0, err := e.Build(t.Context(), s0, l)
	if err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil { // the original host with this projection is lost
		t.Fatal(err)
	}
	// Takeover: a new term barrier, then further committed work.
	startJournalTerm(t, l, 2)
	s1, _ := openJournalAt(t, l, 2, false, cas.verify)
	now := richNow.Add(time.Hour)
	newRef := object.Address([]byte("suffix-artifact"))
	cas.add(newRef)
	id, _, err := s1.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestRef: newRef,
		RequestFP: []byte("suffix"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	leaseAdmitRun(t, s1, now.Add(time.Second), id)
	if err := s1.Commit(now.Add(2*time.Second), id, currentEpoch(t, s1, id), "host-a.b1", []byte("suffix-result"), newRef, nil); err != nil {
		t.Fatal(err)
	}
	if err := s1.SaveTapeCursor(ExportCursor{FinalizedMS: now.Add(3 * time.Second).UnixMilli(), TaskID: id}); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := s1.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	head, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	beforeCalls := cas.calls
	target := filepath.Join(t.TempDir(), "recovered.db")
	s2, err := e.RecoverToStore(t.Context(), target, JournalConfig{Log: l, Term: 2, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if cas.calls <= beforeCalls {
		t.Fatal("recovery never re-verified checkpoint or suffix artifacts")
	}
	applied, err := s2.Durability()
	if err != nil {
		t.Fatal(err)
	}
	if applied.AppliedSequence != head.Sequence {
		t.Fatalf("recovered applied %d, want journal head %d (checkpoint %d + suffix)", applied.AppliedSequence, head.Sequence, m0.AppliedSeq)
	}
	gotDigest, err := s2.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("checkpoint+suffix recovery diverged from full replay\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	// Structural comparison against an independent full replay.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 2, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	assertSameState(t, full, s2, ids)
	// A second open of the recovered projection is stable.
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3, err := OpenJournal(t.Context(), target, JournalConfig{Log: l, Term: 2, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	again, err := s3.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if again != wantDigest {
		t.Fatalf("recovered projection changed across restart")
	}
}

// TestCorruptNewestCheckpointFallsBackToRetainedCheckpoint corrupts the newest
// retained checkpoint and proves recovery falls back to the older verified one
// and replays the full suffix — committed work is never silently skipped.
func TestCorruptNewestCheckpointFallsBackToRetainedCheckpoint(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l, 1, true, cas.verify)
	ids := populateRich(t, s0, cas)
	e := newCkEngine(t, 0, nil)
	m1, err := e.Build(t.Context(), s0, l)
	if err != nil {
		t.Fatal(err)
	}
	// More committed work, then a second, newer checkpoint.
	if _, _, err := s0.Submit(richNow.Add(2*time.Hour), Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("more"), Idempotent: true}); err != nil {
		t.Fatal(err)
	}
	m2, err := e.Build(t.Context(), s0, l)
	if err != nil {
		t.Fatal(err)
	}
	if m2.AppliedSeq <= m1.AppliedSeq {
		t.Fatalf("second checkpoint %d not newer than first %d", m2.AppliedSeq, m1.AppliedSeq)
	}
	wantDigest, err := s0.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	// Corrupt the newest checkpoint's part file (bit rot).
	cands, err := e.committed()
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 2 || cands[0].m.AppliedSeq != m2.AppliedSeq {
		t.Fatalf("candidates = %+v", cands)
	}
	partPath := filepath.Join(cands[0].dir, cands[0].m.Parts[0].Name)
	data, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(partPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	// Recovery must skip the corrupt newest checkpoint and fall back to m1,
	// then replay the suffix to the journal head.
	target := filepath.Join(t.TempDir(), "recovered.db")
	used, err := e.Recover(t.Context(), l, target)
	if err != nil {
		t.Fatal(err)
	}
	if used.AppliedSeq != m1.AppliedSeq {
		t.Fatalf("recovery used checkpoint %d, want fallback %d", used.AppliedSeq, m1.AppliedSeq)
	}
	recovered, err := OpenJournal(t.Context(), target, JournalConfig{Log: l, Term: 1, VerifyArtifacts: cas.verify})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	gotDigest, err := recovered.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("fallback recovery diverged from the reference state\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	for _, id := range []string{ids.done, ids.parent, ids.child, ids.runner} {
		if _, err := recovered.Get(id); err != nil {
			t.Fatalf("task %s missing after fallback recovery: %v", id, err)
		}
	}
}

func TestCorruptOnlyCheckpointFailsClosedWithoutTarget(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s0, cas)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s0, l); err != nil {
		t.Fatal(err)
	}
	cands, err := e.committed()
	if err != nil {
		t.Fatal(err)
	}
	partPath := filepath.Join(cands[0].dir, cands[0].m.Parts[0].Name)
	data, _ := os.ReadFile(partPath)
	for i := range data {
		data[i] ^= 0xff
	}
	if err := os.WriteFile(partPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "never.db")
	if _, err := e.Recover(t.Context(), l, target); !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("recovery from corrupt-only checkpoint = %v, want ErrCheckpointCorrupt", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fail-closed recovery left a target database behind")
	}
}

// TestInterruptedCheckpointWriteIsNotCommitted verifies a build that crashed
// before committing its manifest is invisible to recovery and is cleaned by
// Trim once a usable checkpoint remains.
func TestInterruptedCheckpointWriteIsNotCommitted(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s0, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s0, l); err != nil {
		t.Fatal(err)
	}
	// A crashed compaction: parts on disk, no committed manifest; and a torn
	// manifest (a crash while the manifest was still being written).
	interrupted := filepath.Join(e.dir, "checkpoint-deadbeef")
	if err := os.MkdirAll(interrupted, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(interrupted, "part-000001.json"), []byte("[{\"table\":\"tasks\"}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	torn := filepath.Join(e.dir, "checkpoint-cafebabe")
	if err := os.MkdirAll(torn, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(torn, "manifest.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	list, err := e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("interrupted checkpoints counted as committed: %d", len(list))
	}
	if _, err := e.Recover(t.Context(), l, filepath.Join(t.TempDir(), "rec.db")); err != nil {
		t.Fatal(err)
	}
	removed, err := e.Trim(t.Context(), l, 1)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 2 {
		t.Fatalf("Trim removed %d interrupted dirs, want 2", removed)
	}
	list, err = e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("Trim removed the only usable checkpoint: %d remain", len(list))
	}
}

func TestRecoverRefusesExistingOrUntrackedTarget(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s0, cas)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s0, l); err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	// An existing database — even an empty one — is never overwritten.
	blocker := filepath.Join(t.TempDir(), "existing.db")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Recover(t.Context(), l, blocker); !errors.Is(err, ErrCheckpointTargetExists) {
		t.Fatalf("recovery over existing target = %v, want ErrCheckpointTargetExists", err)
	}
}

// TestRecoverWrongJournalFailsClosed proves a checkpoint from one journal is
// refused against a different authoritative journal and leaves no target.
func TestRecoverWrongJournalFailsClosed(t *testing.T) {
	l1 := transitionlog.NewMemory()
	startJournalTerm(t, l1, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l1, 1, true, cas.verify)
	populateRich(t, s0, cas)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s0, l1); err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := transitionlog.NewMemory()
	startJournalTerm(t, l2, 3)
	target := filepath.Join(t.TempDir(), "wrong.db")
	if _, err := e.Recover(t.Context(), l2, target); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatalf("wrong-journal recovery = %v, want ErrCheckpointConflict", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("wrong-journal recovery left a target database behind")
	}
}

// truncLog caps the visible journal head/entries to simulate a journal whose
// retained prefix ends before the checkpoint — recovery must fail closed.
type truncLog struct {
	transitionlog.Log
	cut uint64
}

func (l truncLog) Head(ctx context.Context) (transitionlog.Head, error) {
	h, err := l.Log.Head(ctx)
	if err != nil {
		return h, err
	}
	if h.Sequence > l.cut {
		h.Sequence = l.cut
	}
	return h, nil
}

func (l truncLog) Read(ctx context.Context, from uint64, limit int) ([]transitionlog.Entry, error) {
	entries, err := l.Log.Read(ctx, from, limit)
	out := entries[:0]
	for _, e := range entries {
		if e.Receipt.Sequence <= l.cut {
			out = append(out, e)
		}
	}
	return out, err
}

func TestRecoverCheckpointAheadOfJournalFailsClosed(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	cas := newCAS()
	s0, _ := openJournalAt(t, l, 1, true, cas.verify)
	populateRich(t, s0, cas)
	e := newCkEngine(t, 0, nil)
	m, err := e.Build(t.Context(), s0, l)
	if err != nil {
		t.Fatal(err)
	}
	head, _ := l.Head(t.Context())
	if m.AppliedSeq != head.Sequence {
		t.Fatalf("checkpoint seq %d, head %d", m.AppliedSeq, head.Sequence)
	}
	target := filepath.Join(t.TempDir(), "ahead.db")
	if _, err := e.Recover(t.Context(), truncLog{Log: l, cut: m.AppliedSeq - 1}, target); !errors.Is(err, ErrCheckpointAhead) {
		t.Fatalf("checkpoint-ahead recovery = %v, want ErrCheckpointAhead", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ahead recovery left a target database behind")
	}
}

func TestTrimKeepsRetainedGenerationsAndNeverDeletesLastUsable(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s0, _ := openJournalAt(t, l, 1, true, nil)
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), s0, l); err != nil {
		t.Fatal(err)
	}
	now := richNow
	for i := 0; i < 2; i++ {
		if _, _, err := s0.Submit(now.Add(time.Duration(i)*time.Second), Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("more"), Idempotent: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Build(t.Context(), s0, l); err != nil {
			t.Fatal(err)
		}
	}
	list, err := e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 3 {
		t.Fatalf("want 3 checkpoints, have %d", len(list))
	}
	removed, err := e.Trim(t.Context(), l, 2)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("Trim(2) removed %d, want the single oldest", removed)
	}
	list, err = e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].AppliedSeq <= list[1].AppliedSeq {
		t.Fatalf("Trim kept wrong generations")
	}
	if removed, err = e.Trim(t.Context(), l, 1); err != nil {
		t.Fatal(err)
	} else if removed != 1 {
		t.Fatalf("Trim(1) removed %d, want 1", removed)
	}
	if removed, err = e.Trim(t.Context(), l, 5); err != nil {
		t.Fatal(err)
	} else if removed != 0 {
		t.Fatalf("Trim over generous keep removed %d", removed)
	}
	// Corrupt the only remaining checkpoint: Trim must refuse to delete it so
	// an operator can still inspect it.
	cands, _ := e.committed()
	partPath := filepath.Join(cands[0].dir, cands[0].m.Parts[0].Name)
	data, _ := os.ReadFile(partPath)
	data[len(data)/2] ^= 0xff
	_ = os.WriteFile(partPath, data, 0o600)
	if _, err := e.Trim(t.Context(), l, 1); !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("Trim on corrupt-only checkpoint = %v, want ErrCheckpointCorrupt", err)
	}
	list, err = e.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("Trim deleted the last retained checkpoint")
	}
}

// --- staged genesis import ---

// localLedger returns a plain local-mode store with committed state that an
// operator wants to stage as genesis for an empty journal.
func localLedger(t *testing.T, cas *casSim) *Store {
	t.Helper()
	s := open(t)
	now := richNow
	ref := object.Address([]byte("import-artifact"))
	cas.add(ref)
	id, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestRef: ref,
		RequestFP: []byte("import-fp"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply",
		ContractFP: []byte("contract"), Idempotent: true, IdempotencyKey: "import-key-1"})
	if err != nil {
		t.Fatal(err)
	}
	mustAdmit(t, s, id)
	epoch, err := s.Lease(now, id, "host-a.b1", now.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(now, id, epoch, "host-a.b1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(now, id, epoch, "host-a.b1", []byte("done"), ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSecret(now, id, "import-secret", []byte{9, 8, 7}, "wrap"); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStagedImportPartialUploadIsNeverCommitted(t *testing.T) {
	cas := newCAS()
	src := localLedger(t, cas)
	// Small parts force more than one part file.
	e := newCkEngine(t, 64, nil)
	stage, m, err := e.StageImport(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Parts) < 2 {
		t.Skipf("fixture produced only %d parts; the deletion scenario needs 2+", len(m.Parts))
	}
	stageDir := filepath.Join(e.dir, importsDirName, stage)
	if err := os.Remove(filepath.Join(stageDir, m.Parts[0].Name)); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "imported.db")
	if _, err := e.FinalizeImport(t.Context(), stage, target); !errors.Is(err, ErrImportIncomplete) {
		t.Fatalf("partial import finalized: %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial import committed a database")
	}
	// A corrupt (not missing) part also fails closed.
	stage2, _, err := e.StageImport(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	stageDir2 := filepath.Join(e.dir, importsDirName, stage2)
	part, err := os.ReadFile(filepath.Join(stageDir2, "part-000001.json"))
	if err != nil {
		t.Fatal(err)
	}
	part[1] ^= 0xff
	if err := os.WriteFile(filepath.Join(stageDir2, "part-000001.json"), part, 0o600); err != nil {
		t.Fatal(err)
	}
	target2 := filepath.Join(t.TempDir(), "imported2.db")
	if _, err := e.FinalizeImport(t.Context(), stage2, target2); !errors.Is(err, ErrCheckpointCorrupt) {
		t.Fatalf("corrupt-part import = %v, want ErrCheckpointCorrupt", err)
	}
	if _, err := os.Stat(target2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt import committed a database")
	}
}

func TestStagedImportCompleteUploadCommitsUsableLedger(t *testing.T) {
	cas := newCAS()
	src := localLedger(t, cas)
	wantDigest, err := src.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e := newCkEngine(t, 0, nil)
	stage, m, err := e.StageImport(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Parts) == 0 {
		t.Fatal("staged import has no parts")
	}
	target := filepath.Join(t.TempDir(), "imported.db")
	manifest, err := e.FinalizeImport(t.Context(), stage, target)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.RowCounts["tasks"] == 0 {
		t.Fatalf("import manifest row counts missing tasks: %+v", manifest.RowCounts)
	}
	// The materialized image is a plain local ledger with identical content.
	got, err := Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	gotDigest, err := got.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest {
		t.Fatalf("imported ledger diverged from staged source\nwant=%s\ngot =%s", wantDigest, gotDigest)
	}
	var foundID string
	if err := got.r.QueryRow(`SELECT task_id FROM tasks WHERE queue_id='batch' AND idempotency_key='import-key-1'`).Scan(&foundID); err != nil || foundID == "" {
		t.Fatalf("imported ledger lost idempotency mapping: %q %v", foundID, err)
	}
	// A committed import never overwrites an existing database.
	if _, err := e.FinalizeImport(t.Context(), stage, target); !errors.Is(err, ErrCheckpointTargetExists) {
		t.Fatalf("re-finalizing over existing target = %v, want ErrCheckpointTargetExists", err)
	}
}
