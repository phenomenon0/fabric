package main

// recovery_e2e_test.go proves the durable-agent recovery path at the fabricd
// boundary (grand-plan §5 Phase 2 test obligations), locally and
// deterministically:
//
//   - a real acknowledged call survives a coordinator restart with no duplicate
//     work (the live serve() + HTTP control surface + bus worker path);
//   - fault windows between journal append and acknowledgment / local SQLite
//     commit reconcile by stable command identity on restart and never
//     duplicate or resurrect stale epochs (the protected-store seam serve()
//     itself drives — see app.go OpenProtectedStore);
//   - recovery onto a fresh database replays the journal and reproduces rows,
//     events and artifact hashes;
//   - wrong journal, schema corruption and missing artifacts fail closed with
//     a clear error;
//   - a stale writer (older term) is fenced.
//
// Every scenario runs against a real three-replica NATS cluster with file
// storage and SyncAlways (lifecycleCluster), in temporary directories, inside
// one process and one host — the same boundary journal_lifecycle_test.go
// already uses. This is local single-host proof only; independent-host
// durability remains Phase 10 (docs/evidence/phase2/e2e/README.md).

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	_ "modernc.org/sqlite"

	fabric "github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// ---------------------------------------------------------------------------
// Scenario 1 — acknowledged durable-agent work survives a fabricd restart.
//
// A real worker provides a capability on the coordinator's bus; the test
// submits through fabricd's authenticated HTTP control surface (the same
// boundary an operator's client uses), waits for the acknowledged completion,
// stops the coordinator, restarts it against the same data dir and journal,
// and re-issues the identical idempotent call. The durable task identity must
// come back unchanged, the handler must not run twice, and the projection
// rows/journal receipts must match what a crash-free run produced.
// ---------------------------------------------------------------------------

func TestE2EAcknowledgedDurableAgentWorkSurvivesFabricdRestart(t *testing.T) {
	urls := lifecycleCluster(t)
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	httpAddr := "127.0.0.1:" + strconv.Itoa(freePort(t))
	tokenPath := filepath.Join(dir, "http.token")

	cfg := config{
		cell: "home", db: db, natsURL: urls,
		journal: true, journalSync: true, journalProvision: true, journalImport: true,
		renew: 200 * time.Millisecond, httpAddr: httpAddr,
	}

	// A capability worker on the same bus, standing in for agentd/fabric-worker.
	var calls atomic.Int64
	wctx, wcancel := context.WithCancel(t.Context())
	defer wcancel()
	wb, err := natsbus.Open(wctx, natsbus.Config{Cell: "home", URL: urls})
	if err != nil {
		t.Fatal(err)
	}
	defer wb.Close()
	worker, err := fabric.Open(wctx, fabric.Config{
		Node: "e2e-recovery-worker", Cell: "home", Bus: wb,
		Resources: fabric.Resources{"cpu_milli": 4000},
		Objects:   filepath.Join(dir, "worker-cas"), MaxConcurrency: 1, Log: quiet(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	if err := fabric.Provide(worker, fabric.Capability{Name: "e2e.recover", Idempotent: true},
		func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
			calls.Add(1)
			return &fabricv0.Envelope{Id: in.GetId()}, nil
		}); err != nil {
		t.Fatal(err)
	}

	stop := startFabricd(t, cfg) // first boot: import the empty ledger as genesis
	hc := &http.Client{Timeout: 90 * time.Second}
	base := "http://" + httpAddr

	// The coordinator has to ingest the worker advert before /call can resolve
	// the capability; poll the read-only surface until e2e.recover exists.
	waitCapability(t, hc, base, tokenPath, "e2e.recover")

	body := `{"capability":"e2e.recover","request":{"id":"alpha"},"idempotency_key":"recover/e2e/step-1"}`
	tid, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK {
		t.Fatalf("first /call status=%d body=%s", status, resp)
	}
	if tid == "" {
		t.Fatalf("first /call returned no durable task id: %s", resp)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times for the first acknowledged call, want 1", got)
	}
	// Idempotent repeat while the coordinator runs must not double the work.
	same, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK || same != tid {
		t.Fatalf("idempotent repeat = %q (%d) want %q (200); body=%s", same, status, tid, resp)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times after an idempotent repeat, want 1", got)
	}

	before := e2eProjectionSnapshot(t, db, tid) // rows, events, journal position
	stop()                                      // clean stop: Release the lease, close the store

	// Restart onto the same protected projection and journal.
	cfg.journalImport, cfg.journalProvision = false, false
	stop = startFabricd(t, cfg)
	// The worker outlived the coordinator: it kept heartbeating into the KV,
	// so the restarted coordinator re-ingests it (a fresh process must not
	// inherit the pre-restart worker rows as live). Wait until the capability
	// is resolvable again before issuing the idempotent call.
	waitCapability(t, hc, base, tokenPath, "e2e.recover")

	// Same idempotency key after restart: stable command identity must return
	// the original durable task and must not have re-run the handler.
	again, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK || again != tid {
		t.Fatalf("post-restart idempotent call = %q (%d) want %q (200); body=%s", again, status, tid, resp)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times total across a coordinator restart, want 1 (no duplicate work)", got)
	}
	after := e2eProjectionSnapshot(t, db, tid)
	if after.taskJSON != before.taskJSON {
		t.Fatalf("task row changed across restart:\nbefore %s\nafter  %s", before.taskJSON, after.taskJSON)
	}
	if after.eventsJSON != before.eventsJSON {
		t.Fatalf("task events changed across restart:\nbefore %s\nafter  %s", before.eventsJSON, after.eventsJSON)
	}
	if after.durability.JournalIdentity != before.durability.JournalIdentity {
		t.Fatalf("journal identity changed across restart: %q -> %q",
			before.durability.JournalIdentity, after.durability.JournalIdentity)
	}
	if after.durability.AppliedSequence < before.durability.AppliedSequence {
		t.Fatalf("applied sequence regressed across restart: %d -> %d",
			before.durability.AppliedSequence, after.durability.AppliedSequence)
	}
	if after.durability.Mode != "journal" || after.durability.WriteStopped {
		t.Fatalf("post-restart durability = %+v, want a live journal projection", after.durability)
	}
	stop()
}

// ---------------------------------------------------------------------------
// Scenario 2/5 — fault windows around journal append and acknowledgment, plus
// stale-writer fencing.
//
// These windows sit inside store's synchronous commit path (journal append →
// receipt check → projection save → SQLite commit), so a running fabricd
// cannot be crashed at exactly that instruction. The tests therefore drive the
// same protected-store wiring serve() uses (app.go OpenProtectedStore) against
// the same NATS journal, with a JournalFault log decorator opening each window
// at the append/acknowledgment boundary — the seam is labeled in the evidence.
// ---------------------------------------------------------------------------

func TestE2EProtectedFaultWindowsReconcileByCommandIdentityAndFenceStaleWriters(t *testing.T) {
	urls := lifecycleCluster(t)
	ctx := t.Context()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	busLog, err := b.OpenTransitionLog(ctx, transitionlog.Config{
		Stream: "FABRIC_JOURNAL_home", SubjectPrefix: "fabric.home.journal",
		Provision: true, SyncAlwaysAttested: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	base := time.Now().Add(-time.Hour) // deterministic clock origin, monotonic per op

	fault := &JournalFault{Inner: busLog}
	// Boot term 1 with genesis import of the empty projection.
	st, err := OpenProtectedStore(ctx, b, "home", db, 1, true, true, true, "", fault, nil)
	if err != nil {
		t.Fatal(err)
	}
	submit := func(st *store.Store, step int, key string, now time.Time) (string, bool, error) {
		return st.Submit(now, store.Submission{
			Queue: "batch", Capability: "e2e.recover",
			Request:   []byte(`{"step":` + strconv.Itoa(step) + `,"key":"` + key + `"}`),
			RequestFP: []byte("request-fp"), RequestType: "request",
			ReplyFP: []byte("reply-fp"), ReplyType: "reply",
			ContractFP: []byte("contract-fp"), IdempotencyKey: key, Idempotent: true,
		})
	}
	seqOf := func() uint64 {
		h, err := busLog.Head(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return h.Sequence
	}

	// A clean acknowledged op, and its idempotent twin.
	now := base
	id1, existing, err := submit(st, 1, "cmd/w1", now)
	if err != nil || existing {
		t.Fatalf("first submit = %q existing=%t err=%v", id1, existing, err)
	}
	if _, existing, err = submit(st, 2, "cmd/w1", now.Add(time.Millisecond)); err != nil || !existing || id1 == "" {
		t.Fatalf("idempotent twin of a live op = existing=%t err=%v", existing, err)
	}
	s1 := seqOf()

	// (a) Lost acknowledgment: the record commits to the journal, Append
	// reports ErrAmbiguous, the store resolves the identical command id and
	// acknowledges — no crash-time duplicate, no lost op.
	fault.ArmDropAck()
	id2, existing, err := submit(st, 3, "cmd/w2", now.Add(2*time.Millisecond))
	if err != nil || existing {
		t.Fatalf("lost-ack submit = %q existing=%t err=%v", id2, existing, err)
	}
	if _, err := st.Get(id2); err != nil {
		t.Fatalf("lost-ack op not visible after resolution: %v", err)
	}
	if got := seqOf(); got != s1+1 {
		t.Fatalf("journal sequence after lost ack = %d, want %d: the resolved command must appear exactly once", got, s1+1)
	}
	if n := journalMarkerCount(t, busLog, "cmd/w2"); n != 1 {
		t.Fatalf("command cmd/w2 appears %d times in the journal, want exactly 1", n)
	}

	// (b) Crash between journal append and local SQLite commit: the append
	// commits remotely but returns a poisoned receipt, so the store refuses the
	// write and poisons itself (fail closed). The record IS durable; a restart
	// replays it onto the projection.
	fault.ArmPoisonReceipt()
	now = now.Add(time.Millisecond)
	if _, _, err := submit(st, 4, "cmd/w3", now); err == nil {
		t.Fatal("a poisoned receipt was acknowledged: the writer must fail closed, not confirm a write it cannot prove")
	}
	dur, err := st.Durability()
	if err != nil || !dur.WriteStopped || dur.LastWriteError == "" {
		t.Fatalf("durability after poisoned receipt = %+v err=%v, want WriteStopped with an error", dur, err)
	}
	if got := seqOf(); got != s1+2 {
		t.Fatalf("journal sequence after poisoned receipt = %d, want %d (the record committed despite the corrupted ack)", got, s1+2)
	}
	// The projection must NOT contain the row yet (SQLite never committed).
	if n := journalMarkerCount(t, busLog, "cmd/w3"); n != 1 {
		t.Fatalf("command cmd/w3 appears %d times in the journal, want exactly 1 (appended once, never re-appended)", n)
	}
	if err := st.Close(); err != nil { // the crashed writer is torn down
		t.Fatal(err)
	}

	// Restart at term 2: replay must land cmd/w3 exactly once, with the same
	// identity a fresh submission of the same idempotency key resolves to.
	fault.Disarm()
	st, err = OpenProtectedStore(ctx, b, "home", db, 2, false, true, false, "", fault, nil)
	if err != nil {
		t.Fatalf("restart after poisoned receipt: %v", err)
	}
	id3, existing, err := submit(st, 5, "cmd/w3", now.Add(time.Millisecond))
	if err != nil || !existing {
		t.Fatalf("re-submitting the crashed op after restart = %q existing=%t err=%v: recovery must reconcile by command identity", id3, existing, err)
	}
	t3, err := st.Get(id3)
	if err != nil || t3.State != "pending" {
		t.Fatalf("recovered cmd/w3 row = %+v err=%v", t3, err)
	}
	if evs, err := st.Events(id3, 0); err != nil || len(evs) != 1 || evs[0].Type != "SUBMITTED" {
		t.Fatalf("recovered cmd/w3 events = %v err=%v, want exactly one SUBMITTED", evs, err)
	}
	if n := journalMarkerCount(t, busLog, "cmd/w3"); n != 1 {
		t.Fatalf("after restart cmd/w3 appears %d times in the journal, want exactly 1 (replay must not duplicate)", n)
	}
	dur, _ = st.Durability()
	head := seqOf()
	if dur.AppliedSequence != head {
		t.Fatalf("applied sequence %d != journal head %d after replay", dur.AppliedSequence, head)
	}

	// (c) An acknowledged op, then a crash: restart must not duplicate work,
	// must not regress the projection, and must never resurrect a stale epoch.
	id4, existing, err := submit(st, 6, "cmd/w4", now.Add(2*time.Millisecond))
	if err != nil || existing {
		t.Fatalf("pre-crash ack submit = %q existing=%t err=%v", id4, existing, err)
	}
	dur, err = st.Durability()
	if err != nil {
		t.Fatal(err)
	}
	appliedBefore := dur.AppliedSequence
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = OpenProtectedStore(ctx, b, "home", db, 3, false, true, false, "", fault, nil)
	if err != nil {
		t.Fatal(err)
	}
	id4b, existing, err := submit(st, 7, "cmd/w4", now.Add(3*time.Millisecond))
	if err != nil || !existing || id4b != id4 {
		t.Fatalf("post-crash idempotent resubmit = %q existing=%t err=%v, want original %q", id4b, existing, err, id4)
	}
	if n := journalMarkerCount(t, busLog, "cmd/w4"); n != 1 {
		t.Fatalf("acknowledged cmd/w4 appears %d times in the journal, want exactly 1", n)
	}
	dur, _ = st.Durability()
	if dur.AppliedSequence < appliedBefore {
		t.Fatalf("applied sequence regressed across crash/restart: %d -> %d", appliedBefore, dur.AppliedSequence)
	}
	if dur.AppliedSequence != seqOf() {
		t.Fatalf("post-restart applied %d, want journal head %d", dur.AppliedSequence, seqOf())
	}
	// Writer generations are exactly the three term barriers {1,2,3}, in
	// order, and no record after a barrier ever carries an older term: a
	// stale epoch is never resurrected.
	barriers := journalBarriers(t, busLog)
	if len(barriers) != 3 || barriers[0] != 1 || barriers[1] != 2 || barriers[2] != 3 {
		t.Fatalf("journal term barriers = %v, want [1 2 3]", barriers)
	}
	if terms := journalTerms(t, busLog); !nonDecreasing(terms) {
		t.Fatalf("journal terms regressed at some point: %v", terms)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Scenario 5 — a stale writer (older term/epoch) must be fenced: opening a
	// fresh projection over this journal at term 1 when the head is term 3 is
	// refused before any write can happen.
	stale := filepath.Join(dir, "stale.db")
	if _, err := OpenProtectedStore(ctx, b, "home", stale, 1, false, true, false, "", fault, nil); err == nil {
		t.Fatal("a stale writer (term 1 against head term 3) was accepted")
	} else if !errors.Is(err, transitionlog.ErrFenced) {
		t.Fatalf("stale writer refused with %v, want transitionlog.ErrFenced", err)
	}
	// The live projection at the current term still opens and matches the head.
	check, err := OpenProtectedStore(ctx, b, "home", db, 3, false, true, false, "", fault, nil)
	if err != nil {
		t.Fatalf("current-term projection refused after the stale attempt: %v", err)
	}
	dur, _ = check.Durability()
	if dur.AppliedSequence != seqOf() {
		t.Fatalf("current projection applied %d, want journal head %d", dur.AppliedSequence, seqOf())
	}
	check.Close()
}

// ---------------------------------------------------------------------------
// Scenario 3 — recovery onto a fresh database: keep the journal and the
// artifacts, delete the SQLite projection, replay, and compare rows, events,
// queues and artifact hashes.
// ---------------------------------------------------------------------------

func TestE2ERecoverOntoFreshProjectionPreservingRowsAndArtifactHashes(t *testing.T) {
	urls := lifecycleCluster(t)
	ctx := t.Context()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	busLog, err := b.OpenTransitionLog(ctx, transitionlog.Config{
		Stream: "FABRIC_JOURNAL_home", SubjectPrefix: "fabric.home.journal",
		Provision: true, SyncAlwaysAttested: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	base := time.Now().Add(-time.Hour)

	st, err := OpenProtectedStore(ctx, b, "home", db, 1, true, true, true, "", busLog, nil)
	if err != nil {
		t.Fatal(err)
	}
	// A durable artifact, content-addressed, stored on the replicated object
	// bucket exactly as coordinator writes store them.
	payload := bytes.Repeat([]byte("artifact-bytes-"), 1024) // 14 KiB of deterministic bytes
	ref := object.Address(payload)
	if err := b.PutObject(ctx, ref, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	// Queue policy and two tasks: one referencing the artifact, one inline.
	max := int64(3)
	if err := st.SetQueue(store.Queue{ID: "e2e-custom", Weight: 2, MaxRunning: &max}); err != nil {
		t.Fatal(err)
	}
	now := base
	idA, _, err := st.Submit(now, store.Submission{
		Queue: "e2e-custom", Capability: "e2e.recover",
		RequestFP: []byte("request-fp"), RequestType: "request",
		ReplyFP: []byte("reply-fp"), ReplyType: "reply", ContractFP: []byte("contract-fp"),
		RequestRef: ref, IdempotencyKey: "fresh/a", Idempotent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	idB, _, err := st.Submit(now.Add(time.Millisecond), store.Submission{
		Queue: "batch", Capability: "e2e.recover",
		Request: []byte(`{"inline":true}`), RequestFP: []byte("request-fp"), RequestType: "request",
		ReplyFP: []byte("reply-fp"), ReplyType: "reply", ContractFP: []byte("contract-fp"),
		IdempotencyKey: "fresh/b", Idempotent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	before := e2eProjectionSnapshot(t, db, idA)
	beforeB := e2eProjectionSnapshot(t, db, idB)
	if before.taskID != idA || beforeB.taskID != idB {
		t.Fatalf("snapshot task ids = %q/%q want %q/%q", before.taskID, beforeB.taskID, idA, idB)
	}
	appliedBefore := before.durability.AppliedSequence
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Delete the SQLite projection (and its WAL sidecars); keep journal +
	// artifacts. Recovery must replay onto the fresh file.
	removeSQLite(t, db)

	st, err = OpenProtectedStore(ctx, b, "home", db, 2, false, true, false, "", busLog, nil)
	if err != nil {
		t.Fatalf("fresh-database recovery: %v", err)
	}
	after := e2eProjectionSnapshot(t, db, idA)
	afterB := e2eProjectionSnapshot(t, db, idB)
	if after.taskJSON != before.taskJSON {
		t.Fatalf("task %s changed across fresh recovery:\nbefore %s\nafter  %s", idA, before.taskJSON, after.taskJSON)
	}
	if afterB.taskJSON != beforeB.taskJSON {
		t.Fatalf("task %s changed across fresh recovery:\nbefore %s\nafter  %s", idB, beforeB.taskJSON, afterB.taskJSON)
	}
	if after.eventsJSON != before.eventsJSON || afterB.eventsJSON != beforeB.eventsJSON {
		t.Fatal("task events changed across fresh recovery")
	}
	dur, _ := st.Durability()
	head, err := busLog.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dur.AppliedSequence != head.Sequence {
		t.Fatalf("recovered projection applied %d, want journal head %d", dur.AppliedSequence, head.Sequence)
	}
	if dur.AppliedSequence < appliedBefore {
		t.Fatalf("recovered applied sequence %d regressed below the pre-wipe %d", dur.AppliedSequence, appliedBefore)
	}
	// Artifact integrity: the recovered task still names the same address and
	// the stored bytes still hash to it.
	ta, err := st.Get(idA)
	if err != nil || ta.RequestRef != ref {
		t.Fatalf("recovered task = %+v err=%v, want RequestRef %s", ta, err, ref)
	}
	if err := b.ArtifactVerifier()(ctx, []string{ref}); err != nil {
		t.Fatalf("recovered artifact failed verification: %v", err)
	}
	got, err := b.GetObject(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	gotBytes, err := io.ReadAll(got)
	got.Close()
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("artifact bytes after recovery differ (err=%v)", err)
	}
	// The custom queue row survived replay too.
	qs, err := st.Queues()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, q := range qs {
		if q.ID == "e2e-custom" && q.Weight == 2 && q.MaxRunning != nil && *q.MaxRunning == max {
			found = true
		}
	}
	if !found {
		t.Fatalf("queue e2e-custom not reconstructed on the fresh projection: %+v", qs)
	}
	st.Close()
}

// ---------------------------------------------------------------------------
// Scenario 4 — wrong journal, schema corruption, missing/corrupt artifacts:
// recovery must fail closed with a clear error, never silently lose state.
// ---------------------------------------------------------------------------

func TestE2EFailClosedOnWrongJournalSchemaMismatchAndLostArtifacts(t *testing.T) {
	urls := lifecycleCluster(t)
	ctx := t.Context()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	busLog, err := b.OpenTransitionLog(ctx, transitionlog.Config{
		Stream: "FABRIC_JOURNAL_home", SubjectPrefix: "fabric.home.journal",
		Provision: true, SyncAlwaysAttested: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	base := time.Now().Add(-time.Hour)
	payload := bytes.Repeat([]byte("durable-payload-"), 512)
	ref := object.Address(payload)

	st, err := OpenProtectedStore(ctx, b, "home", db, 1, true, true, true, "", busLog, nil)
	if err != nil {
		t.Fatal(err)
	}

	// (1) Commit-time artifact verification: a task referencing an artifact
	// that was never uploaded must be refused, appending nothing.
	ghost := object.Address([]byte("never-uploaded"))
	if _, _, err := st.Submit(base, store.Submission{
		Queue: "batch", Capability: "e2e.recover", RequestRef: ghost,
		RequestFP: []byte("request-fp"), RequestType: "request",
		ReplyFP: []byte("reply-fp"), ReplyType: "reply", ContractFP: []byte("contract-fp"),
		IdempotencyKey: "fail/a", Idempotent: true,
	}); err == nil {
		t.Fatal("a task referencing a missing artifact was acknowledged: commit must fail closed")
	} else if !strings.Contains(err.Error(), "artifact") {
		t.Fatalf("missing-artifact refusal is not a clear artifact error: %v", err)
	}
	if n := journalMarkerCount(t, busLog, "fail/a"); n != 0 {
		t.Fatalf("refused submit appended %d journal records, want 0", n)
	}

	// (2) A legitimate artifact-bearing commit, for later loss injection.
	if err := b.PutObject(ctx, ref, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	idReal, _, err := st.Submit(base.Add(time.Millisecond), store.Submission{
		Queue: "batch", Capability: "e2e.recover", RequestRef: ref,
		RequestFP: []byte("request-fp"), RequestType: "request",
		ReplyFP: []byte("reply-fp"), ReplyType: "reply", ContractFP: []byte("contract-fp"),
		IdempotencyKey: "fail/b", Idempotent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	before := e2eProjectionSnapshot(t, db, idReal)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// (3) Wrong journal: this projection was born from the home journal; an
	// unrelated "other" journal on the same cluster must not adopt it.
	if _, err := OpenProtectedStore(ctx, b, "other", db, 1, true, true, true, "", nil, nil); err == nil {
		t.Fatal("a projection was adopted by a journal it was not born from")
	} else if !strings.Contains(err.Error(), "different journal") {
		t.Fatalf("wrong-journal refusal = %v, want a 'different journal' error", err)
	}

	// (4) Schema mismatch: corrupt the stored projection schema fingerprint,
	// as a torn or mismatched upgrade would; the open must refuse.
	corruptProjectionSchema(t, db)
	if _, err := OpenProtectedStore(ctx, b, "home", db, 1, false, true, false, "", busLog, nil); err == nil {
		t.Fatal("a projection whose schema fingerprint no longer matches was opened")
	} else if !strings.Contains(err.Error(), "schema") {
		t.Fatalf("schema-mismatch refusal = %v, want a clear schema error", err)
	}

	// (5) Lost artifact at replay: delete the committed object, wipe the
	// projection, and attempt recovery. The journal record survives but cannot
	// be applied without its artifact — recovery must fail closed, then
	// succeed once the object is restored (no partial loss, no silent skip).
	deleteObject(t, urls, ref)
	removeSQLite(t, db)
	if _, err := OpenProtectedStore(ctx, b, "home", db, 2, false, true, false, "", busLog, nil); err == nil {
		t.Fatal("recovery onto a fresh projection succeeded with a referenced artifact missing")
	} else if !strings.Contains(err.Error(), "artifact") {
		t.Fatalf("lost-artifact recovery refusal = %v, want a clear artifact error", err)
	}
	if err := b.PutObject(ctx, ref, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	st, err = OpenProtectedStore(ctx, b, "home", db, 2, false, true, false, "", busLog, nil)
	if err != nil {
		t.Fatalf("recovery after restoring the artifact: %v", err)
	}
	after := e2eProjectionSnapshot(t, db, idReal)
	if after.taskJSON != before.taskJSON {
		t.Fatalf("restored task differs from the pre-loss row:\nbefore %s\nafter  %s", before.taskJSON, after.taskJSON)
	}
	if err := b.ArtifactVerifier()(ctx, []string{ref}); err != nil {
		t.Fatalf("restored artifact failed verification: %v", err)
	}
	st.Close()
}

// ---------------------------------------------------------------------------
// Scenario 6 — verified-checkpoint recovery at the fabricd boundary
// (store/checkpoint_recovery.go wired through app.go OpenProtectedStore).
//
// One cluster/journal; the phases follow the engine's documented semantics:
//   (b) no retained checkpoint → the checkpoint root falls back to today's
//       full replay, byte-identical to opening without a root at all;
//   (a) build a checkpoint on the live store, lose the projection, restart
//       through the checkpoint root → rows match the live state (StateDigest),
//       the post-checkpoint journal suffix is replayed to the head, journal
//       identity is preserved, applied sequence == head;
//   (c) corrupt the newest retained checkpoint with a valid older one →
//       recovery falls back to the older checkpoint and replays the full
//       suffix; corrupt every retained checkpoint → recovery fails closed
//       before creating a target.
// ---------------------------------------------------------------------------

func TestE2ECheckpointRecoveryAtTheFabricdBoundary(t *testing.T) {
	urls := lifecycleCluster(t)
	ctx := t.Context()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	busLog, err := b.OpenTransitionLog(ctx, transitionlog.Config{
		Stream: "FABRIC_JOURNAL_home", SubjectPrefix: "fabric.home.journal",
		Provision: true, SyncAlwaysAttested: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	ckDir := filepath.Join(dir, "checkpoints")        // operator's retained-checkpoint root
	noCkDir := filepath.Join(dir, "checkpoints-none") // root that never receives a checkpoint
	base := time.Now().Add(-time.Hour)

	verify := b.ArtifactVerifier()
	upload := func(step int) string {
		payload := bytes.Repeat([]byte("checkpoint-artifact-"+strconv.Itoa(step)+"-"), 64)
		ref := object.Address(payload)
		if err := b.PutObject(ctx, ref, bytes.NewReader(payload)); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	step := 0
	next := func() time.Time { step++; return base.Add(time.Duration(step) * time.Millisecond) }
	submit := func(st *store.Store, key string, ref string) string {
		id, _, err := st.Submit(next(), store.Submission{
			Queue: "batch", Capability: "e2e.recover",
			RequestFP: []byte("request-fp"), RequestType: "request",
			ReplyFP: []byte("reply-fp"), ReplyType: "reply", ContractFP: []byte("contract-fp"),
			RequestRef: ref, IdempotencyKey: key, Idempotent: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	digestOf := func(st *store.Store) string {
		d, err := st.StateDigest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	// Term 1: first boot (genesis import) against an empty checkpoint root.
	st, err := OpenProtectedStore(ctx, b, "home", db, 1, true, true, true, noCkDir, busLog, nil)
	if err != nil {
		t.Fatal(err)
	}
	submit(st, "ck/boot-a", upload(1))
	submit(st, "ck/boot-b", "")
	identity1 := durabilityOf(t, st).JournalIdentity
	if identity1 == "" {
		t.Fatal("first boot has no journal identity")
	}
	headState := digestOf(st)

	// (b) No retained checkpoint: recovery through the empty root must be
	// identical to today's full replay (no engine involved at all).
	removeSQLite(t, db)
	stFallback, err := OpenProtectedStore(ctx, b, "home", db, 2, false, true, false, noCkDir, busLog, nil)
	if err != nil {
		t.Fatalf("empty-checkpoint-root recovery: %v", err)
	}
	if got := digestOf(stFallback); got != headState {
		t.Fatalf("empty-root fallback diverged from full replay\nwant=%s\ngot =%s", headState, got)
	}
	if err := stFallback.Close(); err != nil {
		t.Fatal(err)
	}
	removeSQLite(t, db)
	st, err = OpenProtectedStore(ctx, b, "home", db, 3, false, true, false, "", busLog, nil)
	if err != nil {
		t.Fatalf("plain (no-root) recovery: %v", err)
	}
	if got := digestOf(st); got != headState {
		t.Fatalf("plain recovery diverged from full replay\nwant=%s\ngot =%s", headState, got)
	}
	if manifests, err := listCheckpoints(t, noCkDir); err != nil || len(manifests) != 0 {
		t.Fatalf("empty root unexpectedly holds checkpoints: %v %v", manifests, err)
	}

	// (a) Build a checkpoint on the live store, commit more work after it,
	// lose the projection, and recover through the checkpoint root.
	engine, err := store.NewCheckpointEngine(ckDir, store.CheckpointOptions{VerifyArtifacts: verify})
	if err != nil {
		t.Fatal(err)
	}
	submit(st, "ck/pre-checkpoint", upload(2))
	cp, err := engine.Build(ctx, st, busLog)
	if err != nil {
		t.Fatal(err)
	}
	if cp.JournalID != identity1 {
		t.Fatalf("checkpoint journal identity %s != projection %s", cp.JournalID, identity1)
	}
	if cp.AppliedSeq == 0 {
		t.Fatal("checkpoint at sequence 0: nothing committed")
	}
	// Committed work after the checkpoint: the journal suffix must be replayed.
	idSuffix := submit(st, "ck/suffix", upload(3))
	headBefore, err := busLog.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if headBefore.Sequence <= cp.AppliedSeq {
		t.Fatalf("no post-checkpoint journal suffix (head %d <= checkpoint %d)", headBefore.Sequence, cp.AppliedSeq)
	}
	wantAfterCrash := digestOf(st)
	if err := st.Close(); err != nil { // the host holding this projection is lost
		t.Fatal(err)
	}
	removeSQLite(t, db)
	st, err = OpenProtectedStore(ctx, b, "home", db, 4, false, true, false, ckDir, busLog, nil)
	if err != nil {
		t.Fatalf("checkpoint recovery after projection loss: %v", err)
	}
	if got := digestOf(st); got != wantAfterCrash {
		t.Fatalf("checkpoint+suffix recovery diverged from the live state\nwant=%s\ngot =%s", wantAfterCrash, got)
	}
	dur := durabilityOf(t, st)
	head, err := busLog.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dur.AppliedSequence != head.Sequence {
		t.Fatalf("checkpoint recovery applied %d, want journal head %d (checkpoint %d + suffix)",
			dur.AppliedSequence, head.Sequence, cp.AppliedSeq)
	}
	if dur.JournalIdentity != identity1 {
		t.Fatalf("journal identity changed across checkpoint recovery: %s -> %s", identity1, dur.JournalIdentity)
	}
	if _, err := st.Get(idSuffix); err != nil {
		t.Fatalf("suffix task %s missing after checkpoint recovery: %v", idSuffix, err)
	}
	// The recovered projection is stable across a plain reopen.
	recoveredDigest := digestOf(st)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = OpenProtectedStore(ctx, b, "home", db, 4, false, true, false, ckDir, busLog, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := digestOf(st); got != recoveredDigest {
		t.Fatalf("checkpoint-recovered projection changed across reopen\nwant=%s\ngot =%s", recoveredDigest, got)
	}

	// (c) Corrupt the newest retained checkpoint; a valid older one must serve
	// as fallback and replay the full suffix.
	submit(st, "ck/fallback-base", upload(4))
	fallback, err := engine.Build(ctx, st, busLog)
	if err != nil {
		t.Fatal(err)
	}
	submit(st, "ck/newer-only", upload(5))
	newer, err := engine.Build(ctx, st, busLog)
	if err != nil {
		t.Fatal(err)
	}
	if newer.AppliedSeq <= fallback.AppliedSeq {
		t.Fatalf("newer checkpoint %d not newer than fallback %d", newer.AppliedSeq, fallback.AppliedSeq)
	}
	// Committed work after the newest checkpoint, so the fallback has to replay
	// a real suffix to reach the head.
	idTail := submit(st, "ck/tail", upload(6))
	wantTail := digestOf(st)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	// (c→6c) Actually corrupt the newest retained checkpoint on disk before
	// reopening: bit-flip its first part file (bit rot). Recovery must skip it,
	// fall back to the older verified checkpoint and replay the whole suffix.
	corruptNewestCheckpoint(t, ckDir)
	// Prove the fallback branch of the engine's candidate loop is what fires
	// (the seam's RecoverToStore hides the chosen manifest): the engine's own
	// Recover — the exact call the seam delegates to — must return the older
	// checkpoint's manifest, not the corrupt newest one.
	probeEngine, perr := store.NewCheckpointEngine(ckDir, store.CheckpointOptions{VerifyArtifacts: verify})
	if perr != nil {
		t.Fatal(perr)
	}
	probeUsed, probeErr := probeEngine.Recover(ctx, busLog, filepath.Join(dir, "6c-probe.db"))
	if probeErr != nil {
		t.Fatalf("engine fallback recovery after corrupting the newest checkpoint: %v", probeErr)
	}
	if probeUsed.AppliedSeq != fallback.AppliedSeq {
		t.Fatalf("engine recovered from checkpoint %d, want fallback %d: the corrupt newest was not skipped",
			probeUsed.AppliedSeq, fallback.AppliedSeq)
	}
	removeSQLite(t, filepath.Join(dir, "6c-probe.db"))
	removeSQLite(t, db)
	st, err = OpenProtectedStore(ctx, b, "home", db, 5, false, true, false, ckDir, busLog, nil)
	if err != nil {
		t.Fatalf("recovery with a corrupt newest checkpoint: %v", err)
	}
	if got := digestOf(st); got != wantTail {
		t.Fatalf("fallback recovery diverged from the live state\nwant=%s\ngot =%s", wantTail, got)
	}
	dur = durabilityOf(t, st)
	head, err = busLog.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dur.AppliedSequence != head.Sequence {
		t.Fatalf("fallback recovery applied %d, want journal head %d", dur.AppliedSequence, head.Sequence)
	}
	if _, err := st.Get(idTail); err != nil {
		t.Fatalf("tail task %s missing after fallback recovery: %v", idTail, err)
	}

	// (e→6e) Fail closed: corrupt every retained checkpoint — recovery must
	// refuse at the boundary (no full-replay fallback), and no recovery target
	// may be created.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	corruptAllCheckpoints(t, ckDir)
	never := filepath.Join(dir, "never.db")
	if _, err := OpenProtectedStore(ctx, b, "home", never, 6, false, true, false, ckDir, busLog, nil); err == nil {
		t.Fatal("recovery succeeded with every retained checkpoint corrupt: it must fail closed")
	} else if !errors.Is(err, store.ErrCheckpointCorrupt) {
		t.Fatalf("all-corrupt recovery refused with %v, want store.ErrCheckpointCorrupt", err)
	}
	if _, err := os.Stat(never); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed recovery left a target at %s (err=%v): nothing may be materialized", never, err)
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// startFabricd runs one serve() lifecycle and returns its shutdown function,
// like runProtected (journal_lifecycle_test.go) but with a generous ready
// deadline. The 20 s runProtected allows is too tight for a restart under
// -race on a cold machine: when the predecessor's graceful lease Release races
// an in-flight renewal, the KV record can still name the dead owner with a
// future `until`, and the restarted coordinator legitimately waits it out —
// claimLeadership's retry loop is exactly the production kill -9 recovery
// path, and a lease TTL is 30 s. Waiting up to 90 s mirrors that behavior
// instead of flaking on a machine slower than the test's patience.
func startFabricd(t *testing.T, cfg config) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ready, done := make(chan struct{}, 1), make(chan error, 1)
	logger := slog.New(servingLog{Handler: slog.NewTextHandler(io.Discard, nil), ready: ready})
	go func() { done <- serve(ctx, cancel, cfg, logger) }()
	stopped := false
	shutdown := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("shutdown: %v", err)
			}
		case <-time.After(60 * time.Second):
			t.Error("coordinator shutdown stalled")
		}
	}
	t.Cleanup(shutdown)
	select {
	case <-ready:
	case err := <-done:
		stopped = true
		cancel()
		t.Fatalf("startup: %v", err)
	case <-time.After(90 * time.Second):
		stopped = true
		cancel()
		t.Fatal("coordinator never became ready within 90 s")
	}
	return shutdown
}

// e2eProjectionSnapshot reads one task's row and events plus the durability
// record straight off the ledger file, read-only — the same offline read the
// CLI uses.
type e2eSnapshot struct {
	taskID     string
	taskJSON   string
	eventsJSON string
	durability store.Durability
}

func e2eProjectionSnapshot(t *testing.T, db, taskID string) e2eSnapshot {
	t.Helper()
	ro, err := store.OpenReadOnly(db)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	task, err := ro.Get(taskID)
	if err != nil {
		t.Fatal(err)
	}
	tj, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	evs, err := ro.Events(taskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	ej, err := json.Marshal(evs)
	if err != nil {
		t.Fatal(err)
	}
	dur, err := ro.Durability()
	if err != nil {
		t.Fatal(err)
	}
	return e2eSnapshot{taskID: taskID, taskJSON: string(tj), eventsJSON: string(ej), durability: dur}
}

// e2eReadToken waits for the control-surface token file the coordinator mints
// at boot, then returns it.
func e2eReadToken(t *testing.T, path string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, err := os.ReadFile(path)
		if err == nil {
			return strings.TrimSpace(string(b))
		}
		if time.Now().After(deadline) {
			t.Fatalf("control-surface token %s never appeared: %v", path, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// e2eGet issues one authenticated GET against the control surface. Transport
// failures are retried briefly: serve() logs "fabricd: serving" before the
// control-surface listener binds, so the first request after a ready signal
// can legitimately hit "connection refused"; an HTTP error status is NOT
// retried here — callers that poll statuses do that themselves.
func e2eGet(t *testing.T, hc *http.Client, base, tokenPath, path string) (int, []byte) {
	t.Helper()
	token := e2eReadToken(t, tokenPath)
	deadline := time.Now().Add(15 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := hc.Do(req)
		if err == nil {
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, body
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s: %v", path, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitCapability polls GET /capabilities until the named capability has been
// ingested into the coordinator's projection, so /call can resolve it.
func waitCapability(t *testing.T, hc *http.Client, base, tokenPath, name string) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	lastStatus := 0
	var last string
	for time.Now().Before(deadline) {
		status, body := e2eGet(t, hc, base, tokenPath, "/capabilities")
		lastStatus, last = status, string(body)
		if status == http.StatusOK {
			var caps []struct {
				Name string `json:"Name"`
			}
			if err := json.Unmarshal(body, &caps); err == nil {
				for _, c := range caps {
					if c.Name == name {
						return
					}
				}
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("capability %s never became resolvable; last /capabilities %d: %s", name, lastStatus, last)
}

// e2eCall POSTs a /call body and returns (taskID, status, raw body). Like
// e2eGet it retries transport failures for the same reason: the ready signal
// precedes the control-surface bind.
func e2eCall(t *testing.T, hc *http.Client, base, tokenPath, body string) (string, int, string) {
	t.Helper()
	token := e2eReadToken(t, tokenPath)
	deadline := time.Now().Add(15 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodPost, base+"/call", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := hc.Do(req)
		if err == nil {
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			var out struct {
				TaskID string `json:"TaskID"`
			}
			_ = json.Unmarshal(raw, &out)
			return out.TaskID, resp.StatusCode, string(raw)
		}
		if time.Now().After(deadline) {
			t.Fatalf("POST /call: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// journalMarkerCount counts journal records whose batch mentions the marker
// (each Submit appends exactly one transition record carrying its key).
func journalMarkerCount(t *testing.T, log transitionlog.Log, marker string) int {
	t.Helper()
	entries := readJournal(t, log)
	n := 0
	for _, e := range entries {
		if e.Record.Kind == transitionlog.KindTransition && strings.Contains(string(e.Record.Batch), marker) {
			n++
		}
	}
	return n
}

// journalTerms returns the term of every record, in sequence order.
func journalTerms(t *testing.T, log transitionlog.Log) []uint64 {
	t.Helper()
	var out []uint64
	for _, e := range readJournal(t, log) {
		out = append(out, e.Record.Term)
	}
	return out
}

// journalBarriers returns the terms of the KindTerm records, in sequence
// order — the writer generations the journal has seen.
func journalBarriers(t *testing.T, log transitionlog.Log) []uint64 {
	t.Helper()
	var out []uint64
	for _, e := range readJournal(t, log) {
		if e.Record.Kind == transitionlog.KindTerm {
			out = append(out, e.Record.Term)
		}
	}
	return out
}

func nonDecreasing(v []uint64) bool {
	for i := 1; i < len(v); i++ {
		if v[i] < v[i-1] {
			return false
		}
	}
	return true
}

func readJournal(t *testing.T, log transitionlog.Log) []transitionlog.Entry {
	t.Helper()
	head, err := log.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.Read(t.Context(), 1, transitionlog.MaxReadLimit)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(len(entries)) != head.Sequence {
		t.Fatalf("read %d journal entries but head says %d", len(entries), head.Sequence)
	}
	return entries
}

func removeSQLite(t *testing.T, db string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(db + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}

// corruptProjectionSchema flips the stored schema fingerprint of a protected
// projection, simulating a projection whose schema no longer matches the
// journal it was born from.
func corruptProjectionSchema(t *testing.T, db string) {
	t.Helper()
	d, err := sql.Open("sqlite", "file:"+db+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(`UPDATE fabric_projection SET schema_hash='deadbeefdeadbeef' WHERE singleton=1`); err != nil {
		d.Close()
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

// deleteObject removes one content-addressed object from the replicated object
// bucket, as a lost artifact would be after the coordinator stopped.
func deleteObject(t *testing.T, urls, ref string) {
	t.Helper()
	nc, err := nats.Connect(urls)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	os, err := js.ObjectStore(t.Context(), "FABRIC_OBJECTS")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Delete(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
}

// durabilityOf reads a protected store's Durability record, failing the test
// on an unexpected read error.
func durabilityOf(t *testing.T, st *store.Store) store.Durability {
	t.Helper()
	dur, err := st.Durability()
	if err != nil {
		t.Fatal(err)
	}
	return dur
}

// ckDirCandidate is one committed checkpoint directory discovered on disk
// through the exported manifest format (mirrors the engine's own ordering:
// newest AppliedSeq first, then newest CreatedMS).
type ckDirCandidate struct {
	dir string
	m   store.CheckpointManifest
}

func listCheckpointDirs(t *testing.T, root string) []ckDirCandidate {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var out []ckDirCandidate
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "checkpoint-") {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
		if err != nil {
			continue // interrupted, never-committed upload
		}
		var m store.CheckpointManifest
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatalf("unparseable checkpoint manifest %s: %v", dir, err)
		}
		out = append(out, ckDirCandidate{dir: dir, m: m})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].m.AppliedSeq != out[j].m.AppliedSeq {
			return out[i].m.AppliedSeq > out[j].m.AppliedSeq
		}
		return out[i].m.CreatedMS > out[j].m.CreatedMS
	})
	return out
}

func listCheckpoints(t *testing.T, root string) ([]store.CheckpointManifest, error) {
	cands := listCheckpointDirs(t, root)
	out := make([]store.CheckpointManifest, 0, len(cands))
	for _, c := range cands {
		out = append(out, c.m)
	}
	return out, nil
}

// corruptCheckpoint flips one byte of a committed checkpoint's first part
// file, simulating bit rot exactly as the store's own tests do.
func corruptCheckpoint(t *testing.T, dir string, m store.CheckpointManifest) {
	t.Helper()
	if len(m.Parts) == 0 {
		t.Fatal("checkpoint has no part files to corrupt")
	}
	partPath := filepath.Join(dir, m.Parts[0].Name)
	data, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(partPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func corruptNewestCheckpoint(t *testing.T, root string) {
	t.Helper()
	cands := listCheckpointDirs(t, root)
	if len(cands) == 0 {
		t.Fatal("no checkpoint to corrupt")
	}
	corruptCheckpoint(t, cands[0].dir, cands[0].m)
}

func corruptAllCheckpoints(t *testing.T, root string) {
	t.Helper()
	// Deleting every part file is an idempotent corruption: unlike a byte flip
	// it cannot restore an already-corrupted file by being applied twice.
	for _, c := range listCheckpointDirs(t, root) {
		for _, p := range c.m.Parts {
			if err := os.Remove(filepath.Join(c.dir, p.Name)); err != nil {
				t.Fatal(err)
			}
		}
	}
}
