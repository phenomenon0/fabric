package main

// onnode_restart_e2e_test.go is the binary-level restart e2e for the on-node
// Start gate (FNDW10-01), the residual the wave-10 review called out: the
// sched-level repair proved that a fresh coordinator over the same journal
// store restores the bound session from the journaled ONNODE.MANIFEST row and
// re-arms the on-Start binding gate, but no restart BETWEEN bind and Start had
// been exercised at the composition level.
//
// This file does that over the fabricd harness equivalent (the composition
// serve() builds — journal-backed store + sched coordinator on a bus), with
// the restart at the composition boundary exactly the way
// TestPhase8RestartComponentsKeepsAcknowledgedWorkIntact restarts: the
// coordinator composition is stopped without session teardown and a fresh
// composition is started over the same journal store (reopened with
// import=false at a fresh term, the production restart path). The Start is
// submitted on the worker's own §9.2 lane (bus.SubjStart + the fabricv0.Start
// message worker.go sends) as the lease holder that survived the coordinator
// crash — the coordinator cannot tell it from a real worker's Start, and the
// gate answers before the reply. In-proc bus, no worker process, no exec: the
// boundary under test is the durable journal + the coordinator registry, which
// is exactly what a process death loses and FNDW10-01 repairs.

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// onnodeBinaryNow is the fixed clock instant for both coordinator halves and
// every store write: leases are issued and verified at one instant, so nothing
// can expire or race a timer (the coordinator cycles only when CycleNow is
// called — Interval 0).
var onnodeBinaryNow = time.Date(2026, 9, 2, 9, 30, 0, 0, time.UTC)

// onnodeComp is one coordinator composition: a journal-backed store, an
// in-proc bus and a started coordinator — the serve() pieces this e2e needs.
type onnodeComp struct {
	ctx    context.Context
	cancel context.CancelFunc
	st     *store.Store
	bus    *inproc.Bus
	co     *sched.Coordinator
}

// close shuts the composition down WITHOUT session teardown — the crash the
// restart scenario is about. Close() is the process boundary here: the
// registry dies, the durable journal and the lease rows do not.
func (c *onnodeComp) close() {
	c.cancel()
	c.co.Close()
	_ = c.st.Close()
}

// onnodeTermBarrier appends a term record to the journal so an open at that
// term is not a stale writer, the way fabricd's protected open does before
// store.OpenJournal.
func onnodeTermBarrier(t *testing.T, l transitionlog.Log, term uint64) {
	t.Helper()
	head, err := l.Head(context.Background())
	if err != nil {
		t.Fatalf("onnode e2e: journal head: %v", err)
	}
	if head.Term >= term {
		return
	}
	if _, err := l.Append(context.Background(), transitionlog.Record{
		Version:          transitionlog.Version,
		CommandID:        "onnode-restart-e2e-term:" + strconv.FormatUint(term, 10),
		Term:             term,
		ExpectedSequence: head.Sequence,
		Kind:             transitionlog.KindTerm,
	}); err != nil {
		t.Fatalf("onnode e2e: term %d barrier: %v", term, err)
	}
}

// onnodeOpenJournal opens the journal store at db, importing the log only on
// the first (fresh) open — the second composition opens the existing
// projection with import=false, exactly the fabricd restart path.
func onnodeOpenJournal(t *testing.T, l transitionlog.Log, db string, term uint64, importGenesis bool) *store.Store {
	t.Helper()
	st, err := store.OpenJournal(context.Background(), db, store.JournalConfig{
		Log: l, Term: term, Import: importGenesis,
	})
	if err != nil {
		t.Fatalf("onnode e2e: open journal store at term %d (import=%v): %v", term, importGenesis, err)
	}
	return st
}

// onnodeStartComp starts one coordinator composition over st. Interval 0: no
// background cycles, so reap/admit can never disturb the leased job; the run
// goroutine still lives to process the Start lane.
func onnodeStartComp(t *testing.T, st *store.Store) *onnodeComp {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	b := inproc.New()
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: "home",
		Now:      func() time.Time { return onnodeBinaryNow },
		Interval: 0, CoordEpoch: 1, Log: quiet(),
	})
	if err := co.Start(ctx); err != nil {
		cancel()
		_ = st.Close()
		t.Fatalf("onnode e2e: coordinator start: %v", err)
	}
	return &onnodeComp{ctx: ctx, cancel: cancel, st: st, bus: b, co: co}
}

// onnodeLeaseJob submits one on-node inference job on node opsnode and leases
// it to the worker identity that survives the coordinator crash. Returns the
// task id, its lease epoch and the worker id.
func onnodeLeaseJob(t *testing.T, st *store.Store) (jobID string, epoch uint64, worker string) {
	t.Helper()
	jobID, _, err := st.Submit(onnodeBinaryNow, store.Submission{
		Queue: "batch", Capability: "onnode.infer", Request: []byte("job"),
		Requires: map[string]int64{"cpu_milli": 1}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "fndw10-bin/1",
	})
	if err != nil {
		t.Fatalf("onnode e2e: submit: %v", err)
	}
	if moved, err := st.Admit(onnodeBinaryNow, jobID); err != nil || !moved {
		t.Fatalf("onnode e2e: admit = %v, %v", moved, err)
	}
	worker = "opsnode.boot1"
	epoch, err = st.Lease(onnodeBinaryNow, jobID, worker,
		onnodeBinaryNow.Add(2*time.Hour), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatalf("onnode e2e: lease: %v", err)
	}
	return jobID, epoch, worker
}

// onnodeManifestFor builds the ss-valid-inference-on-source-node manifest for
// the leased job: a capture binding on the source node's camera feed and the
// consume-scoped inference consumer, each with its own fenced lease.
func onnodeManifestFor(t *testing.T, jobID string) sched.OnNodeManifest {
	t.Helper()
	m := sched.OnNodeManifest{
		SessionID: "bin-cam-infer-1", JobID: jobID,
		SourceNode: "opsnode", SourceEntity: "opsnode.cam", SourceGeneration: "mock-g1",
		ExpiresAtMS: onnodeBinaryNow.Add(2 * time.Hour).UnixMilli(),
		Ops:         []string{"consume"},
		Bindings: []sched.OnNodeBinding{
			{BindingID: "bind-cam-source", Role: sched.OnNodeRoleCapture, EntityID: "opsnode.cam",
				CapabilityID: "opsnode.camera", LeaseID: "lease-bin-cam1", Required: true},
			{BindingID: "bind-infer-consumer", Role: sched.OnNodeRoleConsumer, EntityID: "opsnode.infer",
				CapabilityID: "opsnode.compute", LeaseID: "lease-bin-inf1", Required: true},
		},
	}
	if err := sched.ValidateOnNodeManifest(m); err != nil {
		t.Fatalf("onnode e2e: manifest invalid: %v", err)
	}
	return m
}

// onnodeSendStart submits the worker's fenced Start on its own §9.2 lane, as
// worker.go does, as the lease holder named on the job row. The coordinator's
// onStart handles it exactly like a real worker's Start (subject worker ==
// body worker_id), so the gate — and its rebuild-on-demand restore — answers.
func onnodeSendStart(t *testing.T, c *onnodeComp, jobID string, epoch uint64, worker string) {
	t.Helper()
	data, err := proto.Marshal(&fabricv0.Start{TaskId: jobID, Epoch: epoch, WorkerId: worker})
	if err != nil {
		t.Fatalf("onnode e2e: marshal start: %v", err)
	}
	if err := c.bus.Publish(c.ctx, bus.SubjStart("home", worker), data); err != nil {
		t.Fatalf("onnode e2e: publish start: %v", err)
	}
}

// onnodeEventsOfType counts run-journal rows of one type on the job.
func onnodeEventsOfType(t *testing.T, st *store.Store, jobID, typ string) int {
	t.Helper()
	evs, err := st.Events(jobID, 0)
	if err != nil {
		t.Fatalf("onnode e2e: events %s: %v", jobID, err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

// onnodeWaitForState polls until the job reaches the wanted state. The Start
// is processed on the coordinator's goroutine, so the transition is awaited
// rather than assumed synchronous with the publish.
func onnodeWaitForState(t *testing.T, st *store.Store, jobID, want string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		got, err := st.Get(jobID)
		if err != nil {
			t.Fatalf("onnode e2e: get %s: %v", jobID, err)
		}
		if got.State == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("onnode e2e: job %s never reached %q; it is %q", jobID, want, got.State)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// onnodeWaitForEvents polls until the job's run journal carries at least min
// rows of one type.
func onnodeWaitForEvents(t *testing.T, st *store.Store, jobID, typ string, min int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if n := onnodeEventsOfType(t, st, jobID, typ); n >= min {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("onnode e2e: job %s never got %d %q rows (has %d)", jobID, min, typ,
				onnodeEventsOfType(t, st, jobID, typ))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// onnodeRejectedReasons returns the payload reason strings of every
// ONNODE.REJECTED row on the job.
func onnodeRejectedReasons(t *testing.T, st *store.Store, jobID string) []string {
	t.Helper()
	evs, err := st.Events(jobID, 0)
	if err != nil {
		t.Fatalf("onnode e2e: events %s: %v", jobID, err)
	}
	var reasons []string
	for _, e := range evs {
		if e.Type != sched.OnNodeRejectedEvent {
			continue
		}
		var payload struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(e.Payload), &payload); err == nil {
			reasons = append(reasons, payload.Reason)
		}
	}
	return reasons
}

// onnodeJournalStatus reads the durable status of the projection, to prove the
// restart crossed a real journal (identity unchanged, applied never
// regresses).
func onnodeJournalStatus(t *testing.T, st *store.Store) (mode, identity string, applied uint64) {
	t.Helper()
	d, err := st.Durability()
	if err != nil {
		t.Fatalf("onnode e2e: durability: %v", err)
	}
	return d.Mode, d.JournalIdentity, d.AppliedSequence
}

// TestFNDW10BinaryRestartGateRefusesReleasedBinding is scenario (a): bind an
// on-node session with its two required node leases, stop the composition
// without teardown, start a fresh composition over the same journal store
// (fresh registry, journal identity unchanged), release one binding lease
// meanwhile, then submit the Start on the worker's lane: the rebuilt session
// flows through the on-Start gate and the Start is refused — the job stays
// leased (never running) and ONNODE.REJECTED is visible on the run journal.
func TestFNDW10BinaryRestartGateRefusesReleasedBinding(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	l := transitionlog.NewMemory()

	// --- Composition A: journal store + coordinator, bind before the crash.
	onnodeTermBarrier(t, l, 1)
	stA := onnodeOpenJournal(t, l, db, 1, true)
	compA := onnodeStartComp(t, stA)
	jobID, epoch, worker := onnodeLeaseJob(t, stA)
	m := onnodeManifestFor(t, jobID)
	if err := compA.co.BindOnNodeSession(onnodeBinaryNow, m, true); err != nil {
		compA.close()
		t.Fatalf("onnode e2e: bind: %v", err)
	}
	if n := onnodeEventsOfType(t, stA, jobID, sched.OnNodeManifestEvent); n != 1 {
		compA.close()
		t.Fatalf("onnode e2e: manifest rows after bind = %d, want 1", n)
	}
	// Both binding leases are held before the crash.
	for _, id := range []string{"lease-bin-cam1", "lease-bin-inf1"} {
		if _, _, held, err := stA.ResolveLease(onnodeBinaryNow, id); err != nil || !held {
			compA.close()
			t.Fatalf("onnode e2e: lease %s held=%v err=%v before crash", id, held, err)
		}
	}

	// --- Crash: composition A goes down without teardown.
	modeA, idA, appliedA := onnodeJournalStatus(t, stA)
	compA.close()

	// --- Composition B: fresh coordinator + reopened journal over the same
	// db at a fresh term (the fabricd restart path).
	onnodeTermBarrier(t, l, 2)
	stB := onnodeOpenJournal(t, l, db, 2, false)
	compB := onnodeStartComp(t, stB)
	defer compB.close()
	modeB, idB, appliedB := onnodeJournalStatus(t, stB)
	if modeA != "journal" || modeB != "journal" || idA != idB {
		t.Fatalf("onnode e2e: journal identity changed across restart: %q/%q -> %q/%q", modeA, idA, modeB, idB)
	}
	if appliedB < appliedA {
		t.Fatalf("onnode e2e: applied sequence regressed across restart: %d -> %d", appliedA, appliedB)
	}

	// One binding lease is released "meanwhile" — after the restart, before
	// the worker's Start reaches the gate.
	if err := stB.ReleaseLease(onnodeBinaryNow, "lease-bin-inf1"); err != nil {
		t.Fatalf("onnode e2e: release consumer lease: %v", err)
	}
	if _, _, held, err := stB.ResolveLease(onnodeBinaryNow, "lease-bin-inf1"); err != nil || held {
		t.Fatalf("onnode e2e: consumer lease still held after release: held=%v err=%v", held, err)
	}

	// Submit the Start on the lease holder's lane. The fresh coordinator's
	// first session lookup rebuilds the registry from the journaled manifest
	// (finding the consumer binding incomplete -> ONNODE.RESTORE), and the
	// gate refuses: the job stays leased, ONNODE.REJECTED is journaled.
	onnodeSendStart(t, compB, jobID, epoch, worker)
	onnodeWaitForEvents(t, stB, jobID, sched.OnNodeRejectedEvent, 1)
	if got, err := stB.Get(jobID); err != nil {
		t.Fatalf("onnode e2e: get %s: %v", jobID, err)
	} else if got.State != "leased" {
		t.Fatalf("onnode e2e: job state after refused start = %q, want leased (never running)", got.State)
	}
	if n := onnodeEventsOfType(t, stB, jobID, sched.OnNodeRestoreEvent); n < 1 {
		t.Fatalf("onnode e2e: no ONNODE.RESTORE note: the released binding should be visible to the restore")
	}
	if n := onnodeEventsOfType(t, stB, jobID, sched.OnNodeManifestEvent); n != 1 {
		t.Fatalf("onnode e2e: manifest rows after restart = %d, want 1 (no duplicate)", n)
	}
	named := false
	for _, reason := range onnodeRejectedReasons(t, stB, jobID) {
		if strings.Contains(reason, "no longer held") {
			named = true
		}
	}
	if !named {
		t.Fatalf("onnode e2e: refused Start reasons %v do not name the released binding",
			onnodeRejectedReasons(t, stB, jobID))
	}
	// The surviving capture hold is still releasable through the restarted
	// coordinator: teardown of the restored session releases exactly the one
	// lease that remains held.
	if released, err := compB.co.TeardownOnNodeSession(onnodeBinaryNow, m.SessionID); err != nil {
		t.Fatalf("onnode e2e: teardown through restarted coordinator: %v", err)
	} else if released != 1 {
		t.Fatalf("onnode e2e: teardown released %d leases, want 1 (the surviving capture hold)", released)
	}
	if _, _, held, err := stB.ResolveLease(onnodeBinaryNow, "lease-bin-cam1"); err != nil || held {
		t.Fatalf("onnode e2e: capture lease still held after teardown: held=%v err=%v", held, err)
	}
}

// TestFNDW10BinaryRestartAllowsStartWhenBindingsHeld is scenario (b): the
// same restart with every required binding lease still held — the rebuilt
// session flows through the gate and the Start is accepted, the job runs, and
// the journaled manifest is not duplicated.
func TestFNDW10BinaryRestartAllowsStartWhenBindingsHeld(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	l := transitionlog.NewMemory()

	onnodeTermBarrier(t, l, 1)
	stA := onnodeOpenJournal(t, l, db, 1, true)
	compA := onnodeStartComp(t, stA)
	jobID, epoch, worker := onnodeLeaseJob(t, stA)
	m := onnodeManifestFor(t, jobID)
	if err := compA.co.BindOnNodeSession(onnodeBinaryNow, m, true); err != nil {
		compA.close()
		t.Fatalf("onnode e2e: bind: %v", err)
	}
	compA.close()

	onnodeTermBarrier(t, l, 2)
	stB := onnodeOpenJournal(t, l, db, 2, false)
	compB := onnodeStartComp(t, stB)
	defer compB.close()

	// Nothing was released: the Start reaches the gate with the full binding
	// set held and the job starts normally.
	onnodeSendStart(t, compB, jobID, epoch, worker)
	onnodeWaitForState(t, stB, jobID, "running")
	if n := onnodeEventsOfType(t, stB, jobID, sched.OnNodeRejectedEvent); n != 0 {
		t.Fatalf("onnode e2e: ONNODE.REJECTED present for a fully held start")
	}
	if n := onnodeEventsOfType(t, stB, jobID, sched.OnNodeManifestEvent); n != 1 {
		t.Fatalf("onnode e2e: manifest rows after restart = %d, want 1 (restart duplicated the row)", n)
	}
	if n := onnodeEventsOfType(t, stB, jobID, sched.OnNodeRestoreEvent); n != 0 {
		t.Fatalf("onnode e2e: ONNODE.RESTORE present although every binding held at restore")
	}
}
