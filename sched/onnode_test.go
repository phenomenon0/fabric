package sched

// Journey-7A on-node session binding (coordinator seed; fixtures
// ss-valid-inference-on-source-node / ss-invalid-inference-implies-export and
// the Phase-6 amended scope): a job consuming the camera feed of its source
// node binds a complete I/O set with fenced leases before it may start;
// inference never implies export; generation change invalidates mid-session;
// teardown releases every hold exactly once and the journal replays the
// released lease rows. Camera feeds are fakes: these tests drive the
// coordinator handlers directly over a journal-backed store with a fixed
// clock.

import (
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
	"google.golang.org/protobuf/proto"
)

var onNodeNow = time.Unix(1757000000, 0)

func onNodeQuiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// onNodeStartTerm mirrors the store's journal fixture: one leading term record
// so OpenJournal can import the log onto a fresh DB.
func onNodeStartTerm(t *testing.T, l transitionlog.Log, term uint64) {
	t.Helper()
	h, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(t.Context(), transitionlog.Record{
		Version: 1, CommandID: store.NewID(time.Now()), Term: term,
		ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm,
	}); err != nil {
		t.Fatal(err)
	}
}

// onNodeFx is a journal-backed store + one leased job task for that job. The
// log is kept so a test can close the projection and replay it onto a fresh
// DB.
type onNodeFx struct {
	t      *testing.T
	log    transitionlog.Log
	s      *store.Store
	c      *Coordinator
	jobID  string
	epoch  uint64
	worker string
}

func newOnNodeFx(t *testing.T) *onNodeFx {
	t.Helper()
	l := transitionlog.NewMemory()
	onNodeStartTerm(t, l, 1)
	s, err := store.OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fabric.db"),
		store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	jobID, _, err := s.Submit(onNodeNow, store.Submission{
		Queue: "batch", Capability: "onnode.infer", Request: []byte("job"),
		Requires: map[string]int64{"cpu_milli": 1}, RequestFP: []byte("fp"),
		Idempotent: true, IdempotencyKey: "onnode-job",
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := s.Admit(onNodeNow, jobID); err != nil || !moved {
		t.Fatalf("admit = %v, %v", moved, err)
	}
	worker := "node-x.boot"
	epoch, err := s.Lease(onNodeNow, jobID, worker, onNodeNow.Add(time.Hour), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	c := New(Config{Store: s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return onNodeNow }, Log: onNodeQuiet()})
	return &onNodeFx{t: t, log: l, s: s, c: c, jobID: jobID, epoch: epoch, worker: worker}
}

// onNodeManifest builds the ss-valid-inference-on-source-node shape: an
// on-source capture binding for the camera feed plus the consume-scoped
// inference consumer. over mutates the copy for invalid variants.
func onNodeManifest(f *onNodeFx, over ...func(*OnNodeManifest)) OnNodeManifest {
	m := OnNodeManifest{
		SessionID: "ss-cam-infer-1", JobID: f.jobID,
		SourceNode: "node-x", SourceEntity: "node-x.cam", SourceGeneration: "mock-g1",
		ExpiresAtMS: onNodeNow.Add(2 * time.Hour).UnixMilli(),
		Ops:         []string{"consume"},
		Bindings: []OnNodeBinding{
			{BindingID: "bind-cam-source", Role: OnNodeRoleCapture, EntityID: "node-x.cam",
				CapabilityID: "node-x.camera", LeaseID: "lease-cam-inf1", Required: true},
			{BindingID: "bind-infer-consumer", Role: OnNodeRoleConsumer, EntityID: "node-x.infer",
				CapabilityID: "node-x.compute", LeaseID: "lease-infer-7a", Required: true},
		},
	}
	for _, f := range over {
		f(&m)
	}
	return m
}

// start drives the coordinator's fenced Start handler as the leased worker.
func (f *onNodeFx) start() error {
	f.t.Helper()
	b, err := proto.Marshal(&fabricv0.Start{TaskId: f.jobID, Epoch: f.epoch, WorkerId: f.worker})
	if err != nil {
		f.t.Fatal(err)
	}
	return f.c.onStart(bus.Msg{Subject: bus.SubjStart("home", f.worker), Data: b})
}

func (f *onNodeFx) events() []store.Event {
	f.t.Helper()
	evs, err := f.s.Events(f.jobID, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	return evs
}

func (f *onNodeFx) hasEvent(typ string) bool {
	f.t.Helper()
	for _, e := range f.events() {
		if e.Type == typ {
			return true
		}
	}
	return false
}

func (f *onNodeFx) leaseHeld(id string) bool {
	f.t.Helper()
	_, _, held, err := f.s.ResolveLease(onNodeNow, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return held
}

func (f *onNodeFx) state() string {
	f.t.Helper()
	got, err := f.s.Get(f.jobID)
	if err != nil {
		f.t.Fatal(err)
	}
	return got.State
}

// TestOnNodeValidSourceSessionActivates mirrors ss-valid-inference-on-source-
// node: with the full binding set fenced (capture feed + inference consumer),
// the session binds, the manifest is journaled, the Start gate passes and the
// job runs, the source generation verifies for the phase, and teardown
// releases every hold exactly once.
func TestOnNodeValidSourceSessionActivates(t *testing.T) {
	f := newOnNodeFx(t)
	m := onNodeManifest(f)
	if err := f.c.BindOnNodeSession(onNodeNow, m, true); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if !f.leaseHeld("lease-cam-inf1") || !f.leaseHeld("lease-infer-7a") {
		t.Fatal("bound leases are not held after bind")
	}
	if !f.hasEvent(OnNodeManifestEvent) {
		t.Fatal("no ONNODE.MANIFEST row was journaled")
	}
	if err := f.start(); err != nil {
		t.Fatalf("start with the full binding set refused: %v", err)
	}
	if got := f.state(); got != "running" {
		t.Fatalf("job state after start = %q, want running", got)
	}
	// Phase verify passes at the manifest generation and refuses an advanced
	// one (mid-session invalidation).
	if err := f.c.PhaseVerify(onNodeNow, m.SessionID, "mock-g1"); err != nil {
		t.Fatalf("phase verify at manifest generation: %v", err)
	}
	if err := f.c.PhaseVerify(onNodeNow, m.SessionID, "mock-g2"); !errors.Is(err, ErrOnNodeStaleGeneration) {
		t.Fatalf("phase verify at advanced generation = %v, want stale-generation", err)
	}
	if err := f.c.PhaseVerify(onNodeNow, "no-such-session", "mock-g1"); !errors.Is(err, ErrOnNodeNotBound) {
		t.Fatalf("phase verify of an unknown session = %v, want not-bound", err)
	}
	released, err := f.c.TeardownOnNodeSession(onNodeNow, m.SessionID)
	if err != nil {
		t.Fatalf("teardown: %v", err)
	}
	if released != 2 {
		t.Fatalf("released %d leases, want 2", released)
	}
	if f.leaseHeld("lease-cam-inf1") || f.leaseHeld("lease-infer-7a") {
		t.Fatal("a lease is still held after teardown")
	}
	if !f.hasEvent(OnNodeTeardownEvent) {
		t.Fatal("no ONNODE.TEARDOWN row was journaled")
	}
	// Exactly once: the session is forgotten, so a second teardown refuses.
	if _, err := f.c.TeardownOnNodeSession(onNodeNow, m.SessionID); !errors.Is(err, ErrOnNodeNotBound) {
		t.Fatalf("second teardown = %v, want not-bound (exactly once)", err)
	}
}

// TestOnNodeIncompleteSetNeverActivates: partial activation never happens. A
// binding whose fenced lease was revoked between bind and Start refuses the
// Start, the job stays leased (never running), a REJECTED row is journaled,
// and teardown releases only the hold that is still live.
func TestOnNodeIncompleteSetNeverActivates(t *testing.T) {
	f := newOnNodeFx(t)
	m := onNodeManifest(f)
	if err := f.c.BindOnNodeSession(onNodeNow, m, true); err != nil {
		t.Fatalf("bind: %v", err)
	}
	// The inference consumer's fence is revoked before the worker starts.
	if err := f.s.RevokeLease(onNodeNow, "lease-infer-7a", "revoked-before-start"); err != nil {
		t.Fatalf("revoke consumer lease: %v", err)
	}
	if err := f.start(); !errors.Is(err, ErrOnNodeIncomplete) {
		t.Fatalf("start with a revoked binding = %v, want incomplete", err)
	}
	if got := f.state(); got == "running" {
		t.Fatal("partial activation: job started without its full binding set")
	} else if got != "leased" {
		t.Fatalf("job state after refused start = %q, want leased (never running)", got)
	}
	if !f.hasEvent(OnNodeRejectedEvent) {
		t.Fatal("no ONNODE.REJECTED row was journaled for the refused start")
	}
	released, err := f.c.TeardownOnNodeSession(onNodeNow, m.SessionID)
	if err != nil {
		t.Fatalf("teardown of the partial holds: %v", err)
	}
	if released != 1 {
		t.Fatalf("released %d leases, want 1 (the revoked consumer is not re-released)", released)
	}
	if f.leaseHeld("lease-cam-inf1") {
		t.Fatal("the capture lease is still held after teardown of a partial session")
	}
}

// TestOnNodeInferenceNeverImpliesExport mirrors ss-invalid-inference-implies-
// export: a consume-scoped on-node inference binding that also claims raw
// export / persist / broadcast is refused at validation and at bind (reason
// inference-implies-export), and no lease is issued for it.
func TestOnNodeInferenceNeverImpliesExport(t *testing.T) {
	f := newOnNodeFx(t)
	base := onNodeManifest(f)
	// consume-only is the one scope the fixtures allow.
	if err := ValidateOnNodeManifest(base); err != nil {
		t.Fatalf("a consume-only manifest was refused: %v", err)
	}
	for _, right := range []string{"raw_export", "persist", "broadcast"} {
		m := onNodeManifest(f)
		m.ImpliedRights = []string{"consume_derived", right}
		if err := ValidateOnNodeManifest(m); !errors.Is(err, ErrInferenceImpliesExport) {
			t.Fatalf("implied right %q = %v, want inference-implies-export", right, err)
		}
		if err := f.c.BindOnNodeSession(onNodeNow, m, true); !errors.Is(err, ErrInferenceImpliesExport) {
			t.Fatalf("bind with implied right %q = %v, want inference-implies-export", right, err)
		}
	}
	// The same refusal when the export right is claimed as an op.
	m := onNodeManifest(f)
	m.Ops = []string{"consume", "raw_export"}
	if err := ValidateOnNodeManifest(m); !errors.Is(err, ErrInferenceImpliesExport) {
		t.Fatalf("op raw_export = %v, want inference-implies-export", err)
	}
	// Nothing was issued for the refused session: the capture lease is either
	// absent (validation refused before issue) or not held.
	if _, _, held, err := f.s.ResolveLease(onNodeNow, "lease-cam-inf1"); err == nil && held {
		t.Fatal("an export-claiming session still acquired the capture lease")
	} else if err != nil && !errors.Is(err, store.ErrLeaseNotFound) {
		t.Fatalf("resolve capture lease: %v", err)
	}
}

// TestOnNodeManifestShapeRefusals pins the manifest's frozen validation
// invariants: a required binding must name id/lease/entity/capability, be
// unique, sit on the source node when it is a capture, and carry a known role.
func TestOnNodeManifestShapeRefusals(t *testing.T) {
	f := newOnNodeFx(t)
	cases := []struct {
		name string
		over func(*OnNodeManifest)
	}{
		{"empty session id", func(m *OnNodeManifest) { m.SessionID = "" }},
		{"empty expiry", func(m *OnNodeManifest) { m.ExpiresAtMS = 0 }},
		{"binding missing lease", func(m *OnNodeManifest) {
			m.Bindings[0].LeaseID = ""
		}},
		{"duplicate binding id", func(m *OnNodeManifest) {
			m.Bindings[1].BindingID = m.Bindings[0].BindingID
		}},
		{"capture off the source node", func(m *OnNodeManifest) {
			m.Bindings[0].EntityID = "node-y.cam"
		}},
		{"unknown role", func(m *OnNodeManifest) {
			m.Bindings[1].Role = OnNodeRole("renderer")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := onNodeManifest(f, tc.over)
			if err := ValidateOnNodeManifest(m); !errors.Is(err, ErrOnNodeIncomplete) {
				t.Fatalf("validation = %v, want ErrOnNodeIncomplete", err)
			}
		})
	}
}

// TestOnNodeGenerationChangeInvalidatesSession: each phase re-verifies the
// current source generation against the manifest; an advanced generation is
// stale and the session must be torn down, which still releases every hold.
func TestOnNodeGenerationChangeInvalidatesSession(t *testing.T) {
	f := newOnNodeFx(t)
	m := onNodeManifest(f)
	if err := f.c.BindOnNodeSession(onNodeNow, m, true); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := f.c.PhaseVerify(onNodeNow, m.SessionID, "mock-g2"); !errors.Is(err, ErrOnNodeStaleGeneration) {
		t.Fatalf("phase verify after generation change = %v, want stale-generation", err)
	}
	released, err := f.c.TeardownOnNodeSession(onNodeNow, m.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if released != 2 {
		t.Fatalf("released %d, want 2", released)
	}
	if f.leaseHeld("lease-cam-inf1") || f.leaseHeld("lease-infer-7a") {
		t.Fatal("a lease is still held after teardown of a stale session")
	}
}

// TestOnNodeTeardownIsExactlyOnceAndJournalReplaysRelease mirrors the lease
// state machine the store already owns: releasing is terminal, a second
// release refuses, a re-bind against the released lease ids refuses (the
// incomplete gate), and a fresh DB imported from the same journal replays both
// leases as released.
func TestOnNodeTeardownIsExactlyOnceAndJournalReplaysRelease(t *testing.T) {
	f := newOnNodeFx(t)
	m := onNodeManifest(f)
	if err := f.c.BindOnNodeSession(onNodeNow, m, true); err != nil {
		t.Fatalf("bind: %v", err)
	}
	released, err := f.c.TeardownOnNodeSession(onNodeNow, m.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if released != 2 {
		t.Fatalf("released %d, want 2", released)
	}
	// Terminal: a second ReleaseLease refuses and a re-bind of the same
	// manifest cannot bring the terminal leases back (ErrOnNodeIncomplete).
	if err := f.s.ReleaseLease(onNodeNow, "lease-cam-inf1"); !errors.Is(err, store.ErrLeaseState) {
		t.Fatalf("double release = %v, want ErrLeaseState", err)
	}
	if err := f.c.BindOnNodeSession(onNodeNow, m, true); !errors.Is(err, ErrOnNodeIncomplete) {
		t.Fatalf("re-bind after teardown = %v, want incomplete", err)
	}
	// Journal replay: close the projection and import the same log onto a
	// fresh DB. Both leases must come back released and the session journal
	// rows (manifest, teardown) must be reconstructed.
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	onNodeStartTerm(t, f.log, 2)
	restored, err := store.OpenJournal(t.Context(), filepath.Join(t.TempDir(), "replay.db"),
		store.JournalConfig{Log: f.log, Term: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	for _, id := range []string{"lease-cam-inf1", "lease-infer-7a"} {
		if _, _, held, err := restored.ResolveLease(onNodeNow, id); err != nil {
			t.Fatalf("resolve %s on the replayed store: %v", id, err)
		} else if held {
			t.Fatalf("lease %s is held on the replayed store; release was not durable", id)
		}
	}
	evs, err := restored.Events(f.jobID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var manifest, teardown bool
	for _, e := range evs {
		manifest = manifest || e.Type == OnNodeManifestEvent
		teardown = teardown || e.Type == OnNodeTeardownEvent
	}
	if !manifest || !teardown {
		t.Fatalf("journal replay lost session rows: manifest=%v teardown=%v", manifest, teardown)
	}
}
