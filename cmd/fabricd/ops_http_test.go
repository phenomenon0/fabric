package main

// ops_http_test.go exercises the Phase-8 ops control surface over HTTP
// (ops.go + the routes registered in http.go): GET /ops, POST
// /ops/nodes/{node}/drain and /ops/nodes/{node}/rejoin. The fixture is the
// same shape serveHTTP binds — a coordinator-backed Fabric built with
// fabric.Attach over the coordinator's own store — but deterministic: the
// coordinator cycles only when the test drives CycleNow (sched.Config.Interval
// 0, the red-team pattern), the clock is an injectable fake, and no worker
// process is involved, so every assertion is a statement about store rows and
// coordinator memory rather than a race with a ticker or a heartbeat.
//
// Work the node "holds" is a real leased task row (Submit → Admit → LeaseAt),
// which is exactly what the coordinator's drain gate (ReservedByNode) reads:
// the node is draining while that row exists and drained the cycle after it is
// committed.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	fabric "github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// opsClock is the injectable now the coordinator and the attached Fabric
// share. The test never advances it, so lease expiry can never race a step:
// nothing expires while a lease_until is a minute ahead.
type opsClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *opsClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

// opsFixture is one coordinator-backed Fabric with the ops routes mounted over
// an httptest server.
type opsFixture struct {
	clk   *opsClock
	st    *store.Store
	co    *sched.Coordinator
	ctx   context.Context
	f     *fabric.Fabric
	ts    *httptest.Server
	task  string // the held task's id
	epoch uint64 // its lease epoch
	work  string // its worker id ("opsnode.b1")
}

func newOpsFixture(t *testing.T) *opsFixture {
	t.Helper()
	dir := t.TempDir()
	clk := &opsClock{now: time.Unix(1_700_000_000, 0)}
	// Journal-backed store: operator drains persist a node_drains marker
	// (FNDW11-01) and refuse journal-less projections.
	l := transitionlog.NewMemory()
	onnodeTermBarrier(t, l, 1)
	st := onnodeOpenJournal(t, l, filepath.Join(dir, "fabric.db"), 1, true)
	// One queue row: Submit refuses a queue that does not exist.
	max := int64(8)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &max}); err != nil {
		t.Fatalf("ops: queue: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := inproc.New()
	// Interval 0: no background cycles. Every drainStep happens exactly when
	// the test calls CycleNow, so the draining → drained transition is a
	// statement, not a poll.
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: "home", Now: clk.Now,
		Interval: 0, CoordEpoch: 1, Log: quiet(),
	})
	if err := co.Start(ctx); err != nil {
		cancel()
		st.Close()
		t.Fatalf("ops: coordinator: %v", err)
	}
	f, err := fabric.Attach(ctx, fabric.Config{
		Cell: "home", Store: filepath.Join(dir, "fabric.db"),
		Bus: b, Now: clk.Now, Log: quiet(),
	}, st, co, 1)
	if err != nil {
		cancel()
		co.Close()
		st.Close()
		t.Fatalf("ops: attach: %v", err)
	}
	ts := httptest.NewServer(routes(f, st, quiet()))
	fx := &opsFixture{clk: clk, st: st, co: co, ctx: ctx, f: f, ts: ts}
	t.Cleanup(func() {
		ts.Close()
		cancel()
		co.Close()
		f.Close()
		st.Close()
	})
	return fx
}

// seedWorker writes one worker advert row for node.boot (a fresh worker observation
// for rejoin, a draining-era observation for a drain).
func (fx *opsFixture) seedWorker(t *testing.T, node, boot string) {
	t.Helper()
	units := map[string]int64{"cpu_milli": 8000}
	if err := fx.st.UpsertWorker(fx.clk.Now(), &fabricv0.Advert{
		WorkerId: node + "." + boot, Node: node, BootId: boot,
		Total: &fabricv0.Resources{Units: units},
		Free:  &fabricv0.Resources{Units: units},
	}); err != nil {
		t.Fatalf("ops: seed worker %s.%s: %v", node, boot, err)
	}
}

// holdWork gives the node one leased task so the drain has something to wait
// out. The row is written straight to the store — the coordinator's drain gate
// reads the same table, and no worker round trip is needed for the fence to be
// truthful about it.
func (fx *opsFixture) holdWork(t *testing.T, node, boot string) {
	t.Helper()
	worker := node + "." + boot
	id, _, err := fx.st.Submit(fx.clk.Now(), store.Submission{
		Queue: "batch", Capability: "ops.hold", Scope: "ops",
		Request: []byte("held"), RequestFP: []byte("fp"),
		Requires:    map[string]int64{"cpu_milli": 1000},
		MaxAttempts: 3, EstCostMicro: 1,
	})
	if err != nil {
		t.Fatalf("ops: submit held work: %v", err)
	}
	if moved, err := fx.st.Admit(fx.clk.Now(), id); err != nil || !moved {
		t.Fatalf("ops: admit held work: moved=%v err=%v", moved, err)
	}
	epoch, err := fx.st.LeaseAt(fx.clk.Now(), id, worker, node,
		fx.clk.Now().Add(30*time.Minute), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("ops: lease held work: %v", err)
	}
	fx.task, fx.epoch, fx.work = id, epoch, worker
}

// finishHeldWork commits the held task, which is what releases the node: the
// drain completes on the next coordinator cycle.
func (fx *opsFixture) finishHeldWork(t *testing.T) {
	t.Helper()
	if err := fx.st.Commit(fx.clk.Now(), fx.task, fx.epoch, fx.work, []byte("done"), "", nil); err != nil {
		t.Fatalf("ops: commit held work: %v", err)
	}
}

func (fx *opsFixture) cycleOnce(t *testing.T) {
	t.Helper()
	if err := fx.co.CycleNow(fx.ctx); err != nil {
		t.Fatalf("ops: cycle: %v", err)
	}
}

func (fx *opsFixture) get(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := fx.ts.Client().Get(fx.ts.URL + path)
	if err != nil {
		t.Fatalf("ops: GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ops: GET %s body: %v", path, err)
	}
	return resp.StatusCode, string(b)
}

func (fx *opsFixture) post(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := http.Post(fx.ts.URL+path, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("ops: POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ops: POST %s body: %v", path, err)
	}
	return resp.StatusCode, string(b)
}

// opsStatusView mirrors the JSON of sched.OpsStatus as the handler emits it
// (default field names), decoded only far enough for the assertions.
type opsStatusView struct {
	Drains        []opsDrainView
	FencedNodes   []string
	StoppedWrites bool
}

// opsDrainView mirrors sched.NodeDrain over HTTP.
type opsDrainView struct {
	Node           string
	Phase          string
	DoneAt         time.Time
	Rejoined       bool
	Boots          map[string]bool
	SessionsClosed int
	LeasesReleased int
}

// status reads and decodes GET /ops.
func (fx *opsFixture) status(t *testing.T) opsStatusView {
	t.Helper()
	code, body := fx.get(t, "/ops")
	if code != http.StatusOK {
		t.Fatalf("ops: GET /ops = %d %s", code, body)
	}
	var out opsStatusView
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("ops: decode /ops: %v", err)
	}
	return out
}

// drain reads and decodes one node's drain from GET /ops, failing if the node
// has no drain record.
func (fx *opsFixture) drain(t *testing.T, node string) opsDrainView {
	t.Helper()
	for _, d := range fx.status(t).Drains {
		if d.Node == node {
			return d
		}
	}
	t.Fatalf("ops: node %s has no drain record", node)
	return opsDrainView{}
}

// TestOpsHTTPDrainLifecycle drives one node through the whole Phase-8 story
// over HTTP: an idle drain record, a 409 for a node nobody drained, drain →
// draining while the node holds a lease → drained once the work is committed
// (driven by an explicit cycle) → rejoin refused without a fresh worker
// observation → rejoined once a new boot id appears. OpsStatus is re-read at
// every step, so "the status rows are coordinator-truthful" is asserted by the
// same JSON an operator would read.
func TestOpsHTTPDrainLifecycle(t *testing.T) {
	fx := newOpsFixture(t)
	fx.seedWorker(t, "opsnode", "b1")

	// Empty ledger before anything is drained.
	if got := fx.status(t); len(got.Drains) != 0 || len(got.FencedNodes) != 0 {
		t.Fatalf("ops: fresh status has drains %v fenced %v, want none", got.Drains, got.FencedNodes)
	}
	// Rejoining a node that was never drained is a conflict naming that state.
	code, body := fx.post(t, "/ops/nodes/ghost/rejoin")
	if code != http.StatusConflict || !strings.Contains(body, "not draining") {
		t.Fatalf("ops: rejoin of an undrained node = %d %q, want 409 naming the state", code, body)
	}

	fx.holdWork(t, "opsnode", "b1")

	// Drain: the node holds a lease, so the drain starts draining.
	code, body = fx.post(t, "/ops/nodes/opsnode/drain")
	if code != http.StatusOK {
		t.Fatalf("ops: drain = %d %s", code, body)
	}
	if d := fx.drain(t, "opsnode"); d.Phase != "draining" || d.Rejoined || !d.Boots["b1"] {
		t.Fatalf("ops: after drain: %+v, want draining, not rejoined, boots {b1}", d)
	}
	if got := fx.status(t); len(got.FencedNodes) != 1 || got.FencedNodes[0] != "opsnode" {
		t.Fatalf("ops: fenced nodes = %v, want [opsnode]", got.FencedNodes)
	}

	// Drain is idempotent over HTTP: the second POST returns the same record.
	code2, body2 := fx.post(t, "/ops/nodes/opsnode/drain")
	if code2 != http.StatusOK || body2 != body {
		t.Fatalf("ops: second drain = %d %q, want the same 200 %q (idempotent)", code2, body2, body)
	}

	// Rejoining while still draining is refused: the drain has not completed,
	// so there is nothing to rejoin yet.
	code, body = fx.post(t, "/ops/nodes/opsnode/rejoin")
	if code != http.StatusConflict || !strings.Contains(body, "fresh worker observation") {
		t.Fatalf("ops: rejoin mid-drain = %d %q, want 409 naming a fresh worker observation", code, body)
	}

	// The work finishes; the next coordinator cycle completes the drain.
	fx.finishHeldWork(t)
	fx.cycleOnce(t)
	d := fx.drain(t, "opsnode")
	if d.Phase != "drained" || d.DoneAt.IsZero() || d.Rejoined {
		t.Fatalf("ops: after commit+cycle: %+v, want drained with DoneAt set, not rejoined", d)
	}
	if d.SessionsClosed != 0 || d.LeasesReleased != 0 {
		t.Fatalf("ops: drain closed %d sessions / released %d leases with none bound", d.SessionsClosed, d.LeasesReleased)
	}
	if got := fx.status(t); len(got.FencedNodes) != 1 || got.FencedNodes[0] != "opsnode" {
		t.Fatalf("ops: fenced nodes after drain = %v, want [opsnode]", got.FencedNodes)
	}

	// Still no fresh worker observation: rejoin stays refused with the sentinel
	// surfaced in the body.
	code, body = fx.post(t, "/ops/nodes/opsnode/rejoin")
	if code != http.StatusConflict || !strings.Contains(body, "fresh worker observation") {
		t.Fatalf("ops: rejoin without a fresh boot = %d %q, want 409", code, body)
	}

	// A fresh worker boot id (not present at drain time) lets the operator
	// rejoin by hand.
	fx.seedWorker(t, "opsnode", "b2")
	code, body = fx.post(t, "/ops/nodes/opsnode/rejoin")
	if code != http.StatusOK {
		t.Fatalf("ops: rejoin with a fresh boot = %d %s", code, body)
	}
	if d := fx.drain(t, "opsnode"); !d.Rejoined || d.Phase != "drained" {
		t.Fatalf("ops: after rejoin: %+v, want rejoined and drained", d)
	}
	if got := fx.status(t); len(got.FencedNodes) != 0 {
		t.Fatalf("ops: fenced nodes after rejoin = %v, want none", got.FencedNodes)
	}
}

// TestOpsHTTPRefusesOnNonCoordinatorFabric pins the no-coordinator refusal of
// every ops endpoint: routes over a Fabric with no coordinator bound must
// answer 400 with the precise error instead of inventing rows. routes() is
// mounted with nil fabric and store, exactly as serveHTTP is not allowed to —
// the ops handlers are the only ones that must survive it.
func TestOpsHTTPRefusesOnNonCoordinatorFabric(t *testing.T) {
	mux := routes(nil, nil, quiet())
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/ops"},
		{http.MethodPost, "/ops/nodes/x/drain"},
		{http.MethodPost, "/ops/nodes/x/rejoin"},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s = %d, want 400", tc.method, tc.path, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "no coordinator") {
			t.Fatalf("%s %s body = %q, want the precise no-coordinator error", tc.method, tc.path, rec.Body.String())
		}
	}
}
