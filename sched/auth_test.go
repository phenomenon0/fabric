// §A.6's gate tests: bus auth made real on a live coordinator.
//
// Three layers are asserted here. (1) On an auth-enabled embedded server,
// worker B holding B's own credential cannot forge worker A's Complete — the
// server refuses the publish on A's per-worker subject, so the coordinator's
// store never moves and A's real completion is the only COMPLETED. (2) The
// negative control: mint B with the pre-§9.4 "any lane" permission and the
// SAME forged Complete lands and is committed — the fence alone does not stop
// it, because the body says A — which is exactly why the per-worker subject
// permission is load-bearing. (3) The coordinator's own check, reachable only
// in the no-auth theatre of bus/inproc (or a buggy client), journals an
// UNAUTHORIZED task_events row and denies the statement.
package sched_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	jwt "github.com/nats-io/jwt/v2"
	natsgo "github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/enroll"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// authNet is netFx's shape on an auth-enabled embedded server: the bus opens
// with the coordinator's own minted creds and ServerAuth set, workers dial
// with their own creds, everything else is identical so the gate tests reuse
// the same real paths (placement, advert watch, lease, fence).
type authNet struct {
	t   *testing.T
	ctx context.Context
	clk *clock
	st  *store.Store
	b   *natsbus.Bus
	co  *sched.Coordinator
	a   *enroll.Authority
	url string
}

func newAuthNet(t *testing.T) *authNet {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	clk := &clock{now: t0}
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatalf("authority: %v", err)
	}
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds:      credsFile(t, a, "fabricd", enroll.CoordinatorPermissions("home")),
		ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatalf("bus: %v", err)
	}
	lease, err := cell.Claim(ctx, b, bus.KeyCoord("home"), "fabricd", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatalf("coord lease: %v", err)
	}
	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: "home", Now: clk.Now,
		Interval: netTick, CoordEpoch: lease.Epoch(), Log: quiet(),
	})
	if err := co.Start(ctx); err != nil {
		t.Fatalf("coordinator: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		co.Close()
		b.Close()
		st.Close()
	})
	return &authNet{t: t, ctx: ctx, clk: clk, st: st, b: b, co: co, a: a, url: b.URL()}
}

// addNode starts a real worker on its own authenticated connection. block, as
// in netFx, holds every handler until closed, which is how a task is kept
// "running" while the test forges against its lease.
func (f *authNet) addNode(id string, attrs map[string]string, block chan struct{}) *netNode {
	f.t.Helper()
	workerID := testWorkerID(id)
	nb, err := natsbus.Open(f.ctx, natsbus.Config{
		Cell: "home", URL: f.url,
		Creds: credsFile(f.t, f.a, id, enroll.WorkerPermissions("home", id, workerID, "llm.generate")),
	})
	if err != nil {
		f.t.Fatalf("dial %s: %v", id, err)
	}
	w := worker.New(worker.Config{
		Bus: nb, Cell: "home", ID: workerID, Node: id, BootID: "boot", Total: netCPU,
		MaxConcurrency: 4, Interval: netTick, Now: f.clk.Now, Log: quiet(),
	})
	w.Register(&fabricv0.Capability{
		Name: "llm.generate", Attrs: attrs, Requires: &fabricv0.Resources{Units: oneCPU},
		Idempotent: true, RequestFp: []byte("fp"),
	}, func(ctx context.Context, req []byte) ([]byte, error) {
		if block != nil {
			select {
			case <-block:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []byte("done:" + string(req)), nil
	})
	if err := w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve %s: %v", id, err)
	}
	n := &netNode{id: workerID, b: nb, w: w}
	f.t.Cleanup(func() { w.Close(); nb.Close() })
	return n
}

func (f *authNet) submit(label string, attrs map[string]string) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "batch", Capability: "llm.generate", Attrs: attrs, RequestFP: []byte("fp"),
		Request: []byte(label), Requires: oneCPU, Idempotent: true, MaxAttempts: 5,
	})
	if err != nil {
		f.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

func (f *authNet) waitWorkers(n int) {
	f.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		ws, err := f.st.Workers()
		if err != nil {
			f.t.Fatalf("workers: %v", err)
		}
		if len(ws) >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("only %d of %d workers registered", len(ws), n)
		}
		time.Sleep(netTick)
	}
}

func (f *authNet) waitState(id, want string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
	defer cancel()
	evs := f.st.Watch(ctx, id)
	for {
		got, err := f.st.Get(id)
		if err != nil {
			f.t.Fatalf("get %s: %v", id, err)
		}
		if got.State == want {
			return
		}
		select {
		case _, ok := <-evs:
			if !ok {
				f.t.Fatalf("task %s never reached %q: the journal watch stopped", id, want)
			}
		case <-ctx.Done():
			f.t.Fatalf("task %s never reached %q, it is %q", id, want, got.State)
		}
	}
}

func (f *authNet) events(id, typ string) int {
	f.t.Helper()
	evs, err := f.st.Events(id, 0)
	if err != nil {
		f.t.Fatalf("events: %v", err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

// credsFile mints a user of the authority and writes its .creds file.
func credsFile(t *testing.T, a *enroll.Authority, name string, p enroll.Permissions) string {
	t.Helper()
	c, err := a.MintUser(name, p)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.File()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name+".creds")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// forgeConn dials with the given creds file and returns the connection plus a
// channel that receives every async server error (permission violations).
func forgeConn(t *testing.T, url, creds string) (*natsgo.Conn, <-chan error) {
	t.Helper()
	b, err := os.ReadFile(creds)
	if err != nil {
		t.Fatalf("read %s: %v", creds, err)
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		t.Fatalf("parse %s: %v", creds, err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		t.Fatalf("decode %s: %v", creds, err)
	}
	errs := make(chan error, 8)
	nc, err := natsgo.Connect(url,
		natsgo.UserCredentials(creds),
		natsgo.CustomInboxPrefix("_INBOX."+uc.Subject),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, e error) { errs <- e }),
	)
	if err != nil {
		t.Fatalf("dial with %s: %v", creds, err)
	}
	t.Cleanup(nc.Close)
	return nc, errs
}

// forgedComplete is the §A.6.2 payload: A's task at its real epoch, body
// claiming worker A, outcome "forged".
func forgedComplete(t *testing.T, id string, epoch uint64, workerID, result string) []byte {
	t.Helper()
	b, err := proto.Marshal(&fabricv0.Complete{
		TaskId: id, Epoch: epoch, WorkerId: workerID,
		Outcome: &fabricv0.Complete_Result{Result: []byte(result)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestBusAuthForeignWorkerCannotForgeAComplete is the §A.6 gate on the real
// coordinator: two workers on one auth-enabled server. B's credential cannot
// publish a Complete that claims A on A's per-worker subject — the server
// refuses it, so the coordinator's store never moves: the task stays A's, the
// only COMPLETED is the real one, and no UNAUTHORIZED row appears (nothing
// reached the coordinator to journal).
func TestBusAuthForeignWorkerCannotForgeAComplete(t *testing.T) {
	f := newAuthNet(t)
	block := make(chan struct{})
	f.addNode("A", map[string]string{"model": "a"}, block)
	f.addNode("B", map[string]string{"model": "b"}, nil)
	f.waitWorkers(2)

	id := f.submit("job", map[string]string{"model": "a"})
	f.waitState(id, "running")
	task, err := f.st.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	epoch := task.LeaseEpoch

	// B forges A's Complete on A's lane.
	ncB, errsB := forgeConn(t, f.url, credsFile(t, f.a, "B", enroll.WorkerPermissions("home", "B", testWorkerID("B"))))
	payload := forgedComplete(t, id, epoch, testWorkerID("A"), "forged")
	if err := ncB.Publish(bus.SubjComplete("home", testWorkerID("A")), payload); err != nil {
		t.Fatal(err)
	}
	if err := ncB.Flush(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errsB:
		if !strings.Contains(strings.ToLower(err.Error()), "permissions") {
			t.Fatalf("forged publish violation = %v, want a permissions error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not refuse B's forged publish on A's lane")
	}

	// The forge never reached the coordinator: A still holds a running task
	// with no COMPLETED and no journaled denial.
	if got := f.events(id, "COMPLETED"); got != 0 {
		t.Fatalf("COMPLETED events = %d before A finished, want 0: the forged Complete landed", got)
	}
	if got := f.events(id, "UNAUTHORIZED"); got != 0 {
		t.Fatalf("UNAUTHORIZED events = %d: a server-refused message must not reach the coordinator", got)
	}
	task, _ = f.st.Get(id)
	if task.State != "running" || task.LeaseOwner != testWorkerID("A") {
		t.Fatalf("task state = %s owner %s after the forge, want running/A", task.State, task.LeaseOwner)
	}

	// A finishes for real: exactly one COMPLETED, with A's result.
	close(block)
	f.waitState(id, "succeeded")
	if got := f.events(id, "COMPLETED"); got != 1 {
		t.Fatalf("COMPLETED events = %d, want exactly 1", got)
	}
	task, _ = f.st.Get(id)
	if string(task.Result) != "done:job" {
		t.Fatalf("result = %q, want the real worker's %q", task.Result, "done:job")
	}
}

// TestBusAuthGateNegativeControl proves the gate measures the permission, not
// the fence: mint B2 with the pre-§9.4 "any lane" shape (per-worker publish
// permissions removed) and the SAME forged Complete — A's task, A's epoch,
// body claiming A, published on A's lane — is accepted by the server and
// committed by the coordinator, because the subject and body agree and the
// store fence sees a lease owned by A. Without the per-worker permission the
// forge lands; TestBusAuthForeignWorkerCannotForgeAComplete would go red.
func TestBusAuthGateNegativeControl(t *testing.T) {
	f := newAuthNet(t)
	block := make(chan struct{})
	f.addNode("A", map[string]string{"model": "a"}, block)
	f.waitWorkers(1)

	id := f.submit("job", map[string]string{"model": "a"})
	f.waitState(id, "running")
	task, err := f.st.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	epoch := task.LeaseEpoch

	// B2 has every op lane ("fabric.<cell>.task.<op>.>") instead of its own.
	ncB2, errsB2 := forgeConn(t, f.url, credsFile(t, f.a, "B2", enroll.WorkerPermissionsAnyLane("home", "B2", "B2.boot")))
	payload := forgedComplete(t, id, epoch, testWorkerID("A"), "forged")
	if err := ncB2.Publish(bus.SubjComplete("home", testWorkerID("A")), payload); err != nil {
		t.Fatal(err)
	}
	if err := ncB2.Flush(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errsB2:
		t.Fatalf("any-lane forged publish was refused (%v); the gate would not go red without "+
			"the per-worker permission", err)
	case <-time.After(300 * time.Millisecond):
	}

	// It landed: the coordinator committed A's task on B2's forged body.
	f.waitState(id, "succeeded")
	task, _ = f.st.Get(id)
	if string(task.Result) != "forged" {
		t.Fatalf("result = %q, want the forged %q: the forge did not commit", task.Result, "forged")
	}
	if got := f.events(id, "UNAUTHORIZED"); got != 0 {
		t.Fatalf("UNAUTHORIZED events = %d: the coordinator saw no mismatch (subject == body == A)", got)
	}
	close(block)
}

// TestCoordinatorJournalsUnauthorizedMismatch is §A.6.3: a body/subject
// mismatch that DOES reach the coordinator — the no-auth theatre of
// bus/inproc, where the subject is self-declared — is denied and journaled as
// a task_events UNAUTHORIZED row whose payload carries the subject worker,
// the body worker, the op and the epoch. The fenced store statement is never
// reached.
func TestCoordinatorJournalsUnauthorizedMismatch(t *testing.T) {
	f := newFx(t)
	id := f.submit("job", true, 3)
	f.cycle()

	// Publish on A's lane (subject worker A) with a body claiming worker B.
	raw, err := proto.Marshal(&fabricv0.Complete{
		TaskId: id, Epoch: 1, WorkerId: "B",
		Outcome: &fabricv0.Complete_Result{Result: []byte("forged")},
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := f.bus.Request(f.ctx, bus.SubjComplete("home", "A"), raw, 5*time.Second)
	if err != nil {
		t.Fatalf("mismatched complete request: %v", err)
	}
	var werr fabricv0.Error
	if err := proto.Unmarshal(rb, &werr); err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	if werr.GetCode() != "UNAUTHORIZED" {
		t.Fatalf("denial code = %q, want UNAUTHORIZED", werr.GetCode())
	}

	// The denial is journaled under the task, with the Tier 1 payload fields.
	evs, err := f.st.Events(id, 0)
	if err != nil {
		t.Fatal(err)
	}
	var row *store.Event
	for i := range evs {
		if evs[i].Type == "UNAUTHORIZED" {
			row = &evs[i]
		}
	}
	if row == nil {
		t.Fatalf("no UNAUTHORIZED row in the task journal; events = %+v", evs)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
		t.Fatalf("payload %q: %v", row.Payload, err)
	}
	if payload["subject_worker"] != "A" || payload["body_worker"] != "B" ||
		payload["op"] != "complete" || payload["epoch"] != float64(1) {
		t.Fatalf("UNAUTHORIZED payload = %v, want {subject_worker:A body_worker:B op:complete epoch:1}",
			payload)
	}

	// The statement was denied: the task was never committed by the forged
	// Complete (it never even ran — no worker was ever placed).
	task := f.get(id)
	if task.State == "succeeded" || task.Result != nil {
		t.Fatalf("task state = %q result = %v after a denied Complete; the fence was bypassed",
			task.State, task.Result)
	}
}

// TestWorkerCannotReadAnotherWorkersJournal is the read half of the same gate,
// and the one place the per-worker subject permission cannot help. B forges
// nothing: it asks on B's own lane, with a body that truthfully says B, for
// the journal of a task A is running. The server permits the publish (it is
// B's lane) and checkWorker passes (subject == body == B), so §9.4 Tier 0 and
// Tier 1 both wave it through — every enrolled worker in the cell would be
// able to read every task's ledger, and a ledger holds block reasons, tool
// arguments and the run's whole transcript. Only the lease check refuses it.
//
// The refusal has to leak nothing: no rows, and no task state either, since
// "blocked: reboot prod-db" is itself the sensitive part. It is journaled
// under the task that was reached for, so the probe is on the record.
func TestWorkerCannotReadAnotherWorkersJournal(t *testing.T) {
	f := newAuthNet(t)
	block := make(chan struct{})
	f.addNode("A", map[string]string{"model": "a"}, block)
	f.addNode("B", map[string]string{"model": "b"}, nil)
	f.waitWorkers(2)

	id := f.submit("job", map[string]string{"model": "a"})
	f.waitState(id, "running")
	task, err := f.st.Get(id)
	if err != nil {
		t.Fatal(err)
	}

	ncB, errsB := forgeConn(t, f.url, credsFile(t, f.a, "B", enroll.WorkerPermissions("home", "B", testWorkerID("B"))))
	raw, err := proto.Marshal(&fabricv0.RunRead{
		TaskId: id, Epoch: task.LeaseEpoch, WorkerId: testWorkerID("B"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := ncB.Request(bus.SubjRunRead("home", testWorkerID("B")), raw, 5*time.Second)
	if err != nil {
		t.Fatalf("B's read of A's task on B's own lane: %v", err)
	}
	select {
	case err := <-errsB:
		t.Fatalf("the server refused B's own lane (%v); this test must reach the coordinator "+
			"to prove the permission tier cannot see a cross-task read", err)
	default:
	}

	var reply fabricv0.RunReadReply
	if err := proto.Unmarshal(rb.Data, &reply); err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	if reply.GetEventsJson() != "" {
		t.Fatalf("A's journal came back to B: %q", reply.GetEventsJson())
	}
	if reply.GetTaskState() != "" || reply.GetBlockReason() != "" {
		t.Fatalf("A's task state leaked to B: state=%q block_reason=%q",
			reply.GetTaskState(), reply.GetBlockReason())
	}
	var werr fabricv0.Error
	if err := protojson.Unmarshal([]byte(reply.GetError()), &werr); err != nil {
		t.Fatalf("reply error %q: %v", reply.GetError(), err)
	}
	if werr.GetCode() != "UNAUTHORIZED" {
		t.Fatalf("denial code = %q, want UNAUTHORIZED", werr.GetCode())
	}
	if got := f.events(id, "UNAUTHORIZED"); got != 1 {
		t.Fatalf("UNAUTHORIZED rows under A's task = %d, want 1: the probe is not on the record", got)
	}

	// Same lane, but now the body lies: B claims to be A, who really does
	// hold this lease. The lease check alone would wave this through — the
	// worker_id it compares is the one the body supplied — so this is the
	// half checkWorker holds, on the read lane as on every write lane.
	raw, err = proto.Marshal(&fabricv0.RunRead{
		TaskId: id, Epoch: task.LeaseEpoch, WorkerId: testWorkerID("A"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err = ncB.Request(bus.SubjRunRead("home", testWorkerID("B")), raw, 5*time.Second)
	if err != nil {
		t.Fatalf("B's read claiming to be A: %v", err)
	}
	reply.Reset()
	if err := proto.Unmarshal(rb.Data, &reply); err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	if reply.GetEventsJson() != "" {
		t.Fatalf("A's journal came back to B on a body claiming A: %q", reply.GetEventsJson())
	}
	werr.Reset()
	if err := protojson.Unmarshal([]byte(reply.GetError()), &werr); err != nil {
		t.Fatalf("reply error %q: %v", reply.GetError(), err)
	}
	if werr.GetCode() != "UNAUTHORIZED" {
		t.Fatalf("denial code = %q for a forged body, want UNAUTHORIZED", werr.GetCode())
	}
	if got := f.events(id, "UNAUTHORIZED"); got != 2 {
		t.Fatalf("UNAUTHORIZED rows under A's task = %d, want 2 (one per probe)", got)
	}

	// The lane is not closed, only the reader is gated: A's own attempt has
	// been reading and writing its own journal throughout, and finishes.
	close(block)
	f.waitState(id, "succeeded")
}
