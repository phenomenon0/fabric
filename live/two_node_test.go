//go:build live

package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/worker"
)

const (
	// omenAddr is the address the Mac dials. Not 127.0.0.1: the coordinator
	// has to be reachable from another machine for any of this to be a
	// two-node test at all, and binding loopback would make the suite pass
	// against one.
	//
	// Tailscale rather than omen's LAN address (10.0.0.22), which the same
	// binary cannot reach at all: macOS 15+ gates local-network access per
	// executable, and a worker scp'd in and started over ssh has nobody to
	// grant it, so every dial to a 10.0.0.0/24 peer fails with EHOSTUNREACH
	// while /usr/bin/nc from the same shell connects. Traffic over the
	// tailnet is not "local network" and is not gated — which is also §9.4's
	// v0 trust boundary, and the address §9.3's own example names.
	omenAddr = "100.108.6.13"
	macAddr  = "depths-mac"
	mlxURL   = "http://127.0.0.1:8090" // on the Mac only; it does not listen on the LAN
	swapURL  = "http://127.0.0.1:8080" // llama-swap, on omen

	// cellName is not "home": these tests start an embedded NATS server and a
	// coordinator lease, and running them in the cell a real fabricd uses
	// would have them fight over coord.home.
	liveCell = "live"

	// liveQueue is `agents` for its max_running of 8 (§7's table), which is two
	// nodes' worth of the workers' default concurrency. `batch` caps at 2 and
	// would serialise the whole suite through one node at a time — measuring
	// the queue's limit rather than the fleet's throughput.
	liveQueue = "agents"

	// maxTokens keeps one generation to about a second on either node. §17
	// row 2 asks for tok/s and exactly-once, not for long answers.
	maxTokens = 32
)

// prompt is deliberately trivial and identical for every task: what is being
// measured is placement and throughput, not the model.
const prompt = "Reply with one short sentence about the sea."

type fleet struct {
	f       *fabric.Fabric
	db      *sql.DB // read-only pool over the coordinator's ledger
	mac     Host
	macArgs []string

	macModel, omenModel string
}

// TestTwoNodes is BLUEPRINT §17 row 2. The three sub-tests are the three rows
// of its exit criteria: work lands on the node that advertised the model asked
// for, a killed node's work is re-placed exactly once, and a node that freezes
// long enough to lose its lease cannot commit the result it comes back with.
func TestTwoNodes(t *testing.T) {
	fl := setup(t)

	t.Run("placement", fl.placement)
	t.Run("crash", fl.crash)
	t.Run("stall", fl.stall)
}

func setup(t *testing.T) *fleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight. Each of these is a t.Fatal rather than a skip: the suite has
	// exactly one job, and a green run that quietly checked nothing is worse
	// than a red one.
	if ln, err := net.Listen("tcp", "0.0.0.0:4222"); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port 4222 is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", err, out)
	} else {
		ln.Close()
	}
	if out, err := exec.Command("curl", "-sf", "--max-time", "5", swapURL+"/running").CombinedOutput(); err != nil {
		t.Fatalf("omen: curl -sf %s/running: %v: %s", swapURL, err, out)
	}
	mac := Host{Addr: macAddr}
	mac.Run(t, "curl -sf --max-time 5 "+mlxURL+"/v1/models > /dev/null")
	mac.Idle(t)

	// One binary per node, built here. CGO_ENABLED=0 is not a preference: the
	// Mac has no Go toolchain, so the only way a darwin/arm64 worker exists is
	// cross-compilation, and cgo would make that need a cross linker.
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, "fabric-worker-darwin-arm64"))
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, "fabric-worker-linux-amd64"))

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: 4222,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:4222: %v", err)
	}
	dbPath := filepath.Join(dir, "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b,
	})
	if err != nil {
		b.Close()
		t.Fatalf("fabric.Open (coordinator): %v", err)
	}
	t.Cleanup(func() { f.Close(); b.Close() })

	// A second, read-only pool over the same file. Every assertion below reads
	// the ledger rather than the test's own memory of what it submitted: the
	// question §17 asks is what the coordinator recorded, and a test that
	// answered from its own bookkeeping could not see a double commit at all.
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	fl := &fleet{f: f, db: db, mac: mac}

	// omen's worker: llama-swap owns this GPU, so the node declares the VRAM
	// the adapter is allowed to book against it (§8.3 — capacity a node does
	// not declare is capacity placement refuses to use).
	startLocal(t, omenBin, filepath.Join(dir, "omen-worker.log"),
		"-nats", "nats://"+omenAddr+":4222", "-cell", liveCell, "-node", "omen",
		"-adapters", "llamaswap", "-resources", "vram_bytes=24GiB")

	fl.macArgs = []string{
		"-nats", "nats://" + omenAddr + ":4222", "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "openai", "-openai.base", mlxURL, "-openai.server", "mlx",
	}
	mac.Send(t, macBin)
	// Registered before Start so it also runs if Start itself fails halfway.
	t.Cleanup(func() { mac.Stop(t); mac.Idle(t) })
	mac.Start(t, fl.macArgs...)

	// 15 s of real time for both adverts. Nothing below can be interpreted
	// without them: which model each node holds is read from the advert, never
	// hardcoded, because the whole placement assertion is "the node that ran it
	// is the node that said it could".
	deadline := time.Now().Add(15 * time.Second)
	fl.macModel = fl.advertised(t, "depths-mac", deadline)
	fl.omenModel = fl.advertised(t, "omen", deadline)
	if fl.macModel == fl.omenModel {
		t.Fatalf("both nodes advertise %q; the placement assertion cannot tell them apart", fl.macModel)
	}
	t.Logf("fleet: depths-mac=%s omen=%s", fl.macModel, fl.omenModel)
	return fl
}

// ---- (a) placement -------------------------------------------------------

// placement is row 2's first claim: 100 tasks, half constrained to each node's
// model, all landing on the node that advertised it. The constraint is an
// attribute on the submit and nothing else — no Prefer, no node name — so what
// is being checked is §8's filter, not the test's ability to address a machine.
func (fl *fleet) placement(t *testing.T) {
	const per = 50
	want := map[string]string{}
	var ids []fabric.TaskID
	for _, m := range []struct{ model, node string }{{fl.macModel, "depths-mac"}, {fl.omenModel, "omen"}} {
		for _, id := range fl.submit(t, m.model, per) {
			want[string(id)] = m.node
			ids = append(ids, id)
		}
	}
	started := time.Now()
	fl.awaitAll(t, ids, 10*time.Minute)
	t.Logf("placement: %d tasks finished in %.1fs", len(ids), time.Since(started).Seconds())

	type agg struct {
		done   int
		tokens int64
		runMS  int64
		first  int64
		last   int64
	}
	by := map[string]*agg{}
	for _, id := range ids {
		o := fl.outcome(t, id)
		if o.node != want[string(id)] {
			t.Errorf("task %s asked for model %s and ran on %s, not %s: placement ignored the constraint",
				id, fl.modelOf(want[string(id)]), o.node, want[string(id)])
		}
		a := by[o.node]
		if a == nil {
			a = &agg{first: o.assignedAt}
			by[o.node] = a
		}
		a.done++
		a.tokens += int64(o.tokens)
		a.runMS += o.runMS
		a.first = min(a.first, o.assignedAt)
		a.last = max(a.last, o.completedAt)
	}
	for _, node := range []string{"depths-mac", "omen"} {
		a := by[node]
		if a == nil {
			t.Fatalf("%s completed none of its %d tasks", node, per)
		}
		if a.done != per {
			t.Fatalf("%s completed %d of %d tasks", node, a.done, per)
		}
		// tok/s over the node's own busy seconds, not over wall time: the two
		// nodes run concurrently, so wall-clock throughput would be a fact
		// about the queue's max_running and not about the hardware.
		t.Logf("placement: node=%s completed=%d wall=%.1fs busy=%.1fs completion_tokens=%d tok/s=%.1f",
			node, a.done, float64(a.last-a.first)/1000, float64(a.runMS)/1000,
			a.tokens, float64(a.tokens)/(float64(a.runMS)/1000))
		if a.tokens == 0 {
			t.Errorf("%s reported no completion tokens at all; the usage §8.5 prices work with is missing", node)
		}
	}
}

// ---- (b) crash -----------------------------------------------------------

// crash is Invariant I with a real SIGKILL: a node that dies mid-flight must
// have its leases reaped on the coordinator's clock, stop being a placement
// candidate, and — once it is back — leave every task with exactly one
// COMPLETED. One is the whole point: the failure this guards against is the
// same prompt being billed, run and committed twice.
func (fl *fleet) crash(t *testing.T) {
	const n = 20
	ids := fl.submit(t, fl.macModel, n)
	fl.awaitRunning(t, ids, 3, 90*time.Second)

	pid := fl.mac.Pid(t)
	killed := time.Now()
	fl.mac.Signal(t, "KILL")
	t.Logf("crash: sent kill -9 to depths-mac worker pid %d", pid)
	// Watched from the moment of the kill, in parallel with the reap below:
	// the two deadlines are both measured from the kill and the reap is the
	// longer of them, so waiting for one before starting to watch for the
	// other would report the sum and call §6's 15 s a 33 s failure.
	dead := fl.watchDead("depths-mac", 60*time.Second)

	reapAt := fl.awaitEvent(t, ids, "LEASE_EXPIRED", sched.LeaseTTL+2*sched.CycleEvery+30*time.Second)
	reap := reapAt.Sub(killed)
	t.Logf("crash: first lease reaped %.1fs after the kill (LeaseTTL %s, cycle %s)",
		reap.Seconds(), sched.LeaseTTL, sched.CycleEvery)
	// The lower bound is the invariant, not the upper one: a lease renewed at
	// most RenewEvery before the kill still has LeaseTTL-RenewEvery left, and
	// reaping sooner than that would mean the coordinator can steal an attempt
	// from a worker that is merely slow — which is how the same task ends up
	// running twice.
	if floor := sched.LeaseTTL - worker.RenewEvery; reap < floor {
		t.Errorf("a lease was reaped %.1fs after the kill, sooner than the %s a live worker is guaranteed",
			reap.Seconds(), floor)
	}
	if ceil := sched.LeaseTTL + 2*sched.CycleEvery; reap > ceil {
		t.Errorf("the first reap took %.1fs, past the %s §16 budgets for lease expiry plus a cycle",
			reap.Seconds(), ceil)
	}

	deadAt, ok := <-dead
	if !ok {
		t.Fatal("depths-mac never stopped heartbeating after it was killed")
	}
	drop := deadAt.Sub(killed)
	t.Logf("crash: depths-mac stopped counting for placement %.1fs after the kill (WorkerDeadAfter %s)",
		drop.Seconds(), sched.WorkerDeadAfter)
	// A second of slack over the 15 s: this is a polled observation, not the
	// coordinator's own timestamp, so it can only ever be late.
	if drop > sched.WorkerDeadAfter+time.Second {
		t.Errorf("depths-mac was still a placement candidate %.1fs after it died, past §6's %s",
			drop.Seconds(), sched.WorkerDeadAfter)
	}

	fl.mac.Start(t, fl.macArgs...)
	fl.awaitAll(t, ids, 10*time.Minute)

	reaped := 0
	for _, id := range ids {
		o := fl.outcome(t, id)
		if o.node != "depths-mac" {
			t.Errorf("task %s ran on %s; only depths-mac advertises %s", id, o.node, fl.macModel)
		}
		if o.expired > 1 {
			t.Errorf("task %s was reaped %d times; a worker that died once must cost one attempt",
				id, o.expired)
		}
		reaped += o.expired
	}
	t.Logf("crash: %d/%d tasks survived the kill, %d attempts reaped, one COMPLETED each",
		len(ids), n, reaped)
	if reaped == 0 {
		t.Error("no attempt was reaped at all, so the kill landed after every task had committed " +
			"and this run proved nothing about re-placement")
	}
}

// ---- (c) stall -----------------------------------------------------------

// stall is §16's red team with real signals: a worker frozen past its lease
// comes back holding a finished result for an attempt the coordinator has
// already given away. Committing it would be the double commit Invariant I
// exists to prevent, so the late Complete must be refused with LEASE_LOST and
// the task's real COMPLETED must carry a later epoch.
//
// SIGSTOP rather than a network partition because it is the honest version of
// the failure: the process keeps its lease, its socket and its half-finished
// HTTP response, and simply stops being scheduled — which is what a swapping
// machine or a paused VM actually does.
func (fl *fleet) stall(t *testing.T) {
	const n = 5
	ids := fl.submit(t, fl.macModel, n)
	fl.awaitRunning(t, ids, 1, 90*time.Second)

	before := len(fl.mac.Log(t))
	fl.mac.Signal(t, "STOP")
	frozen := sched.LeaseTTL + sched.CycleEvery + 5*time.Second
	t.Logf("stall: SIGSTOP sent to the depths-mac worker; holding it for %s", frozen)
	time.Sleep(frozen)
	fl.mac.Signal(t, "CONT")

	fl.awaitAll(t, ids, 10*time.Minute)

	tail := fl.mac.Log(t)[before:]
	stalled := 0
	for _, id := range ids {
		o := fl.outcome(t, id)
		if o.expired == 0 {
			continue
		}
		stalled++
		// The frozen worker came back holding a finished answer for an attempt
		// that had already been given away, and it has to have been refused.
		if !leaseLost(tail, string(id)) {
			t.Errorf("task %s lost its lease during the freeze but the depths-mac worker never "+
				"recorded a LEASE_LOST for it, so its stale result may have been committed; "+
				"its log for this sub-test was:\n%s", id, tail)
		}
		if o.epoch <= o.expiredEpoch {
			t.Errorf("task %s committed at epoch %d, not past the reaped attempt's epoch %d: "+
				"the frozen worker's result was the one that won",
				id, o.epoch, o.expiredEpoch)
		}
	}
	if stalled == 0 {
		t.Fatal("no attempt lost its lease during the freeze, so nothing about the late Complete was tested")
	}
	t.Logf("stall: %d/%d tasks lost an attempt to the freeze; every one committed at a later epoch, "+
		"exactly one COMPLETED each", stalled, n)
}

// leaseLost reports whether the worker's log says this task's late Complete
// was refused. There are two ways it can read, and both are the same property:
// the worker may notice its own lease is gone before it reports (the "no
// longer holds" line, §16's worker-side expiry), or it may report and have
// store.Commit's fence refuse it, which comes back as an error whose code is
// LEASE_LOST. Which of the two a real freeze produces depends on whether the
// renew ticker or the finished handler runs first on the thawed process, so
// pinning one of them would make this test a coin toss.
func leaseLost(log, id string) bool {
	for _, line := range strings.Split(log, "\n") {
		if !strings.Contains(line, id) {
			continue
		}
		if strings.Contains(line, "LEASE_LOST") || strings.Contains(line, "no longer holds") {
			return true
		}
	}
	return false
}

// ---- fleet helpers -------------------------------------------------------

func (fl *fleet) modelOf(node string) string {
	if node == "omen" {
		return fl.omenModel
	}
	return fl.macModel
}

// submit enqueues n identical generations constrained to one model. The
// constraint is the only thing that differs between the two halves of the
// placement batch.
func (fl *fleet) submit(t *testing.T, model string, n int) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), fl.f, "llm.generate",
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: prompt}},
				Model:     model,
				MaxTokens: maxTokens,
			},
			fabric.Queue(liveQueue), fabric.Attr("model", model))
		if err != nil {
			t.Fatalf("submit %d for %s: %v", i, model, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// advertised is the model a node says it is holding, read from the advert in
// the ledger. Polled rather than assumed: a worker's first heartbeat is a
// round trip away, and hardcoding the name would make the placement assertion
// a tautology.
func (fl *fleet) advertised(t *testing.T, node string, deadline time.Time) string {
	t.Helper()
	for {
		var blob []byte
		err := fl.db.QueryRow(
			`SELECT advert FROM workers WHERE node=? ORDER BY last_heartbeat_at DESC LIMIT 1`,
			node).Scan(&blob)
		if err == nil {
			var ad fabricv0.Advert
			if err := proto.Unmarshal(blob, &ad); err != nil {
				t.Fatalf("%s advert: %v", node, err)
			}
			for _, c := range ad.GetCaps() {
				if c.GetName() == "llm.generate" && c.GetAttrs()["loaded"] == "true" {
					return c.GetAttrs()["model"]
				}
			}
		} else if err != sql.ErrNoRows {
			t.Fatalf("reading %s's advert: %v", node, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never advertised a loaded llm.generate model; its worker log:\n%s",
				node, fl.mac.Log(t))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// outcome is what the ledger says happened to one task.
type outcome struct {
	node                    string
	epoch, expiredEpoch     int64
	assignedAt, completedAt int64
	runMS                   int64
	tokens                  uint32
	expired                 int
}

// outcome reconstructs a task's history from the journal, and it is where
// "exactly once" is actually checked: two COMPLETED rows for one task is the
// double commit §17 row 2 forbids, and it is visible nowhere else.
//
// The winner has to be found by epoch rather than by lease_owner, because
// Commit NULLs the owner column — the only surviving record of which worker
// ran the attempt that counted is the ASSIGNED event stamped with the same
// epoch as the COMPLETED one.
func (fl *fleet) outcome(t *testing.T, id fabric.TaskID) outcome {
	t.Helper()
	var o outcome
	var state string
	var errJSON sql.NullString
	var result []byte
	var ref sql.NullString
	if err := fl.db.QueryRow(`SELECT state, error_json, result, result_ref FROM tasks WHERE task_id=?`,
		string(id)).Scan(&state, &errJSON, &result, &ref); err != nil {
		t.Fatalf("task %s: %v", id, err)
	}
	if state != "succeeded" {
		t.Fatalf("task %s ended %s: %s", id, state, errJSON.String)
	}
	if ref.Valid && ref.String != "" {
		t.Fatalf("task %s spilled its result to the CAS; a %d-token reply should be inline", id, maxTokens)
	}

	rows, err := fl.db.Query(`SELECT type, ts, epoch, payload_json FROM task_events WHERE task_id=? ORDER BY seq`,
		string(id))
	if err != nil {
		t.Fatalf("journal of %s: %v", id, err)
	}
	defer rows.Close()
	assigned := map[int64]struct {
		worker string
		ts     int64
	}{}
	started := map[int64]int64{}
	completed := 0
	for rows.Next() {
		var typ string
		var ts, epoch int64
		var payload sql.NullString
		if err := rows.Scan(&typ, &ts, &epoch, &payload); err != nil {
			t.Fatalf("journal of %s: %v", id, err)
		}
		switch typ {
		case "ASSIGNED":
			var p struct {
				Worker string `json:"worker"`
			}
			json.Unmarshal([]byte(payload.String), &p)
			assigned[epoch] = struct {
				worker string
				ts     int64
			}{p.Worker, ts}
		case "STARTED":
			started[epoch] = ts
		case "LEASE_EXPIRED":
			o.expired++
			o.expiredEpoch = epoch
		case "COMPLETED":
			completed++
			o.epoch, o.completedAt = epoch, ts
		}
	}
	if completed != 1 {
		t.Fatalf("task %s has %d COMPLETED events; §17 row 2 allows exactly one", id, completed)
	}
	a, ok := assigned[o.epoch]
	if !ok {
		t.Fatalf("task %s completed at epoch %d with no ASSIGNED at that epoch", id, o.epoch)
	}
	o.node, o.assignedAt = strings.SplitN(a.worker, "/", 2)[0], a.ts
	if s, ok := started[o.epoch]; ok {
		o.runMS = o.completedAt - s
	}
	var reply fabricv0.GenerateReply
	if err := proto.Unmarshal(result, &reply); err != nil {
		t.Fatalf("task %s reply: %v", id, err)
	}
	o.tokens = reply.GetUsage().GetCompletionTokens()
	if o.tokens == 0 {
		t.Errorf("task %s succeeded reporting zero completion tokens; nothing was actually generated", id)
	}
	return o
}

// awaitAll waits for every task to reach a terminal state.
func (fl *fleet) awaitAll(t *testing.T, ids []fabric.TaskID, budget time.Duration) {
	t.Helper()
	in, args := inClause(ids)
	deadline := time.Now().Add(budget)
	for {
		var done int
		if err := fl.db.QueryRow(`SELECT count(*) FROM tasks WHERE task_id IN `+in+
			` AND finalized_at IS NOT NULL`, args...).Scan(&done); err != nil {
			t.Fatalf("counting finished tasks: %v", err)
		}
		if done == len(ids) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d tasks finished within %s; states: %v",
				done, len(ids), budget, fl.states(t, ids))
		}
		time.Sleep(time.Second)
	}
}

// awaitRunning waits until at least n of the tasks are executing on a worker,
// which is the moment a kill or a freeze has something to interrupt.
func (fl *fleet) awaitRunning(t *testing.T, ids []fabric.TaskID, n int, budget time.Duration) {
	t.Helper()
	in, args := inClause(ids)
	deadline := time.Now().Add(budget)
	for {
		var running int
		if err := fl.db.QueryRow(`SELECT count(*) FROM tasks WHERE task_id IN `+in+
			` AND state='running'`, args...).Scan(&running); err != nil {
			t.Fatalf("counting running tasks: %v", err)
		}
		if running >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d tasks were running within %s; states: %v",
				running, n, budget, fl.states(t, ids))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// awaitEvent returns when one of the tasks first records an event of the given
// type, and reports the coordinator's own timestamp for it.
func (fl *fleet) awaitEvent(t *testing.T, ids []fabric.TaskID, typ string, budget time.Duration) time.Time {
	t.Helper()
	in, args := inClause(ids)
	args = append(args, typ)
	deadline := time.Now().Add(budget)
	for {
		var ts sql.NullInt64
		if err := fl.db.QueryRow(`SELECT min(ts) FROM task_events WHERE task_id IN `+in+
			` AND type=?`, args...).Scan(&ts); err != nil {
			t.Fatalf("looking for %s: %v", typ, err)
		}
		if ts.Valid {
			return time.UnixMilli(ts.Int64)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s event within %s; states: %v", typ, budget, fl.states(t, ids))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// watchDead reports, on the returned channel, the moment a node's last
// heartbeat becomes old enough that placement stops considering it (§6), and
// closes the channel without a value if that never happens inside the budget.
//
// It reads last_heartbeat_at rather than the row's existence: the row survives
// for workerRetention so an operator can still see what died, and the
// timestamp is what §8 filters on. It runs in a goroutine because the caller
// has another clock to watch at the same time, which is also why it reports
// failure over the channel instead of calling t.Fatal off the test goroutine.
func (fl *fleet) watchDead(node string, budget time.Duration) <-chan time.Time {
	out := make(chan time.Time, 1)
	deadline := time.Now().Add(budget)
	go func() {
		defer close(out)
		for {
			var hb sql.NullInt64
			if err := fl.db.QueryRow(`SELECT max(last_heartbeat_at) FROM workers WHERE node=?`,
				node).Scan(&hb); err != nil {
				return
			}
			now := time.Now()
			if !hb.Valid || now.Sub(time.UnixMilli(hb.Int64)) > sched.WorkerDeadAfter {
				out <- now
				return
			}
			if now.After(deadline) {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
	}()
	return out
}

func (fl *fleet) states(t *testing.T, ids []fabric.TaskID) map[string]int {
	t.Helper()
	in, args := inClause(ids)
	rows, err := fl.db.Query(`SELECT state, count(*) FROM tasks WHERE task_id IN `+in+` GROUP BY state`, args...)
	if err != nil {
		t.Fatalf("counting states: %v", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			t.Fatalf("counting states: %v", err)
		}
		out[s] = n
	}
	return out
}

func inClause(ids []fabric.TaskID) (string, []any) {
	q := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		q[i], args[i] = "?", string(id)
	}
	return "(" + strings.Join(q, ",") + ")", args
}

// ---- process helpers -----------------------------------------------------

func build(t *testing.T, goos, goarch, out string) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "build", "-o", out, "./cmd/fabric-worker")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS="+goos, "GOARCH="+goarch, "CGO_ENABLED=0")
	if o, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s/%s fabric-worker: %v: %s", goos, goarch, err, o)
	}
	return out
}

// startLocal runs omen's worker as a real child process rather than in this
// one. It is the same binary the Mac runs, dialing the same address over the
// same bus: a worker embedded in the test process would share the coordinator's
// memory and prove nothing about two nodes.
func startLocal(t *testing.T, bin, logPath string, args ...string) {
	t.Helper()
	lf, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		lf.Close()
		t.Fatalf("starting omen's worker: %v", err)
	}
	t.Cleanup(func() {
		cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cmd.Process.Kill()
		}
		lf.Close()
	})
}
