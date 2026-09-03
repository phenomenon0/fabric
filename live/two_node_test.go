//go:build live

package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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

	// liveQueue is `agents` for its max_running of 8 (§7's table), which is two
	// nodes' worth of the workers' default concurrency. `batch` caps at 2 and
	// would serialise the whole suite through one node at a time — measuring
	// the queue's limit rather than the fleet's throughput.
	liveQueue = "agents"

	// maxTokens keeps one generation to about a second on either node. §17
	// row 2 asks for tok/s and exactly-once, not for long answers.
	maxTokens = 32

	// injectTokens is what the crash and stall batches ask for instead.
	//
	// Those two sub-tests have to land a signal *while* an attempt is holding a
	// lease, and the signal costs an ssh round trip to a machine over Tailscale
	// — a couple of hundred milliseconds that nothing in the test controls.
	// Under maxTokens the depths-mac model answers `prompt` in about a dozen
	// tokens and is done inside a second, so whether the kill or the freeze hit
	// anything at all was a coin toss, and a miss was reported as the fabric
	// failing an invariant rather than as this suite losing a race with itself.
	// At the ~93 tok/s that node measures single-stream, 512 tokens is about
	// 5.5 s: an order of magnitude more window than the round trip.
	injectTokens = 512
)

// prompt is deliberately trivial and identical for every task: what is being
// measured is placement and throughput, not the model.
const prompt = "Reply with one short sentence about the sea."

// longPrompt is prompt's opposite, and it is what makes injectTokens mean
// anything: max_tokens is a ceiling, not a target, and under the short prompt
// depths-mac's model said what it had to say in about a dozen tokens and
// stopped — raising the ceiling bought no extra window at all, which is
// exactly how the first run of this suite came back with "nothing was in
// flight when the signal landed". This one is answered until it is cut off.
const longPrompt = "Write a long, detailed description of the sea. Do not stop early."

type fleet struct {
	f       *fabric.Fabric
	db      *sql.DB // read-only pool over the coordinator's ledger
	mac     Host
	macArgs []string
	// omenLog is where the local worker's output goes. Kept on the struct
	// because the half of the setup most likely to fail — llama-swap not
	// answering, a -resources typo, a worker that exits at startup — is omen's,
	// and a failure about omen that prints the Mac's log names the wrong
	// machine.
	omenLog string
	// assigns is the coordinator's own placement log. The ledger cannot answer
	// the question it answers; see assignLog.
	assigns *assignLog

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
	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	// depths-mac gets MustIdle; omen needs the same precondition and cannot get
	// it from the port check above. A worker left behind by a previous run
	// keeps its NATS connection to a coordinator that is gone, so the port is
	// free, but it is still subscribed for node "omen" against the same cell
	// and still holds a llama-swap slot — the next run then has two omen
	// workers and the placement split it measures is meaningless.
	//
	// The pattern is this run's own binary name, so a worker belonging to a
	// suite running beside this one does not trip it. That one is in its own
	// cell and cannot answer for this run's node omen. It does share the GPU
	// behind llama-swap, which is contention rather than incorrectness, and
	// MustIdle logs the neighbours so the numbers below can be read for what
	// they are.
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	out, err := exec.Command("curl", "-sf", "--max-time", "5", swapURL+"/running").CombinedOutput()
	if err != nil {
		t.Fatalf("omen: curl -sf %s/running: %v: %s", swapURL, err, out)
	}
	// An idle llama-swap answers 200 with an empty list, and everything below
	// depends on it holding something: advertised() only accepts a capability
	// with loaded=true, so an unwarmed proxy fails 15 s later as "omen never
	// advertised a loaded model" — a true statement about a precondition the
	// suite neither establishes nor names, and one an operator can fix in five
	// seconds if told which one it is.
	if !hasReadyModel(out) {
		t.Fatalf("omen: llama-swap at %s holds no model in state \"ready\", so this node can advertise "+
			"no loaded llm.generate and half of the placement batch has nowhere to land.\n"+
			"GET /running said: %s\nwarm it first, e.g.:\n"+
			"  curl -s %s/v1/chat/completions -H 'content-type: application/json' "+
			`-d '{"model":"lfm2.5-2.6b","messages":[{"role":"user","content":"hi"}],"max_tokens":1}'`,
			swapURL, strings.TrimSpace(string(out)), swapURL)
	}
	mac := Host{Addr: macAddr}
	mac.Run(t, "curl -sf --max-time 5 "+mlxURL+"/v1/models > /dev/null")
	mac.MustIdle(t)

	// One binary per node, built here. CGO_ENABLED=0 is not a preference: the
	// Mac has no Go toolchain, so the only way a darwin/arm64 worker exists is
	// cross-compilation, and cgo would make that need a cross linker.
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
	dbPath := filepath.Join(dir, "fabric.db")
	assigns := &assignLog{Handler: slog.Default().Handler(), rec: &assignRecs{}}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b,
		Log: slog.New(assigns),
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

	fl := &fleet{f: f, db: db, mac: mac, omenLog: filepath.Join(dir, "omen-worker.log"), assigns: assigns}

	// The same cleanliness assertion depths-mac gets, for omen. Registered
	// before startLocal so it runs after startLocal's own SIGTERM: a worker
	// that ignored the signal would hold a llama-swap slot and answer for node
	// omen in the next run, where the port preflight still passes because the
	// coordinator is the process that went away.
	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})

	// omen's worker: llama-swap owns this GPU, so the node declares the VRAM
	// the adapter is allowed to book against it (§8.3 — capacity a node does
	// not declare is capacity placement refuses to use).
	startLocal(t, omenBin, fl.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen",
		"-adapters", "llamaswap", "-resources", "vram_bytes=24GiB")

	fl.macArgs = []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "openai", "-openai.base", mlxURL, "-openai.server", "mlx",
	}
	mac.Send(t, macBin)
	// Registered before Start so it also runs if Start itself fails halfway.
	t.Cleanup(func() { mac.Stop(t); mac.Idle(t); mac.Purge(t) })
	mac.Start(t, fl.macArgs...)

	// 15 s of real time each. Nothing below can be interpreted without them:
	// which model each node holds is read from the advert, never hardcoded,
	// because the whole placement assertion is "the node that ran it is the
	// node that said it could".
	//
	// A budget per node, not one deadline shared by both: the Mac may need most
	// of its 15 s (cold ssh, a wifi wake — the reason sshTimeout is 30 s), and
	// under a shared deadline that left omen a second to appear and failed the
	// suite on omen for a delay that was the Mac's.
	var omenAll []string
	fl.macModel, _ = fl.advertised(t, "depths-mac", 15*time.Second, func() string { return fl.mac.Log(t) })
	fl.omenModel, omenAll = fl.advertised(t, "omen", 15*time.Second, fl.omenWorkerLog)
	if fl.macModel == fl.omenModel {
		t.Fatalf("both nodes advertise %q; the placement assertion cannot tell them apart", fl.macModel)
	}
	// Not just the resident names: the constrained half of the placement batch
	// selects with Attr("model", ...) alone, and omen advertises an instance per
	// configured model — the six cold ones included. If llama-swap is ever
	// configured with the id the mlx server serves, a task constrained to
	// macModel has two candidates, the crash sub-test re-places its batch onto
	// omen after the kill (paying a 40-60 s swap), and this suite reports the
	// fleet's config as "placement ignored the constraint".
	for _, m := range omenAll {
		if m == fl.macModel {
			t.Fatalf("omen advertises an llm.generate instance for %q as well (its models: %v), so a "+
				"submit constrained to depths-mac's model has two candidates and this suite cannot "+
				"attribute a placement to a node", fl.macModel, omenAll)
		}
	}
	t.Logf("fleet: depths-mac=%s omen=%s (omen also offers %v cold)", fl.macModel, fl.omenModel, omenAll)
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
		for _, id := range fl.submit(t, m.model, per, maxTokens, prompt) {
			want[string(id)] = m.node
			ids = append(ids, id)
		}
	}
	// The batch above can only exercise §8's *filter*: macModel and omenModel
	// each match a capability on exactly one worker, so scoring never chooses
	// between candidates and §8.1's +50 for `loaded` contributes nothing to the
	// result. §17 row 2a's criterion is about preference — tasks whose model is
	// resident land on the resident node — so it needs submits that name no
	// model at all: both workers are candidates, and each has to run the model
	// it advertised with loaded=true rather than one of the six cold instances
	// llama-swap also offers (which would be a real 40-60 s weight swap).
	const free = 10
	loose := fl.submitAny(t, free, maxTokens, prompt)
	ids = append(ids, loose...)

	started := time.Now()
	fl.awaitAll(t, ids, drainBudget)
	t.Logf("placement: %d tasks finished in %.1fs", len(ids), time.Since(started).Seconds())

	split := map[string]int{}
	for _, id := range loose {
		o := fl.outcome(t, id)
		split[o.node]++
		if o.model != fl.modelOf(o.node) {
			t.Errorf("an unconstrained task ran %s on %s, which advertised %s as its resident model: "+
				"§8 stopped preferring the loaded instance, so this placement paid a weight swap for "+
				"work that had a warm model to land on", o.model, o.node, fl.modelOf(o.node))
		}
	}
	t.Logf("placement: %d unconstrained tasks split %v, each on its node's resident model", free, split)
	// §17 row 2a is a claim about *choosing*, and a batch that all went to one
	// node cannot support it: the loop above passes vacuously for the node that
	// got nothing, so "every unconstrained task ran its node's resident model"
	// would be green on a fabric where §8 had stopped considering one of the
	// two workers entirely. Both nodes advertise a loaded model here, so both
	// have to be picked at least once.
	for _, node := range []string{"depths-mac", "omen"} {
		if split[node] == 0 {
			t.Errorf("none of the %d unconstrained tasks landed on %s (split %v), so §8 chose "+
				"between candidates only in one direction and row 2a's residency claim is untested "+
				"on that node", free, node, split)
		}
	}

	type agg struct {
		done   int
		tokens int64
		runMS  int64
		first  int64
		last   int64
	}
	by := map[string]*agg{}
	for _, id := range ids {
		if _, constrained := want[string(id)]; !constrained {
			continue // the unconstrained batch, checked above
		}
		o := fl.outcome(t, id)
		if o.node != want[string(id)] {
			t.Errorf("task %s asked for model %s and ran on %s, not %s: placement ignored the constraint",
				id, fl.modelOf(want[string(id)]), o.node, want[string(id)])
		}
		// Nothing is being killed or frozen in this sub-test, so a reap or a
		// second assignment here is not resilience — it is the fabric paying
		// twice for one answer on a healthy fleet, and §17 row 2's "re-placed
		// exactly once" is only meaningful if zero is the undisturbed number.
		if o.expired != 0 {
			t.Errorf("task %s lost %d lease(s) with both nodes healthy; nothing in this sub-test "+
				"interrupted a worker, so the lease was reaped from one that was still running it",
				id, o.expired)
		}
		if o.attempts != 1 {
			t.Errorf("task %s was assigned %d times on an undisturbed fleet; every attempt past the "+
				"first is a generation the fabric ran and threw away", id, o.attempts)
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
		//
		// busy/wall is what makes the two numbers readable side by side: it is
		// how much of the node's window it spent generating, so a low tok/s
		// that is really "this node was starved by the queue's max_running"
		// can be told from one that is really "this node is slow".
		wall := float64(a.last-a.first) / 1000
		busy := float64(a.runMS) / 1000
		// Two different quantities, so they get two names. tok/s_stream is
		// tokens over the summed STARTED->COMPLETED spans of the winning
		// epochs, which is §21's 2026-09-02 row for §17 2b's "per-node tok/s"
		// verbatim and the number that describes the hardware. tok/s_node is
		// tokens over the node's own window — a throughput diagnostic that
		// moves with the node's concurrency (depths-mac runs several at a time,
		// omen's llama-swap is -np 1) and with how the queue fed it, so it is
		// read alongside busy/wall, not reported as row 2b's figure.
		t.Logf("placement: node=%s completed=%d wall=%.1fs busy=%.1fs busy/wall=%.0f%% completion_tokens=%d tok/s_stream=%.1f tok/s_node=%.1f",
			node, a.done, wall, busy, 100*busy/wall, a.tokens,
			float64(a.tokens)/busy, float64(a.tokens)/wall)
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
	ids := fl.submit(t, fl.macModel, n, injectTokens, longPrompt)
	fl.awaitRunning(t, ids, "", 3, 90*time.Second)

	pid := fl.mac.Pid(t)
	// The worker_id, not the node name: §5.2 makes it "<node>.<boot_id>" so a
	// restarted process is a different worker. Read before the kill, because
	// after it the only trace of which process held these attempts is the
	// ASSIGNED events it is named in.
	doomed := fl.assignedWorkers(t, ids, "depths-mac")
	// The ids in flight at the instant of the kill, so a batch that finished
	// during the ssh round trip is reported as this test missing its window
	// rather than as the coordinator failing to reap.
	inflight := fl.runningIDs(t, ids, "")
	t0 := time.Now()
	fl.mac.Signal(t, "KILL")
	// killed is when the signal had certainly landed, not when it was sent:
	// the reap floor below is compared against it, and dating the kill from
	// before an ssh round trip over Tailscale would make every reap look that
	// much faster than it was — in the direction that turns a healthy fabric
	// into a floor violation.
	killed := time.Now()
	t.Logf("crash: sent kill -9 to depths-mac worker pid %d over ssh in %.1fs, %d task(s) in flight: %v",
		pid, killed.Sub(t0).Seconds(), len(inflight), inflight)
	if len(inflight) == 0 {
		t.Fatalf("nothing was running on depths-mac when the kill landed, so this run interrupted "+
			"no attempt and proves nothing; the batch of %d had already drained", n)
	}
	// Watched from the moment of the kill, in parallel with the reap below:
	// the two deadlines are both measured from the kill and the reap is the
	// longer of them, so waiting for one before starting to watch for the
	// other would report the sum and call §6's 15 s a 33 s failure.
	dead := fl.watchDead(t, "depths-mac", 60*time.Second)

	// Watched over the tasks that were actually in flight: a LEASE_EXPIRED
	// somewhere else in the batch would be a different event with a different
	// clock, and this measurement is "how long after this kill".
	reapAt := fl.awaitEvent(t, inflight, "LEASE_EXPIRED", killed, sched.LeaseTTL+2*sched.CycleEvery+30*time.Second)
	reap := reapAt.Sub(killed)
	t.Logf("crash: first lease reaped %.1fs after the kill (LeaseTTL %s, cycle %s)",
		reap.Seconds(), sched.LeaseTTL, sched.CycleEvery)
	// The lower bound is the invariant, not the upper one: a lease renewed at
	// most one worker tick before the kill still has LeaseTTL minus that tick
	// left, and reaping sooner than that would mean the coordinator can steal
	// an attempt from a worker that is merely slow — which is how the same task
	// ends up running twice.
	//
	// HeartbeatEvery, not RenewEvery: a worker's single ticker drives both the
	// advert and the renewal (fabric.go), so renewals land every 5 s and the
	// guarantee is the tighter 25 s. Using RenewEvery here would accept a reap
	// 5 s inside the window a live worker is promised.
	if floor := sched.LeaseTTL - worker.HeartbeatEvery; reap < floor {
		t.Errorf("a lease was reaped %.1fs after the kill, sooner than the %s a live worker is guaranteed",
			reap.Seconds(), floor)
	}
	// §17 row 1's own number — "kill -9 mid-task => task re-eligible in <= 35 s"
	// — and not LeaseTTL+2*CycleEvery (40 s), which is the looser arithmetic
	// bound. sched/redteam_test.go enforces 35 s on an injected clock; this is
	// the same rule against real hardware, and a coordinator that regressed to
	// 38 s would pass the arithmetic bound while violating the written
	// criterion.
	ceil := 35 * time.Second
	// The margin, not just the pass/fail: a run that reaps at 34.6 s is green
	// and one bad tick from red, and a number printed only when it fails is a
	// regression nobody sees coming.
	t.Logf("crash: reap margin %.1fs under §17 row 1's %s ceiling, %.1fs over the %s floor",
		(ceil - reap).Seconds(), ceil, (reap - (sched.LeaseTTL - worker.HeartbeatEvery)).Seconds(),
		sched.LeaseTTL-worker.HeartbeatEvery)
	if reap > ceil {
		t.Errorf("the first reap took %.1fs, past §17 row 1's %s for a killed node's work to be re-eligible",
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
	// And the other side of it, which the ceiling alone does not cover: the
	// worker heartbeated at most HeartbeatEvery before the kill, so the
	// earliest §6 may honestly call it dead is WorkerDeadAfter minus that tick.
	// Dropping sooner means a worker that was merely slow to heartbeat — a
	// wifi hiccup, a GC pause — loses its place in the fleet, which is the
	// failure the 15 s window exists to prevent and one a ceiling-only check
	// would call a fast, healthy fabric.
	if floor := sched.WorkerDeadAfter - worker.HeartbeatEvery; drop < floor {
		t.Errorf("depths-mac stopped counting for placement %.1fs after the kill, inside the %s its "+
			"last heartbeat had bought it: a live worker one late tick from the coordinator would be "+
			"dropped the same way", drop.Seconds(), floor)
	}

	// The assertion the drop-out timing above cannot make. watchDead recomputes
	// §8's own filter predicate over the same heartbeat column, so once the
	// process is dead its result is arithmetic: it proves the process stopped,
	// which the reap already proves, not that the coordinator stopped offering
	// it work. This does — a dead advert left as a placement candidate shows up
	// as an ASSIGNED naming a worker_id that had already gone stale.
	if len(doomed) == 0 {
		t.Fatalf("no ASSIGNED event names a depths-mac worker for the batch, so this sub-test cannot " +
			"tell whether the dead worker stopped being a placement candidate")
	}
	fl.mac.Start(t, fl.macArgs...)
	fl.awaitAll(t, ids, drainBudget)

	if n := fl.assignedAfter(t, ids, doomed, deadAt); n > 0 {
		t.Errorf("%d task(s) were assigned to %v after it stopped heartbeating at %s: §6 gives a worker "+
			"%s to be counted dead, and placement went on choosing this one",
			n, doomed, deadAt.Format(time.RFC3339), sched.WorkerDeadAfter)
	}
	// assignedAfter can only see assignments that *landed*: ASSIGNED is written
	// when the worker acks, so a coordinator that went on picking the corpse
	// every cycle leaves the ledger untouched — the assign fails, the task goes
	// back, and the count above is zero while the fleet burns a placement pass
	// per cycle on a machine that is not there. The coordinator's own log is
	// the only witness. The slack is one cycle: a pass that started just before
	// the advert went stale may still be choosing from that snapshot, and
	// CycleEvery is longer than the budget one pass gets.
	cutoff := deadAt.Add(sched.CycleEvery)
	if late := fl.assigns.since(cutoff, doomed); len(late) > 0 {
		t.Errorf("the coordinator was still trying to place work on %v %s after it went stale — %d "+
			"attempt(s), first %v: §8's filter kept a dead advert as a candidate",
			doomed, sched.CycleEvery, len(late), late[0])
	}

	reaped, inflightReaped := 0, 0
	was := map[fabric.TaskID]bool{}
	for _, id := range inflight {
		was[id] = true
	}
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
		if was[id] && o.expired > 0 {
			inflightReaped++
		}
	}
	t.Logf("crash: %d/%d tasks survived the kill, %d attempts reaped (%d of the %d in flight), "+
		"one COMPLETED each", len(ids), n, reaped, inflightReaped, len(inflight))
	// Over the in-flight set rather than the batch, because a reap somewhere
	// else in the batch would not be evidence that *this* kill was recovered
	// from. Not over all of it: the snapshot is one SQL read older than the
	// signal, so an attempt that committed inside the ssh round trip is
	// correctly not reaped, and demanding len(inflight) would fail the fabric
	// for finishing work fast. One is the claim §17 row 2 makes — a killed
	// lease is reaped and re-placed exactly once — and `o.expired > 1` above is
	// the other half of it, over every task.
	if inflightReaped == 0 {
		t.Errorf("none of the %d attempts in flight when the worker was killed recorded a "+
			"LEASE_EXPIRED; they committed with no reap at all, which is a result from a dead "+
			"process winning: %v", len(inflight), inflight)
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
	ids := fl.submit(t, fl.macModel, n, injectTokens, longPrompt)
	fl.awaitRunning(t, ids, "", 1, 90*time.Second)

	// The offset is taken from the file's size on the host, not from the
	// length of a copy pulled back here: the crash sub-test restarted this
	// worker with >> so the log is append-only across both, and slicing a
	// re-read string by a stale length silently reads the wrong window if
	// anything was written between the two reads.
	before := fl.mac.LogSize(t)
	inflight := fl.runningIDs(t, ids, "")
	// Before the signal, not after: a t.Fatal on the far side of a SIGSTOP
	// leaves the worker frozen, and Host.Stop's SIGTERM cannot be delivered to
	// a stopped process — cleanup would burn its whole liveness loop and only
	// the SIGKILL fallback would reap it.
	if len(inflight) == 0 {
		t.Fatalf("nothing was running on depths-mac when the freeze was about to land, so no attempt "+
			"was holding a lease to lose and the late-Complete path was never entered; the batch of "+
			"%d had already drained", n)
	}
	fl.mac.Signal(t, "STOP")
	frozen := sched.LeaseTTL + sched.CycleEvery + 5*time.Second
	t.Logf("stall: SIGSTOP sent to the depths-mac worker, %d task(s) in flight: %v; holding it for %s",
		len(inflight), inflight, frozen)
	time.Sleep(frozen)
	fl.mac.Signal(t, "CONT")

	fl.awaitAll(t, ids, drainBudget)

	tail := fl.mac.LogFrom(t, before)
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
		t.Fatalf("none of the %d attempts in flight when the worker froze lost its lease, so the late "+
			"Complete this sub-test exists to refuse was never attempted; the frozen tasks were %v "+
			"and the worker's log for the freeze was:\n%s", len(inflight), inflight, tail)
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
		// Both intended sites, and only those: worker.go's pre-drop ("no longer
		// holds") and a Complete the coordinator's fence refused. Not any line
		// carrying the code — "fabric/worker: start" also logs a LEASE_LOST when
		// store.Start refuses a *fresh* attempt whose epoch has already moved,
		// which is a benign race in the re-placement storm after a 45 s freeze
		// and is not the late Complete this sub-test exists to catch.
		if strings.Contains(line, "no longer holds") ||
			(strings.Contains(line, "fabric/worker: complete") && strings.Contains(line, "LEASE_LOST")) {
			return true
		}
	}
	return false
}

// ---- fleet helpers -------------------------------------------------------

// omenWorkerLog is the local worker's log, read the same way Host.Log reads a
// remote one: best effort, because it is only ever used to explain a failure
// that has already happened.
func (fl *fleet) omenWorkerLog() string {
	b, err := os.ReadFile(fl.omenLog)
	if err != nil {
		return "(no log at " + fl.omenLog + ": " + err.Error() + ")"
	}
	return string(b)
}

// hasReadyModel reads llama-swap's GET /running for a model it is actually
// holding. "running" is the endpoint's name for its whole table, including
// models it is still loading or has stopped, so the state is the field that
// matters — a `starting` entry is exactly the case this preflight exists to
// catch, since it advertises nothing yet.
func hasReadyModel(body []byte) bool {
	var out struct {
		Running []struct {
			Model string `json:"model"`
			State string `json:"state"`
		} `json:"running"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return false
	}
	for _, m := range out.Running {
		if m.Model != "" && m.State == "ready" {
			return true
		}
	}
	return false
}

func (fl *fleet) modelOf(node string) string {
	if node == "omen" {
		return fl.omenModel
	}
	return fl.macModel
}

// submit enqueues n identical generations constrained to one model. The
// constraint is the only thing that differs between the two halves of the
// placement batch; ask and tokens together are how long each one runs for,
// which is what differs between placement and the two injected-failure
// batches.
func (fl *fleet) submit(t *testing.T, model string, n, tokens int, ask string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), fl.f, "llm.generate",
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: ask}},
				Model:     model,
				MaxTokens: uint32(tokens),
			},
			fabric.Queue(liveQueue), fabric.Attr("model", model))
		if err != nil {
			t.Fatalf("submit %d for %s: %v", i, model, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// submitAny is submit without the model constraint: no Attr and no Model on the
// body, so §8 filters nothing out and both nodes are candidates. What the task
// runs on is then entirely score() and sched.CapOf's residency preference, and
// the adapter answers with the instance placement reserved (Invariant XI), so
// the reply's model names the capability §8 actually chose.
func (fl *fleet) submitAny(t *testing.T, n, tokens int, ask string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), fl.f, "llm.generate",
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: ask}},
				MaxTokens: uint32(tokens),
			}, fabric.Queue(liveQueue))
		if err != nil {
			t.Fatalf("unconstrained submit %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// advert is the latest advert a node has published, read from the ledger.
// false is "no row yet": a worker whose first heartbeat has not landed is a
// worker placement cannot use.
//
// One reader, because there were three (advertised here, awaitProbe and total
// in the four-node suite), each spelling its own SQL and its own error text for
// a corrupt advert — three chances to disagree about which row counts the day
// a stale boot's row has to be excluded.
func (fl *fleet) advert(t *testing.T, node string) (*fabricv0.Advert, bool) {
	t.Helper()
	var blob []byte
	err := fl.db.QueryRow(
		`SELECT advert FROM workers WHERE node=? ORDER BY last_heartbeat_at DESC LIMIT 1`,
		node).Scan(&blob)
	if err == sql.ErrNoRows {
		return nil, false
	}
	if err != nil {
		t.Fatalf("reading %s's advert: %v", node, err)
	}
	var ad fabricv0.Advert
	if err := proto.Unmarshal(blob, &ad); err != nil {
		t.Fatalf("%s advert: %v", node, err)
	}
	return &ad, true
}

// advertised is the model a node says it is holding, read from the advert in
// the ledger. Polled rather than assumed: a worker's first heartbeat is a
// round trip away, and hardcoding the name would make the placement assertion
// a tautology.
// The second return is every llm.generate model in that advert, loaded or not:
// omen's llama-swap advertises one instance per configured model and only one of
// them is resident, and setup has to know the cold names to tell a two-node
// placement assertion from a one-node one.
func (fl *fleet) advertised(t *testing.T, node string, budget time.Duration, logs func() string) (string, []string) {
	t.Helper()
	deadline := until(t, budget)
	for {
		if ad, ok := fl.advert(t, node); ok {
			var all []string
			loaded := ""
			for _, c := range ad.GetCaps() {
				if c.GetName() != "llm.generate" {
					continue
				}
				all = append(all, c.GetAttrs()["model"])
				if c.GetAttrs()["loaded"] == "true" && loaded == "" {
					loaded = c.GetAttrs()["model"]
				}
			}
			if loaded != "" {
				return loaded, all
			}
		}
		if time.Now().After(deadline) {
			// This node's log, not a fixed one: the two workers fail for
			// different reasons (the Mac's mlx server, omen's llama-swap) and a
			// timeout on omen that printed the Mac's log named the wrong
			// machine and hid the only evidence there was.
			t.Fatalf("%s never advertised a loaded llm.generate model within %s; its worker log:\n%s",
				node, budget, logs())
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
	// model is the model the worker says it ran, which is the capability
	// instance §8 reserved (Invariant XI) rather than the one the body asked
	// for. It is the only evidence in the ledger of *which* instance won.
	model   string
	expired int
	// attempts is how many times the task was handed to a worker. It is not
	// derivable from expired: a task can be re-assigned without a lease ever
	// expiring (a worker that returns a retryable error gives it straight
	// back), and on the undisturbed placement batch anything but 1 is work the
	// fleet did twice for one result.
	attempts int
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
	o, result := fl.history(t, id)
	var reply fabricv0.GenerateReply
	if err := proto.Unmarshal(result, &reply); err != nil {
		t.Fatalf("task %s reply: %v", id, err)
	}
	o.tokens, o.model = reply.GetUsage().GetCompletionTokens(), reply.GetModel()
	if o.tokens == 0 {
		t.Errorf("task %s succeeded reporting zero completion tokens; nothing was actually generated", id)
	}
	return o
}

// history is outcome without the reply: the part of a task's story that is the
// same whatever capability ran it — which node won, at which epoch, how many
// attempts it cost and how long the winning one ran. It is split out because
// the ledger is where "exactly once" is checked and the four-node suite checks
// it over probe.echo, whose reply is not a GenerateReply; a second copy of this
// walk would be a second definition of what the journal means.
func (fl *fleet) history(t *testing.T, id fabric.TaskID) (outcome, []byte) {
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
		t.Fatalf("task %s spilled its result to the CAS; every reply in this suite is small enough "+
			"to be inline, so the assertions below are reading the wrong column", id)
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
			o.attempts++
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
	o.node, o.assignedAt = workerNode(a.worker), a.ts
	if s, ok := started[o.epoch]; ok {
		o.runMS = o.completedAt - s
	}
	return o, result
}

// drainBudget is every awaitAll's ceiling: ~2x the slowest drain measured on
// this fleet (the two-node placement batch, ~80 s).
const drainBudget = 3 * time.Minute

// cleanupMargin is the slice of the test binary's -timeout that `until` keeps
// back for t.Cleanup: two ssh round trips (Stop, then Idle) per remote host,
// plus startLocal's SIGTERM, at sshTimeout each.
const cleanupMargin = 4 * time.Minute

// until turns a declared ceiling into an absolute deadline that is never later
// than cleanupMargin before go test's own -timeout.
//
// It is this package's only guarantee of the brief's "leave every host clean,
// even on failure". A go-test timeout is a panic in the test binary and
// t.Cleanup does NOT run, so a wait that outlived it leaves a fabric-worker
// running on depths-mac, on the Pi, on fedora-1 and on omen. Every step that
// can block therefore has to give up *inside* the -timeout, so that the failure
// is the harness's own t.Fatal (awaitAll's state histogram, awaitProbe's worker
// log) and the cleanups run.
//
// The rule used to be arithmetic in this comment — every declared ceiling in
// the file summed by hand against `-timeout 25m` — and it silently stopped
// being true the moment TestFourNodes was added in front of it: three more
// cross-compiles, three more scps, four more advert waits, two more drains and
// 100 pinned Do calls put the package's declared worst case past 45 min while
// the comment still said 22. Clamping against t.Deadline() is the same
// guarantee with nothing to keep in sync: whatever -timeout the suite is run
// at, every ceiling below is at most that.
func until(t *testing.T, budget time.Duration) time.Time {
	end := time.Now().Add(budget)
	dl, ok := t.Deadline()
	if !ok {
		return end
	}
	if last := dl.Add(-cleanupMargin); last.Before(end) {
		return last
	}
	return end
}

// awaitAll waits for every task to reach a terminal state.
func (fl *fleet) awaitAll(t *testing.T, ids []fabric.TaskID, budget time.Duration) {
	t.Helper()
	in, args := inClause(ids)
	deadline := until(t, budget)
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

// awaitRunning waits until at least n of the tasks are executing, on `node` or
// on any node when it is "" — the moment a kill or a freeze has something to
// interrupt.
func (fl *fleet) awaitRunning(t *testing.T, ids []fabric.TaskID, node string, n int, budget time.Duration) {
	t.Helper()
	deadline := until(t, budget)
	where := "the fleet"
	if node != "" {
		where = node
	}
	for {
		if got := len(fl.runningIDs(t, ids, node)); got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d tasks were running on %s within %s; states: %v, so a signal sent "+
				"now would land on a node holding nothing",
				len(fl.runningIDs(t, ids, node)), n, where, budget, fl.states(t, ids))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// runningIDs is the subset of ids the ledger currently has executing, on `node`
// or anywhere when node is "". The injected-failure sub-tests read it
// immediately before they send their signal so they can say afterwards *which*
// attempts were in flight: an assertion over the whole batch cannot tell "the
// fabric failed to reap a killed lease" from "the kill arrived after everything
// had committed", and the second one is this suite losing a race with itself.
//
// The node is not on the task row — it is on the ASSIGNED event of the epoch the
// lease belongs to — so the per-node form joins. One reader rather than two:
// "which of these is running right now" answered in two places is two
// definitions of running, free to disagree the day one of them is changed.
//
// The join finds the worker; workerNode decides whether it is this node's. Not a
// SQL LIKE: the `<node>/%` pattern here outlived §5.2's separator change and
// matched nothing, which the two callers that pass a node read as "nothing was in
// flight" — they went on asserting over an empty set instead of failing.
func (fl *fleet) runningIDs(t *testing.T, ids []fabric.TaskID, node string) []fabric.TaskID {
	t.Helper()
	in, args := inClause(ids)
	rows, err := fl.db.Query(`SELECT t.task_id, coalesce(json_extract(e.payload_json,'$.worker'),'') FROM tasks t JOIN task_events e
		  ON e.task_id=t.task_id AND e.epoch=t.lease_epoch AND e.type='ASSIGNED'
		WHERE t.task_id IN `+in+` AND t.state='running'`, args...)
	if err != nil {
		t.Fatalf("listing running tasks: %v", err)
	}
	defer rows.Close()
	var out []fabric.TaskID
	for rows.Next() {
		var id, worker string
		if err := rows.Scan(&id, &worker); err != nil {
			t.Fatalf("listing running tasks: %v", err)
		}
		if node != "" && workerNode(worker) != node {
			continue
		}
		out = append(out, fabric.TaskID(id))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("listing running tasks: %v", err)
	}
	return out
}

// assignedWorkers is every worker_id on `node` the ledger has already handed
// one of these tasks to. json_extract rather than a scan in Go because the
// payload is the coordinator's own JSON and the column is what a human debugging
// this would query.
func (fl *fleet) assignedWorkers(t *testing.T, ids []fabric.TaskID, node string) []string {
	t.Helper()
	in, args := inClause(ids)
	rows, err := fl.db.Query(`SELECT DISTINCT json_extract(payload_json,'$.worker') FROM task_events
		WHERE task_id IN `+in+` AND type='ASSIGNED'`, args...)
	if err != nil {
		t.Fatalf("listing assigned workers: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var w sql.NullString
		if err := rows.Scan(&w); err != nil {
			t.Fatalf("listing assigned workers: %v", err)
		}
		if w.Valid && workerNode(w.String) == node {
			out = append(out, w.String)
		}
	}
	return out
}

// assignedAfter counts the assignments any of these workers received after t0 —
// zero is the claim, and anything else is placement using an advert §6 had
// already aged out.
func (fl *fleet) assignedAfter(t *testing.T, ids []fabric.TaskID, workers []string, t0 time.Time) int {
	t.Helper()
	// An empty list builds `... IN ()`, which SQLite accepts and evaluates
	// false: the helper would answer 0 for "nothing was assigned to nobody" and
	// the caller's assertion would pass on an empty set.
	if len(workers) == 0 {
		t.Fatalf("assignedAfter with no workers: the caller has no worker to ask about, so this " +
			"assertion would pass vacuously rather than check anything")
	}
	in, args := inClause(ids)
	q := make([]string, len(workers))
	for i, w := range workers {
		q[i], args = "?", append(args, w)
	}
	args = append(args, t0.UnixMilli())
	var n int
	if err := fl.db.QueryRow(`SELECT count(*) FROM task_events WHERE task_id IN `+in+
		` AND type='ASSIGNED' AND json_extract(payload_json,'$.worker') IN (`+strings.Join(q, ",")+
		`) AND ts > ?`, args...).Scan(&n); err != nil {
		t.Fatalf("counting late assignments: %v", err)
	}
	return n
}

// awaitEvent returns when one of the tasks first records an event of the given
// type at or after `after`, and reports the coordinator's own timestamp for it.
//
// The lower bound is not a convenience. The caller measures "how long after the
// kill", and min(ts) over the whole batch would answer with an event that
// happened before it — a lease this batch had already lost to something else
// dates the reap earlier than the kill, and the floor check below then reports
// a coordinator that steals attempts from live workers when in fact it never
// touched this one.
func (fl *fleet) awaitEvent(t *testing.T, ids []fabric.TaskID, typ string, after time.Time, budget time.Duration) time.Time {
	t.Helper()
	in, args := inClause(ids)
	args = append(args, typ, after.UnixMilli())
	deadline := until(t, budget)
	for {
		var ts sql.NullInt64
		if err := fl.db.QueryRow(`SELECT min(ts) FROM task_events WHERE task_id IN `+in+
			` AND type=? AND ts >= ?`, args...).Scan(&ts); err != nil {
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

// assignLog records every placement attempt the coordinator logged, so a test
// can ask a question the ledger cannot answer: ASSIGNED is written when an
// assignment is acked, so a coordinator that keeps *choosing* a worker that is
// gone writes nothing to the ledger at all. sched logs each failed or refused
// assign with the worker it picked, and that is the only record that a dead
// advert was still a candidate.
//
// It wraps the process logger rather than replacing it: a live run that fails
// is diagnosed from stderr, and swallowing the coordinator's output to make an
// assertion possible would trade the failure for the diagnosis.
type assignLog struct {
	slog.Handler
	rec *assignRecs
}

type assignRecs struct {
	mu  sync.Mutex
	all []assignRec
}

type assignRec struct {
	at     time.Time
	msg    string
	worker string
}

func (r assignRec) String() string {
	return r.at.Format(time.RFC3339) + " " + r.msg + " worker=" + r.worker
}

// Enabled is unconditional, and that is the point: the embedded handler's is
// the process logger's level (Info), so a placement line logged below it would
// never reach Handle and `since`/`sinceOn` would return an empty slice with
// nothing to say it had. Those assertions are "the coordinator stopped choosing
// the corpse" and "it never offered llm.generate to the CPU nodes" — both pass
// vacuously on an empty slice. What gets recorded is decided by the message
// prefix in Handle, here; the wrapped handler still re-filters for display, so
// stderr is unchanged.
func (a *assignLog) Enabled(context.Context, slog.Level) bool { return true }

func (a *assignLog) Handle(ctx context.Context, r slog.Record) error {
	if strings.HasPrefix(r.Message, "fabric/sched: assign") {
		got := assignRec{at: r.Time, msg: r.Message}
		r.Attrs(func(at slog.Attr) bool {
			if at.Key == "worker" {
				got.worker = at.Value.String()
				return false
			}
			return true
		})
		a.rec.mu.Lock()
		a.rec.all = append(a.rec.all, got)
		a.rec.mu.Unlock()
	}
	return a.Handler.Handle(ctx, r)
}

// The recorder has to survive a With: slog's contract is that WithAttrs and
// WithGroup return a handler, and the obvious embedded-only version returns the
// *wrapped* one — which silently stops recording the day sched logs through a
// derived logger, leaving the assertion below green forever.
func (a *assignLog) WithAttrs(as []slog.Attr) slog.Handler {
	return &assignLog{Handler: a.Handler.WithAttrs(as), rec: a.rec}
}

func (a *assignLog) WithGroup(name string) slog.Handler {
	return &assignLog{Handler: a.Handler.WithGroup(name), rec: a.rec}
}

// since is the placement attempts on any of these workers at or after t0.
func (a *assignLog) since(t0 time.Time, workers []string) []assignRec {
	want := map[string]bool{}
	for _, w := range workers {
		want[w] = true
	}
	return a.filter(t0, func(w string) bool { return want[w] })
}

// sinceOn is the same question asked by node rather than by worker id, for a
// caller that never saw the process and so cannot name its boot id: a worker id
// is "<node>.<boot>".
//
// It compares the whole node half, not a prefix. A prefix cannot tell node "pi"
// from node "pi.local" — both are real names on this fleet — and it was a
// prefix on the OLD separator that made every assertion built on this function
// pass vacuously: nothing has matched "<node>/" since the id took a dot.
func (a *assignLog) sinceOn(t0 time.Time, nodes ...string) []assignRec {
	return a.filter(t0, func(w string) bool {
		for _, n := range nodes {
			if workerNode(w) == n {
				return true
			}
		}
		return false
	})
}

func (a *assignLog) filter(t0 time.Time, want func(worker string) bool) []assignRec {
	a.rec.mu.Lock()
	defer a.rec.mu.Unlock()
	var out []assignRec
	for _, r := range a.rec.all {
		if !r.at.Before(t0) && want(r.worker) {
			out = append(out, r)
		}
	}
	return out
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
func (fl *fleet) watchDead(t *testing.T, node string, budget time.Duration) <-chan time.Time {
	out := make(chan time.Time, 1)
	deadline := until(t, budget)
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

// buildTimeout bounds one cross-compile. Bounded for the same reason every ssh
// in host_test.go is: a step that can hang for longer than the suite's own
// -timeout takes the whole run out through go test's panic, where t.Cleanup does
// not run and both hosts are left with a worker on them. A cold cross-compile of
// this module is a few seconds; two minutes is a wedged toolchain, not a slow one.
const buildTimeout = 2 * time.Minute

func build(t *testing.T, goos, goarch, out string) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), until(t, buildTimeout))
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", out, "./cmd/fabric-worker")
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
