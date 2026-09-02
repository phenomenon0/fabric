//go:build live

package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

const (
	// piAddr is the Pi 4 and piNats is the address it dials back on: the USB
	// gadget link, not the tailnet. The Pi has no route to omen's tailscale
	// address at all (§9.3's own note about the island), and the gadget link is
	// the point — one of the two round trips (d) measures is a 0.2 ms USB
	// link and the other is Tailscale over wifi.
	piAddr  = "jethrovic@10.55.0.1"
	piNats  = "nats://10.55.0.4:4222"
	piNode  = "pi"
	fedAddr = "omen@fedora-1"
	// fedora-1 reaches omen only on the tailnet: its LAN interface answers on a
	// different sshd and has no route back here. Same address the Mac uses.
	fedNats = "nats://" + omenAddr + ":4222"
	// Its hostname is literally "fedora", so the node name is passed
	// explicitly — a node called "fedora" in the ledger and "fedora-1" in every
	// assertion is two names for one machine.
	fedNode = "fedora-1"

	// probeSleep is how long one probe.echo occupies its reservation in the
	// spread batch. Long enough that the ledger is observable — a handler that
	// returns immediately never overlaps another, so a concurrency ceiling
	// could not be violated even if nothing enforced it — and short enough that
	// 200 of them drain in a couple of minutes.
	probeSleep = 200

	// holdSleep is the unplug batch's. It has to outlast an ssh round trip to
	// the Pi plus the SQL read that decides what was in flight, by enough that
	// the kill lands on a running attempt rather than on an empty node.
	holdSleep = 25000

	// probeRunning is what `agents` max_running is raised to for this suite.
	//
	// §7's 8 is two nodes' worth of concurrency and this is a four-node test:
	// with 8, no node could ever be offered more than its own cpu_milli allows,
	// so (a)'s ceiling assertion would hold whether or not anything enforced
	// it, and the Pi could not be filled to its four-probe cap for (c). 24 is
	// under the fleet's 28 (pi 4 by ledger, the other three 8 each by
	// -max-concurrency), so the queue stays the thing that bounds the batch
	// while every node is pushed to its own limit.
	probeRunning = 24

	// workerConcurrency is every node's -max-concurrency here, and it is above
	// the Pi's four cpu_milli slots on purpose: the ceiling (a) checks is meant
	// to be §8.3's reservation ledger, and if -max-concurrency were the lower
	// of the two the test would be checking a flag instead.
	workerConcurrency = 8
)

// quad is the four-node fleet. It embeds R1's two-node fleet rather than
// restating it: the ledger readers, the drain waits, the cross-compiler and
// omen's local worker are the same code against the same coordinator, and a
// second copy would be a second opinion about what the journal means.
type quad struct {
	*fleet
	pi, fed         Host
	piArgs, fedArgs []string
	// cpu is each node's advertised cpu_milli, read from its advert. Never
	// hardcoded: the ceiling in (a) is "what this node said it had", and a
	// literal here would make the assertion a statement about this file.
	cpu map[string]int64
}

// TestFourNodes is BLUEPRINT §17 row 2 across heterogeneous hardware: an x86
// GPU box, an Apple Silicon box, a Raspberry Pi 4 on a USB gadget link and a
// headless x86 machine on the tailnet, sharing exactly one capability
// (probe.echo) and two of them also serving llm.generate.
//
// The four sub-tests are the four claims that only get interesting once the
// nodes are not interchangeable: work spreads across all of them without any
// node exceeding what it advertised (and the smallest node is filled to
// exactly what it did), the advert decides where work can go both by
// capability name and by attribute, a node that is unplugged has its work
// finished by the others, and the two links have measurably different round
// trips.
func TestFourNodes(t *testing.T) {
	q := setup4(t)

	t.Run("spread", q.spread)
	t.Run("filter", q.filter)
	t.Run("unplug", q.unplug)
	t.Run("latency", q.latency)
}

func setup4(t *testing.T) *quad {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight, all of it fatal: a live test that quietly checked nothing is
	// worse than a red one.
	if ln, err := net.Listen("tcp", "0.0.0.0:4222"); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port 4222 is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", err, out)
	} else {
		ln.Close()
	}
	if out, _ := exec.Command("pgrep", "-fl", "[f]abric-worker-linux-amd64").CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a fabric-worker this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f fabric-worker-linux-amd64", out)
	}
	swap, err := exec.Command("curl", "-sf", "--max-time", "5", swapURL+"/running").CombinedOutput()
	if err != nil {
		t.Fatalf("omen: curl -sf %s/running: %v: %s", swapURL, err, swap)
	}
	if !hasReadyModel(swap) {
		t.Fatalf("omen: llama-swap at %s holds no model in state \"ready\", so this node advertises no "+
			"loaded llm.generate and (b)'s batch has one node to land on instead of two.\n"+
			"GET /running said: %s", swapURL, strings.TrimSpace(string(swap)))
	}
	mac := Host{Addr: macAddr}
	mac.Run(t, "curl -sf --max-time 5 "+mlxURL+"/v1/models > /dev/null")
	pi := Host{Addr: piAddr}
	fed := Host{Addr: fedAddr}
	for _, h := range []Host{mac, pi, fed} {
		h.MustIdle(t)
	}

	// One binary per platform. omen and fedora-1 are both linux/amd64 and share
	// one; the name is the one R1's preflight greps for, so a worker this suite
	// leaks on omen is caught by the next test rather than silently answering
	// for node omen in it.
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, "fabric-worker-linux-amd64"))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, "fabric-worker-darwin-arm64"))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, "fabric-worker-linux-arm64"))

	// The queue is widened before the coordinator opens the file, not beside
	// it: SetQueue is §7's own API for this, and running it against the same
	// SQLite from a second handle while the cycle goroutine is writing would be
	// a second writer for no reason.
	dbPath := filepath.Join(dir, "fabric.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening the ledger to widen %s: %v", liveQueue, err)
	}
	max := int64(probeRunning)
	if err := st.SetQueue(store.Queue{ID: liveQueue, Weight: 5, MaxRunning: &max}); err != nil {
		t.Fatalf("raising %s max_running to %d: %v", liveQueue, probeRunning, err)
	}
	st.Close()

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: 4222,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:4222: %v", err)
	}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b,
	})
	if err != nil {
		b.Close()
		t.Fatalf("fabric.Open (coordinator): %v", err)
	}
	t.Cleanup(func() { f.Close(); b.Close() })

	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	q := &quad{
		fleet: &fleet{f: f, db: db, mac: mac, omenLog: filepath.Join(dir, "omen-worker.log")},
		pi:    pi, fed: fed, cpu: map[string]int64{},
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", "[f]abric-worker-linux-amd64").CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, q.omenLog,
		"-nats", "nats://"+omenAddr+":4222", "-cell", liveCell, "-node", "omen",
		"-adapters", "probe,llamaswap", "-resources", "vram_bytes=24GiB",
		"-max-concurrency", fmt.Sprint(workerConcurrency))

	q.macArgs = []string{
		"-nats", "nats://" + omenAddr + ":4222", "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "probe,openai", "-openai.base", mlxURL, "-openai.server", "mlx",
		"-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	// The Pi and fedora-1 serve probe.echo and nothing else: neither has a
	// model server, and (b) is the assertion that placement knows it.
	q.piArgs = []string{
		"-nats", piNats, "-cell", liveCell, "-node", piNode,
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	q.fedArgs = []string{
		"-nats", fedNats, "-cell", liveCell, "-node", fedNode,
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	for _, h := range []struct {
		host Host
		bin  string
		args []string
	}{{mac, macBin, q.macArgs}, {pi, piBin, q.piArgs}, {fed, omenBin, q.fedArgs}} {
		h.host.Send(t, h.bin)
		// Registered before Start so cleanup also runs if Start fails halfway.
		host := h.host
		t.Cleanup(func() { host.Stop(t); host.Idle(t) })
		h.host.Start(t, h.args...)
	}

	// Every node's advert, read from the ledger rather than assumed: the
	// ceilings in (a) are each node's own cpu_milli, and the whole point of a
	// heterogeneous fleet is that they differ.
	for _, n := range []struct {
		node string
		logs func() string
	}{
		{"omen", q.omenWorkerLog},
		{"depths-mac", func() string { return q.mac.Log(t) }},
		{piNode, func() string { return q.pi.Log(t) }},
		{fedNode, func() string { return q.fed.Log(t) }},
	} {
		q.cpu[n.node] = q.awaitProbe(t, n.node, "", 30*time.Second, n.logs)
	}
	// The two model nodes have to be serving before (b) can mean anything: with
	// one loaded model in the fleet, "no llm.generate ran on the Pi" would be
	// true of a fabric that could only ever place on one machine.
	q.macModel, _ = q.advertised(t, "depths-mac", 15*time.Second, func() string { return q.mac.Log(t) })
	q.omenModel, _ = q.advertised(t, "omen", 15*time.Second, q.omenWorkerLog)
	t.Logf("fleet: cpu_milli %v; llm.generate on omen=%s depths-mac=%s; probe.echo on all four",
		q.cpu, q.omenModel, q.macModel)
	return q
}

// ---- (a) spread ----------------------------------------------------------

// spread is the four-node claim: one capability every machine can serve, a
// batch far larger than the fleet, and no node either left out or overloaded.
//
// The ceiling is the interesting half. Each probe reserves one core and every
// node advertises its own cpu_milli, so "concurrent probes <= cpu_milli/1000"
// is resource accounting checked end to end — the coordinator deriving free
// capacity from reserved_json over leased rows (§8) *and* the worker's own
// ledger re-checking Fits at Assign (§8.3). Either half alone would keep the
// number under the ceiling, so what this falsifies is the loss of both; the two
// are isolated by worker/ledger_test.go and worker_test.go's
// TestMaxConcurrencyIsEnforcedByTheWorkerNotJustAdvertised.
//
// The Pi is the only node the ledger can actually bind here — four slots
// against a queue 24 wide — so the check is two-sided: nothing over its
// advertised ceiling, and the Pi actually reaching it. Without the second half
// the batch could fail to fill any node and the "<=" would prove nothing.
//
// This is also where §21's Frac=1 rule meets real hardware. probe.echo makes
// the Pi a scored candidate and its advert declares no vram_bytes at all, so
// §8's VRAM-pressure term divides by a total that is missing. Scoring a node
// whose denominator is absent must not fail the pass — it would take the whole
// fleet's placement down with it.
func (q *quad) spread(t *testing.T) {
	const n = 200
	if _, ok := q.total(t, piNode)["vram_bytes"]; ok {
		t.Fatalf("%s advertises a vram_bytes total, so the scoring pass below no longer divides by a "+
			"missing denominator and §21's Frac=1 rule is untested", piNode)
	}
	ids := q.submitProbe(t, n, probeSleep, "")

	started := time.Now()
	q.awaitAll(t, ids, drainBudget)
	wall := time.Since(started)

	lat := map[string][]int64{}
	for _, id := range ids {
		o := q.probeOutcome(t, id)
		lat[o.node] = append(lat[o.node], o.runMS)
		// Nothing is interrupted in this sub-test, so any re-attempt is the
		// fabric paying twice for one answer on a healthy fleet.
		if o.attempts != 1 || o.expired != 0 {
			t.Errorf("task %s took %d attempts and lost %d lease(s) on an undisturbed fleet",
				id, o.attempts, o.expired)
		}
		// The executing machine's own statement of what it is. It is the
		// cheapest proof that this batch crossed a machine boundary at all:
		// four processes started on omen with -node pi and -node fedora-1
		// would give an identical split, identical ceilings and an identical
		// reap, and nothing else here would notice.
		if want := arches[o.node]; o.probe.GetArch() != want {
			t.Errorf("probe %s was assigned to %s, whose hardware is %s, and the reply says it ran on "+
				"%s: the fleet is not the four machines this test claims to be measuring",
				id, o.node, want, o.probe.GetArch())
		}
	}
	// Every node, not most: a fleet where one machine is never chosen is a
	// three-node fleet, and every number below would still look healthy.
	for node := range q.cpu {
		if len(lat[node]) == 0 {
			t.Errorf("%s completed none of the %d probes (split %v); §8 never chose it, so nothing "+
				"here says the fabric is placing on four nodes", node, n, split(lat))
		}
	}
	t.Logf("spread: %d probes finished in %.1fs, split %v", n, wall.Seconds(), split(lat))

	// The ceiling, from the journal's own timestamps rather than from anything
	// this test remembers submitting.
	held := q.occupancy(t, ids)
	for node, cpu := range q.cpu {
		allow := int(cpu / 1000)
		p50, p95 := pct(lat[node], 50), pct(lat[node], 95)
		t.Logf("spread: node=%s completed=%d max_concurrent=%d allowed=%d (cpu_milli %d) p50=%dms p95=%dms",
			node, len(lat[node]), held[node], allow, cpu, p50, p95)
		if held[node] > allow {
			t.Errorf("%s held %d probes at once but advertised cpu_milli %d, which is %d of them: the "+
				"reservation ledger was over-booked, so a node with real capacity limits would have "+
				"been given work it had no room for", node, held[node], cpu, allow)
		}
	}
	// And the ceiling was actually pressed. §8's load term prefers the least
	// loaded node, so with a queue 24 wide the Pi's four slots are the only
	// thing that can stop it being handed a fifth probe — which makes "the Pi
	// reached exactly four" the evidence that the "<=" above was load-bearing
	// rather than vacuous.
	if pi := int(q.cpu[piNode] / 1000); held[piNode] < pi {
		t.Errorf("%s peaked at %d concurrent probes of the %d it advertised: this batch never filled "+
			"the only node on the fleet whose cpu_milli can bind, so the ceiling checks above passed "+
			"without anything having to enforce a ceiling", piNode, held[piNode], pi)
	}
}

// arches is the hardware behind each node name, asserted against every probe
// reply's own arch (§10's ProbeReply.arch). It is not on the advert: nothing
// filters or scores on it, so there it would ride every 5 s heartbeat to be
// read nowhere.
var arches = map[string]string{
	"omen": "linux/amd64", "depths-mac": "darwin/arm64",
	piNode: "linux/arm64", fedNode: "linux/amd64",
}

// ---- (b) filter ----------------------------------------------------------

// filter is the other half of a heterogeneous fleet: the advert decides where
// work can go, in both of the ways §8 reads one.
//
// By capability name first — two of the four nodes cannot serve llm.generate at
// all, and placement has to know that from the adverts rather than from
// anything the caller says. The submits carry no model attribute, so every
// capability instance in the fleet is a candidate and §8's filter is the only
// thing keeping the work off the two CPU nodes.
//
// Then by attribute: probe.echo advertises `node`, and a submit constrained to
// it has to land on that machine. That is the Task lane's answer to "ask this
// specific box", and it is deliberately not fabric.Prefer — the Command lane
// has no placement to constrain, so it needs an address, while a task has a
// ledger to respect and goes through the same filter as everything else.
func (q *quad) filter(t *testing.T) {
	const n = 20
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), q.f, "llm.generate",
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: prompt}},
				MaxTokens: maxTokens,
			}, fabric.Queue(liveQueue))
		if err != nil {
			t.Fatalf("unconstrained llm submit %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	q.awaitAll(t, ids, drainBudget)

	on := map[string]int{}
	for _, id := range ids {
		o := q.outcome(t, id)
		on[o.node]++
		if o.node == piNode || o.node == fedNode {
			t.Errorf("task %s ran llm.generate on %s, which advertises no such capability: §8's filter "+
				"placed work on a node that cannot do it", id, o.node)
		}
	}
	// And the pass itself kept running: a scoring panic or a refusal on the
	// two CPU nodes would show up as tasks that never left the queue, which
	// awaitAll would have failed on above, so what is left to say is where
	// they went.
	t.Logf("filter: %d unconstrained llm.generate tasks split %v; %s and %s (no llm.generate) got none",
		n, on, piNode, fedNode)

	// The attribute half. Eight is enough that a fabric ignoring the constraint
	// would have to put all eight on the smallest node by luck, and sleep 0
	// keeps it to a placement cycle or two.
	const pinned = 8
	pins := q.submitProbe(t, pinned, 0, piNode)
	q.awaitAll(t, pins, drainBudget)
	for _, id := range pins {
		o := q.probeOutcome(t, id)
		if o.node != piNode {
			t.Errorf("probe %s was submitted with Attr(\"node\", %q) and ran on %s: §8 matched a task "+
				"against a capability whose advertised node attr says otherwise", id, piNode, o.node)
		}
		if o.probe.GetNode() != piNode {
			t.Errorf("probe %s was pinned to %s and its reply says it ran on %s",
				id, piNode, o.probe.GetNode())
		}
	}
	t.Logf("filter: %d probes constrained to Attr(\"node\", %q) all ran there", pinned, piNode)
}

// ---- (c) unplug ----------------------------------------------------------

// unplug is Invariant I on the smallest node in the fleet: the Pi is killed
// while it holds several probes, and the work has to come back on the other
// three within the lease TTL plus a reap cycle — with exactly one COMPLETED
// each, because the whole point is that a dead process's attempt is thrown
// away rather than half-committed.
func (q *quad) unplug(t *testing.T) {
	ids := q.submitProbe(t, probeRunning, holdSleep, "")
	// Three concurrent probes on the Pi is the brief's floor and four is its
	// ledger's ceiling, so this waits for the fleet to actually fill it.
	q.awaitRunningOn(t, ids, piNode, 3, 2*time.Minute)

	pid := q.pi.Pid(t)
	doomed := q.assignedWorkers(t, ids, piNode)
	// The advert of the process about to die, so the restart at the bottom can
	// be told apart from its own corpse: the row outlives the process.
	dead, ok := q.advert(t, piNode)
	if !ok {
		t.Fatalf("%s has no advert in the ledger just before the kill", piNode)
	}
	inflight := q.runningOn(t, ids, piNode)
	q.pi.Signal(t, "KILL")
	killed := time.Now()
	t.Logf("unplug: kill -9 to the %s worker (pid %d), %d probe(s) in flight on it: %v",
		piNode, pid, len(inflight), inflight)
	if len(inflight) < 3 {
		t.Fatalf("only %d probe(s) were running on %s when the kill landed; this run interrupted less "+
			"than the three the criterion names", len(inflight), piNode)
	}

	reapAt := q.awaitEvent(t, inflight, "LEASE_EXPIRED", killed, sched.LeaseTTL+2*sched.CycleEvery+30*time.Second)
	reap := reapAt.Sub(killed)
	t.Logf("unplug: first lease reaped %.1fs after the kill (LeaseTTL %s, cycle %s, §17 row 1 ceiling 35s)",
		reap.Seconds(), sched.LeaseTTL, sched.CycleEvery)
	// The floor is the invariant: a lease renewed one worker tick before the
	// kill still has LeaseTTL minus that tick to run, and reaping inside it
	// means the coordinator can take an attempt off a worker that was merely
	// slow — which is how one task runs twice.
	if floor := sched.LeaseTTL - worker.HeartbeatEvery; reap < floor {
		t.Errorf("a lease was reaped %.1fs after the kill, sooner than the %s a live worker is guaranteed",
			reap.Seconds(), floor)
	}
	if ceil := 35 * time.Second; reap > ceil {
		t.Errorf("the first reap took %.1fs, past §17 row 1's %s for a killed node's work to be re-eligible",
			reap.Seconds(), ceil)
	}

	// The Pi stays down until the batch has drained: "completed elsewhere" is
	// the claim, and a Pi that came back inside the drain could have taken its
	// own work back and left it true by accident.
	q.awaitAll(t, ids, drainBudget)
	was := map[fabric.TaskID]bool{}
	for _, id := range inflight {
		was[id] = true
	}
	elsewhere, reaped := 0, 0
	for _, id := range ids {
		o := q.probeOutcome(t, id)
		reaped += o.expired
		if !was[id] {
			// The rest of the batch had no lease taken off it, so it gets the
			// same check the undisturbed batch in (a) gets. Without it 20 of
			// these 24 tasks would be checked for nothing but a single
			// COMPLETED. (It is stated as "untouched ⇒ one attempt" rather than
			// "attempts == 1" because the Pi may have been assigned a probe it
			// had not started when the kill landed; whose leases were reaped is
			// checked exactly, below.)
			if o.expired == 0 && o.attempts != 1 {
				t.Errorf("probe %s was never reaped and still took %d attempts: the fabric paid "+
					"twice for one answer on a node nothing happened to", id, o.attempts)
			}
			continue
		}
		if o.expired == 0 {
			t.Errorf("probe %s was running on the %s worker when it was killed but records no "+
				"LEASE_EXPIRED: a result from a dead process was committed", id, piNode)
		}
		if o.expired > 1 {
			t.Errorf("probe %s was reaped %d times; one death must cost one attempt", id, o.expired)
		}
		if o.node == piNode {
			t.Errorf("probe %s was completed by %s, the node that had just been killed", id, o.node)
			continue
		}
		elsewhere++
		// The reply is the far side's own statement of where it ran, and it has
		// to agree with the ledger: the journal names the worker the
		// coordinator assigned, the payload names the machine that executed.
		if o.probe.GetNode() != o.node {
			t.Errorf("probe %s was assigned to %s and its reply says it ran on %s",
				id, o.node, o.probe.GetNode())
		}
	}
	t.Logf("unplug: %d/%d probes that were in flight on %s finished on another node, %d attempts "+
		"reaped in the batch, reap delay %.1fs, one COMPLETED each",
		elsewhere, len(inflight), piNode, reaped, reap.Seconds())
	if elsewhere != len(inflight) {
		t.Errorf("%d of the %d probes in flight on the dead node were not completed elsewhere",
			len(inflight)-elsewhere, len(inflight))
	}
	// Every lease this batch lost came off the node that was killed. This is
	// the assertion that makes the disturbed batch at least as strong as the
	// undisturbed one: without it a coordinator that also took leases off omen,
	// depths-mac and fedora-1 during the same window — a reaper ignoring
	// last_heartbeat_at, a clock skew, a renew path that stops acking under
	// load — produces exactly this PASS and exactly this reap delay, because
	// probe.echo is idempotent and the work simply runs again.
	for _, w := range q.reapedOff(t, ids) {
		if !strings.HasPrefix(w, piNode+"/") {
			t.Errorf("an attempt in this batch was reaped off worker %s, which was never killed: the "+
				"coordinator took a lease from a live worker, and Invariant I only allows it to take "+
				"one from a worker that stopped renewing", w)
		}
	}
	if len(doomed) == 0 {
		t.Errorf("no ASSIGNED event names a %s worker for this batch, so the ledger cannot say the "+
			"killed process ever held any of it", piNode)
	}
	// And it stopped *choosing* the dead worker. A coordinator that keeps
	// picking a killed node leaves no ASSIGNED row to notice — the ACK never
	// comes — so it burns a placement pass per cycle while the batch drains
	// around it, and every assertion above still passes.
	if late := q.assignedAfter(t, ids, doomed, reapAt); late > 0 {
		t.Errorf("%d probes were assigned to the killed %s worker after it died; §6 ages an advert "+
			"out in %s and placement must stop offering work to it", late, piNode, sched.WorkerDeadAfter)
	}

	// Back up for (d), and for the cleanup check that the host is left as it
	// was found. Not the corpse's advert: its row survives for workerRetention
	// and still carries probe.echo, so accepting it would let (d) pin a Do to a
	// process that has not subscribed yet.
	q.pi.Start(t, q.piArgs...)
	q.awaitProbe(t, piNode, dead.GetWorkerId(), 60*time.Second, func() string { return q.pi.Log(t) })
}

// ---- (d) latency ---------------------------------------------------------

// latency is the one measurement that needs the Command lane: a Do pinned to a
// node is one request and one reply with no placement cycle, no lease and no
// ledger in between, so what it times is the link plus the handler. The two
// nodes are on deliberately different transports — the Pi on a 0.2 ms USB
// gadget link, fedora-1 on Tailscale over wifi — and the numbers are logged
// rather than bounded: what a wifi link costs on a given evening is not a
// property of this fabric.
//
// The per-call timeout is 2 s against a measured p95 under 10 ms. It is a
// declared ceiling like every other one here (see until): 100 calls at the
// old 10 s put this sub-test's worst case at 16.7 min on its own.
func (q *quad) latency(t *testing.T) {
	const n = 50
	for _, node := range []string{piNode, fedNode} {
		rtt := make([]int64, 0, n)
		for i := 0; i < n; i++ {
			at := time.Now()
			rep, err := fabric.Do[*fabricv0.ProbeReply](context.Background(), q.f, "probe.echo",
				&fabricv0.ProbeRequest{Text: "rtt"}, fabric.Prefer(node), fabric.Timeout(2*time.Second))
			if err != nil {
				t.Fatalf("probe.echo %d pinned to %s: %v", i, node, err)
			}
			rtt = append(rtt, time.Since(at).Microseconds())
			// The pin is the whole measurement: an answer from another machine
			// would be a number about a different link, and it would look
			// entirely plausible.
			if rep.GetNode() != node {
				t.Fatalf("probe.echo %d was pinned to %s and answered by %q (%s)",
					i, node, rep.GetNode(), rep.GetArch())
			}
		}
		t.Logf("latency: node=%s calls=%d p50=%.1fms p95=%.1fms min=%.1fms max=%.1fms",
			node, n, float64(pct(rtt, 50))/1000, float64(pct(rtt, 95))/1000,
			float64(slices.Min(rtt))/1000, float64(slices.Max(rtt))/1000)
	}
}

// ---- helpers -------------------------------------------------------------

// submitProbe enqueues n probes. node, when set, is an attribute constraint on
// the advertised `node` attr — §8's own filter, not a second addressing scheme.
func (q *quad) submitProbe(t *testing.T, n, sleepMS int, node string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		opts := []fabric.TaskOption{fabric.Queue(liveQueue)}
		if node != "" {
			opts = append(opts, fabric.Attr("node", node))
		}
		id, err := fabric.Submit(context.Background(), q.f, "probe.echo",
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("probe-%d", i), SleepMs: uint32(sleepMS)}, opts...)
		if err != nil {
			t.Fatalf("submit probe %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// probeOut is a probe's history plus the reply the node sent back.
type probeOut struct {
	outcome
	probe *fabricv0.ProbeReply
}

func (q *quad) probeOutcome(t *testing.T, id fabric.TaskID) probeOut {
	t.Helper()
	o, result := q.history(t, id)
	var rep fabricv0.ProbeReply
	if err := proto.Unmarshal(result, &rep); err != nil {
		t.Fatalf("probe %s reply: %v", id, err)
	}
	return probeOut{outcome: o, probe: &rep}
}

// awaitProbe waits until a node's advert carries probe.echo and returns the
// cpu_milli it declared. Polled from the ledger, because a node that has not
// heartbeated yet is a node placement cannot use, and every ceiling below is
// the number the advert carries rather than one written here.
//
// notWorker, when set, is a worker_id whose advert does not count. A killed
// worker's row is kept for workerRetention (4 x WorkerDeadAfter = 60 s) so an
// operator can still see what died, and its advert still names this node and
// still carries probe.echo — so after (c)'s restart this would otherwise return
// from the corpse's row before the new process had even dialed NATS, and the
// pinned Do in (d) would fail with NO_WORKER for what is only a startup race.
// worker_id is "<node>/<boot_id>", so a new process is always a new id.
func (q *quad) awaitProbe(t *testing.T, node, notWorker string, budget time.Duration, logs func() string) int64 {
	t.Helper()
	deadline := until(t, budget)
	for {
		if ad, ok := q.advert(t, node); ok && ad.GetWorkerId() != notWorker {
			for _, c := range ad.GetCaps() {
				if c.GetName() != "probe.echo" {
					continue
				}
				if got := c.GetAttrs()["node"]; got != node {
					t.Fatalf("%s advertises probe.echo with node=%q; a submit constrained to a node "+
						"cannot be attributed to a machine if the two disagree", node, got)
				}
				cpu := ad.GetTotal().GetUnits()["cpu_milli"]
				if cpu <= 0 {
					t.Fatalf("%s advertises cpu_milli %d, so it can hold no probe at all", node, cpu)
				}
				return cpu
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never advertised probe.echo from a worker other than %q within %s; its "+
				"worker log:\n%s", node, notWorker, budget, logs())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// total is a node's advertised Resources.
func (q *quad) total(t *testing.T, node string) map[string]int64 {
	t.Helper()
	ad, ok := q.advert(t, node)
	if !ok {
		t.Fatalf("%s has no advert in the ledger", node)
	}
	return ad.GetTotal().GetUnits()
}

// runningOn is the subset of ids the ledger currently has executing on one
// node. runningIDs cannot answer it: the node is not on the task row, it is on
// the ASSIGNED event of the epoch the lease belongs to.
func (q *quad) runningOn(t *testing.T, ids []fabric.TaskID, node string) []fabric.TaskID {
	t.Helper()
	in, args := inClause(ids)
	args = append(args, node+"/%")
	rows, err := q.db.Query(`SELECT t.task_id FROM tasks t JOIN task_events e
		  ON e.task_id=t.task_id AND e.epoch=t.lease_epoch AND e.type='ASSIGNED'
		WHERE t.task_id IN `+in+` AND t.state='running'
		  AND json_extract(e.payload_json,'$.worker') LIKE ?`, args...)
	if err != nil {
		t.Fatalf("listing tasks running on %s: %v", node, err)
	}
	defer rows.Close()
	var out []fabric.TaskID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("listing tasks running on %s: %v", node, err)
		}
		out = append(out, fabric.TaskID(id))
	}
	return out
}

// awaitRunningOn waits until at least n of the tasks are executing on one node.
func (q *quad) awaitRunningOn(t *testing.T, ids []fabric.TaskID, node string, n int, budget time.Duration) {
	t.Helper()
	deadline := until(t, budget)
	for {
		if got := len(q.runningOn(t, ids, node)); got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("fewer than %d of the %d probes were running on %s within %s; states %v, so the "+
				"kill would have landed on a node holding nothing",
				n, len(ids), node, budget, q.states(t, ids))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// occupancy is the largest number of these tasks any node held at once,
// reconstructed from the journal by sweeping every attempt's ASSIGNED and the
// event that ended it.
//
// Assign, not start. §8.3's reservation is taken when the worker ACKs the
// Assign and released on the COMMIT/FAIL ack, so an interval opened at STARTED
// is strictly *inside* the reservation it is standing in for — and that is the
// unsafe direction for a `held[node] > allow` check: a node holding five
// reservations while only four handlers are past STARTED reads as four and
// passes. The ASSIGNED→STARTED leg is a full bus round trip to depths-mac or
// fedora-1, not a rounding error. The measurement is still a lower bound (the
// ACK precedes the ASSIGNED row and the release follows the COMPLETED one), but
// it is the widest interval the journal actually records.
//
// Every attempt, not just the winning one: an attempt that was reaped still
// held the node's reservation, and a ceiling computed only from the attempts
// that committed would report a node that over-booked itself as obeying its
// own advert.
func (q *quad) occupancy(t *testing.T, ids []fabric.TaskID) map[string]int {
	t.Helper()
	type edge struct {
		ts   int64
		node string
		d    int
	}
	var edges []edge
	in, args := inClause(ids)
	rows, err := q.db.Query(`SELECT task_id, type, ts, epoch, payload_json FROM task_events
		WHERE task_id IN `+in+` ORDER BY task_id, seq`, args...)
	if err != nil {
		t.Fatalf("reading the journal: %v", err)
	}
	defer rows.Close()
	type key struct {
		id    string
		epoch int64
	}
	type held struct {
		node string
		ts   int64
	}
	open := map[key]held{}
	for rows.Next() {
		var id, typ string
		var ts, epoch int64
		var payload sql.NullString
		if err := rows.Scan(&id, &typ, &ts, &epoch, &payload); err != nil {
			t.Fatalf("reading the journal: %v", err)
		}
		k := key{id, epoch}
		switch typ {
		case "ASSIGNED":
			var p struct {
				Worker string `json:"worker"`
			}
			if err := json.Unmarshal([]byte(payload.String), &p); err == nil {
				open[k] = held{strings.SplitN(p.Worker, "/", 2)[0], ts}
			}
		case "COMPLETED", "FAILED", "LEASE_EXPIRED", "CANCELLED":
			// No STARTED check: an attempt the worker ACKed and then never got
			// to run still booked its reservation for the whole window.
			h, ok := open[k]
			if !ok {
				continue // never assigned at this epoch, so nothing was booked
			}
			delete(open, k)
			if h.node == "" {
				t.Errorf("task %s epoch %d ran with no ASSIGNED naming a worker, so its occupancy "+
					"cannot be charged to a node", id, epoch)
				continue
			}
			edges = append(edges, edge{h.ts, h.node, +1}, edge{ts, h.node, -1})
		}
	}
	for k := range open {
		t.Errorf("task %s epoch %d was assigned and never ended; the sweep below cannot close it",
			k.id, k.epoch)
	}
	// Ends before starts at the same millisecond: the journal's resolution is
	// milliseconds, and a task that ended at exactly T did not overlap one that
	// started at T. Sorting the other way manufactures an overlap the hardware
	// never had.
	slices.SortFunc(edges, func(a, b edge) int {
		if a.ts != b.ts {
			return int(a.ts - b.ts)
		}
		return a.d - b.d
	})
	now, max := map[string]int{}, map[string]int{}
	for _, e := range edges {
		now[e.node] += e.d
		if now[e.node] > max[e.node] {
			max[e.node] = now[e.node]
		}
	}
	return max
}

// reapedOff names the workers whose attempts on these tasks were reaped: for
// each LEASE_EXPIRED, the ASSIGNED of the same epoch. Which worker lost a lease
// is nowhere on the task row — Commit NULLs the owner — so the journal's own
// pairing of the two events is the only record of it.
func (q *quad) reapedOff(t *testing.T, ids []fabric.TaskID) []string {
	t.Helper()
	in, args := inClause(ids)
	rows, err := q.db.Query(`SELECT DISTINCT json_extract(a.payload_json,'$.worker')
		FROM task_events x JOIN task_events a
		  ON a.task_id=x.task_id AND a.epoch=x.epoch AND a.type='ASSIGNED'
		WHERE x.task_id IN `+in+` AND x.type='LEASE_EXPIRED'`, args...)
	if err != nil {
		t.Fatalf("listing reaped workers: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var w sql.NullString
		if err := rows.Scan(&w); err != nil {
			t.Fatalf("listing reaped workers: %v", err)
		}
		if w.Valid {
			out = append(out, w.String)
		}
	}
	return out
}

// split is a per-node count, for the log lines.
func split(by map[string][]int64) map[string]int {
	out := map[string]int{}
	for node, v := range by {
		out[node] = len(v)
	}
	return out
}

// pct is the p-th percentile by nearest rank. Sorting a copy: the caller's
// slice is the batch's own order, and a helper that reorders it would make the
// next reading of it a different measurement.
func pct(v []int64, p int) int64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Clone(v)
	slices.Sort(s)
	i := (p*len(s) + 99) / 100
	if i < 1 {
		i = 1
	}
	return s[i-1]
}
