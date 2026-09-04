//go:build live

package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
	piNode  = "pi"
	fedAddr = "omen@fedora-1"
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

	// freezeSleep is (e)'s, and it has to outlast the freeze itself
	// (LeaseTTL + CycleEvery + 5 s) by enough that the handler is still running
	// when the process thaws: a probe that had already returned would have its
	// attempt ended by the finished handler racing the renew tick, and the
	// worker-side expiry (e) exists to observe might never be the thing that
	// ended it. Under probe.echo's own 2-minute advertised timeout.
	freezeSleep = 60000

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

// piNats and fedNats are the addresses those two nodes dial back on. Vars
// rather than consts only because the coordinator's port is now chosen per run;
// the routes themselves are as fixed as ever. The Pi comes in over the USB
// gadget link and not the tailnet — it has no route to omen's tailscale address
// at all (§9.3's note about the island), and the gadget link is the point,
// since one of the two round trips (d) measures is a 0.2 ms USB link and the
// other is Tailscale over wifi. fedora-1 reaches omen only on the tailnet: its
// LAN interface answers on a different sshd and has no route back here, so it
// uses the same address the Mac does.
var (
	piNats  = coordURL("10.55.0.4")
	fedNats = coordURL(omenAddr)
)

// quad is the four-node fleet. It embeds R1's two-node fleet rather than
// restating it: the ledger readers, the drain waits, the cross-compiler and
// omen's local worker are the same code against the same coordinator, and a
// second copy would be a second opinion about what the journal means.
type quad struct {
	*fleet
	pi, fed Host
	piArgs  []string
	// cpu is each node's advertised cpu_milli, read from its advert. Never
	// hardcoded: the ceiling in (a) is "what this node said it had", and a
	// literal here would make the assertion a statement about this file.
	cpu map[string]int64
	// skew is each host's clock minus omen's. It is reported, not enforced:
	// since Assign carries the lease as a duration (§10 lease_ms) no deadline in
	// this fabric is a subtraction across two machines' clocks, so a fleet out
	// of sync is a fact about the fleet rather than a precondition of the suite.
	// It is logged because the number is what makes (e) worth running on the Pi
	// rather than on the Mac: that node read ~4.6 days behind omen for as long as
	// it had no NTP source it could reach, and while the grant was an instant its
	// worker-side expiry was dead there.
	skew map[string]time.Duration
}

// TestFourNodes is BLUEPRINT §17 row 2 across heterogeneous hardware: an x86
// GPU box, an Apple Silicon box, a Raspberry Pi 4 on a USB gadget link and a
// headless x86 machine on the tailnet, sharing exactly one capability
// (probe.echo) and two of them also serving llm.generate.
//
// The sub-tests are the claims that only get interesting once the nodes are not
// interchangeable: work spreads across all of them without any node exceeding
// what it advertised (and the smallest node is filled to exactly what it did),
// the advert decides where work can go both by capability name and by
// attribute, a node that is unplugged has its work finished by the others, the
// two links have measurably different round trips, and a worker frozen past its
// lease abandons the attempt on its own clock — which on this fleet means the
// clock of a machine days out of sync with the coordinator.
func TestFourNodes(t *testing.T) {
	q := setup4(t)

	t.Run("spread", q.spread)
	t.Run("filter", q.filter)
	t.Run("unplug", q.unplug)
	t.Run("latency", q.latency)
	t.Run("freeze", q.freeze)
}

func setup4(t *testing.T) *quad {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight, all of it fatal: a live test that quietly checked nothing is
	// worse than a red one.
	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	// Scoped to this run's binary name: a worker from a suite running beside
	// this one lives in its own cell and cannot answer for this run's node
	// omen, so refusing to start next to it would only make parallel stages
	// impossible. MustIdle logs the neighbours on each remote host.
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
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
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, localBin("linux", "arm64")))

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
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
	// The coordinator's own placement log. The ledger cannot answer what (b) and
	// (c) need to ask — a worker that is dead, or that does not serve the
	// capability, never acks, and ASSIGNED is only written after an ack, so a
	// coordinator that keeps *choosing* it writes nothing to the ledger at all.
	// It records every "fabric/sched: assign*" line at any level (see
	// assignLog.Enabled), so what these two sub-tests can see does not depend
	// on a level chosen in another package — today's refusals are Warn and
	// Info, and §7's ADMISSION_REJECTED is already Debug.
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

	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	q := &quad{
		fleet: &fleet{f: f, db: db, mac: mac, assigns: assigns,
			omenLog: filepath.Join(dir, "omen-worker.log")},
		pi: pi, fed: fed, cpu: map[string]int64{}, skew: map[string]time.Duration{},
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, q.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen",
		"-adapters", "probe,llamaswap", "-resources", "vram_bytes=24GiB",
		"-max-concurrency", fmt.Sprint(workerConcurrency))

	q.macArgs = []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "probe,openai", "-openai.base", mlxURL, "-openai.server", "mlx",
		"-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	// The Pi and fedora-1 serve probe.echo and nothing else: neither has a
	// model server, and (b) is the assertion that placement knows it.
	q.piArgs = []string{
		"-nats", piNats, "-cell", liveCell, "-node", piNode,
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	fedArgs := []string{
		"-nats", fedNats, "-cell", liveCell, "-node", fedNode,
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	for _, h := range []struct {
		host Host
		bin  string
		args []string
	}{{mac, macBin, q.macArgs}, {pi, piBin, q.piArgs}, {fed, omenBin, fedArgs}} {
		h.host.Send(t, h.bin)
		// Registered before Start so cleanup also runs if Start fails halfway.
		host := h.host
		t.Cleanup(func() { host.Stop(t); host.Idle(t); host.Purge(t) })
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
	for _, n := range []struct {
		node string
		h    Host
	}{{"depths-mac", mac}, {piNode, pi}, {fedNode, fed}} {
		q.skew[n.node] = n.h.Skew(t)
	}
	t.Logf("fleet: cpu_milli %v; llm.generate on omen=%s depths-mac=%s; probe.echo on all four; "+
		"clock skew vs omen %v (measured, not required: §10's lease_ms makes every worker-side "+
		"deadline two readings of one machine's clock)", q.cpu, q.omenModel, q.macModel, q.skew)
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
	// arches is a literal, and a node missing from it makes the hardware check
	// below compare "" against "": the one assertion that this is four machines
	// would pass for a fleet of four processes on omen.
	for node := range q.cpu {
		if arches[node] == "" {
			t.Fatalf("node %s is in the fleet but not in arches, so no probe of its can be checked "+
				"against the hardware it claims to run on", node)
		}
		// The one pair `arch` cannot separate. omen and fedora-1 are both
		// linux/amd64 and run the same binary, so until here the only thing
		// tying the fedora worker to the fedora machine was that setup4 shelled
		// out over `ssh omen@fedora-1` — an ssh alias change, a stale
		// ~/.ssh/config or a hand-started omen worker wearing `-node fedora-1`
		// would produce exactly this run's green split. cpu_milli is
		// runtime.NumCPU()*1000 on the machine that started, so the advert
		// already carries a per-machine discriminator for that pair; it was
		// only being printed.
		if want := cpus[node]; q.cpu[node] != want {
			t.Errorf("node %s advertises cpu_milli %d but %s has %d cores: this worker is not running "+
				"on the machine its -node flag names, so every per-node number in this test is about "+
				"the wrong box", node, q.cpu[node], node, want/1000)
		}
	}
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
		// The ledger names the worker the coordinator assigned; the payload
		// names the machine that executed. They have to be the same machine —
		// a reply from somewhere else would make every per-node number below a
		// statement about the wrong node.
		if o.probe.GetNode() != o.node {
			t.Errorf("probe %s was assigned to %s and its reply says it ran on %s",
				id, o.node, o.probe.GetNode())
		}
		// And the executing machine's own statement of what hardware it is.
		// This is what makes the batch demonstrably heterogeneous rather than
		// four processes on omen wearing four -node flags: darwin/arm64 and
		// linux/arm64 cannot be produced here at all. It does not separate
		// fedora-1 from omen — both are linux/amd64 — and nothing on the wire
		// can; what puts that worker on another machine is that setup4 starts
		// it over ssh omen@fedora-1 and (d) measures its round trip over the
		// tailnet.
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
	held, most := q.occupancy(t, ids)
	for node, cpu := range q.cpu {
		allow := int(cpu / 1000)
		p50, p95 := pct(lat[node], 50), pct(lat[node], 95)
		t.Logf("spread: node=%s completed=%d max_concurrent=%d..%d allowed=%d (cpu_milli %d) p50=%dms p95=%dms",
			node, len(lat[node]), held[node], most[node], allow, cpu, p50, p95)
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
	//
	// Read off `most`, the generous sweep: this is the only assertion here whose
	// safe direction is upward, and charging it the conservative tie-break would
	// fail a fleet that did fill the node on nothing worse than one probe ending
	// on the same millisecond another began.
	if pi := int(q.cpu[piNode] / 1000); most[piNode] < pi {
		t.Errorf("%s peaked at %d concurrent probes of the %d it advertised: this batch never filled "+
			"the only node on the fleet whose cpu_milli can bind, so the ceiling checks above passed "+
			"without anything having to enforce a ceiling", piNode, most[piNode], pi)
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

// cpus is each machine's core count times 1000 — what cmd/fabric-worker derives
// its advertised cpu_milli from (runtime.NumCPU()*1000). It is the only thing
// on the wire that tells omen and fedora-1 apart: same GOOS/GOARCH, same
// binary, 16 cores against 8.
var cpus = map[string]int64{
	"omen": 16000, "depths-mac": 28000, piNode: 4000, fedNode: 8000,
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
	t0 := time.Now()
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
	// Both model nodes, not one. Every task here is unconstrained, so a filter
	// that had collapsed the fleet to a single llm.generate candidate would
	// produce the identical "nothing on the CPU nodes" pass above — the claim
	// is that §8 chose between the two that can serve it, and one empty column
	// is a fabric that can only ever place on one machine.
	for _, node := range []string{"omen", "depths-mac"} {
		if on[node] == 0 {
			t.Errorf("%s advertises llm.generate with a loaded model and completed none of the %d "+
				"unconstrained tasks (split %v): §8 never chose it", node, n, on)
		}
	}
	// The ledger can only show where work *landed*. The stronger claim is that
	// the two CPU nodes were never even candidates: an assign to a node that
	// does not serve the capability has nobody subscribed, so it times out and
	// is logged rather than written to the journal — the count above stays zero
	// while every cycle burns a placement pass on a machine that cannot do the
	// work.
	if late := q.assigns.sinceOn(t0, piNode, fedNode); len(late) > 0 {
		t.Errorf("the coordinator tried to place llm.generate on %s/%s %d time(s), first %v: neither "+
			"advertises the capability, so §8's filter never had them as candidates",
			piNode, fedNode, len(late), late[0])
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
	q.awaitRunning(t, ids, piNode, 3, 2*time.Minute)

	pid := q.pi.Pid(t)
	doomed := q.assignedWorkers(t, ids, piNode)
	// Fatal, and before the kill: every assertion about the dead worker below
	// is quantified over this list, so an empty one turns the whole sub-test
	// into a green run that checked nothing.
	if len(doomed) == 0 {
		t.Fatalf("no ASSIGNED event names a %s worker for this batch, so the ledger cannot say the "+
			"killed process ever held any of it", piNode)
	}
	// The advert of the process about to die, so the restart at the bottom can
	// be told apart from its own corpse: the row outlives the process.
	dead, ok := q.advert(t, piNode)
	if !ok {
		t.Fatalf("%s has no advert in the ledger just before the kill", piNode)
	}
	inflight := q.runningIDs(t, ids, piNode)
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
		// §17 row 2's criterion is "re-placed exactly once", and attempts is not
		// derivable from expired: a worker that acks and then hands the task
		// back with a retryable error writes an ASSIGNED with no LEASE_EXPIRED,
		// so a probe that cost three attempts would pass the reap checks alone.
		// This is the one set the sub-test exists to measure, and it was the
		// only one without the bound.
		if o.attempts != o.expired+1 {
			t.Errorf("probe %s lost %d lease(s) but was assigned %d times; one death must cost "+
				"exactly one re-placement", id, o.expired, o.attempts)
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
		if workerNode(w) != piNode {
			t.Errorf("an attempt in this batch was reaped off worker %s, which was never killed: the "+
				"coordinator took a lease from a live worker, and Invariant I only allows it to take "+
				"one from a worker that stopped renewing", w)
		}
	}
	// And it stopped *choosing* the dead worker. This cannot be asked of the
	// ledger: ASSIGNED is written when the worker acks, and a process killed
	// with -9 acks nothing, so a coordinator that picks the corpse every cycle
	// writes no row at all — the assign fails, the task goes back, and a
	// ledger-side count is zero while the fleet burns a placement pass per
	// cycle on a machine that is not there. The coordinator's own log is the
	// only witness, which is why crash asks it the same way.
	//
	// The cutoff is the kill plus the two intervals §6 and §7 are allowed:
	// WorkerDeadAfter for the advert to go stale, and one CycleEvery because a
	// pass that started just before it did is still choosing from that
	// snapshot.
	cutoff := killed.Add(sched.WorkerDeadAfter + sched.CycleEvery)
	if late := q.assigns.since(cutoff, doomed); len(late) > 0 {
		t.Errorf("the coordinator was still trying to place work on the killed %s worker %v %s after "+
			"the kill — %d attempt(s), first %v: §6 ages an advert out in %s and placement must stop "+
			"offering work to it", piNode, doomed, sched.WorkerDeadAfter+sched.CycleEvery,
			len(late), late[0], sched.WorkerDeadAfter)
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
			// GetNode is the -node flag echoed back; GetArch is the hardware.
			// The Pi's link is the one whose 0.2 ms number only means anything
			// if the far end really is the arm64 board on the gadget cable.
			if want := arches[node]; rep.GetArch() != want {
				t.Fatalf("probe.echo %d pinned to %s was answered by a %s machine, not the %s this "+
					"link is supposed to reach", i, node, rep.GetArch(), want)
			}
		}
		t.Logf("latency: node=%s calls=%d p50=%.1fms p95=%.1fms min=%.1fms max=%.1fms",
			node, n, float64(pct(rtt, 50))/1000, float64(pct(rtt, 95))/1000,
			float64(slices.Min(rtt))/1000, float64(slices.Max(rtt))/1000)
	}
}

// ---- (e) freeze ----------------------------------------------------------

// freeze is §16's worker-side lease expiry on the node whose clock is wrong.
//
// The Pi, not the Mac (which is where R1's stall froze a worker), because the
// Pi is the machine that makes the property falsifiable: it has no RTC battery
// and no internet route, so every boot without a reachable time source puts its
// clock days out — setup4 measured about 4.6 days behind omen's every run until
// it was pointed at omen over the USB link. While Assign carried the grant only
// as an instant on the coordinator's clock (lease_until), a 30 s lease landed
// there dated 4.6 days out, and RenewAll — the ONLY worker-side expiry there is
// — could never fire. What that costs is the second half of Invariant XII: the renew
// round trip is exactly what a frozen or partitioned worker cannot complete, so
// nothing aborts, the handler runs to completion past a lease the coordinator
// has already re-placed, and the task takes effect twice. On probe.echo that is
// invisible (it is idempotent, which is why the reap tests can use it); on the
// display and reboot lane §15.2 puts on this same Pi it is a second reboot.
//
// So the assertion is the worker's own log line, per frozen task, and not the
// task outcome: a coordinator-side fence refusing the late Complete produces the
// right outcome either way, and that is the check R1's stall already makes.
// SIGSTOP rather than a pulled cable because it is the honest version — the
// process keeps its lease, its socket and its ledger and simply stops being
// scheduled.
//
// The probes sleep longer than the freeze on purpose: the handler has to still
// be running when the process thaws, or the renew tick and the finished handler
// race and the abort this is about may never be the thing that ends the attempt.
func (q *quad) freeze(t *testing.T) {
	const n = 8
	ids := q.submitProbe(t, n, freezeSleep, "")
	q.awaitRunning(t, ids, piNode, 1, 2*time.Minute)

	// Before the signal, not after: a t.Fatal on the far side of a SIGSTOP
	// leaves the worker frozen, and Host.Stop's SIGTERM cannot be delivered to a
	// stopped process.
	before := q.pi.LogSize(t)
	inflight := q.runningIDs(t, ids, piNode)
	if len(inflight) == 0 {
		t.Fatalf("nothing was running on %s when the freeze was about to land, so no attempt was "+
			"holding a lease for its own worker to expire", piNode)
	}
	q.pi.Signal(t, "STOP")
	held := sched.LeaseTTL + sched.CycleEvery + 5*time.Second
	t.Logf("freeze: SIGSTOP to the %s worker (clock skew %v), %d probe(s) in flight: %v; holding for %s",
		piNode, q.skew[piNode], len(inflight), inflight, held)
	time.Sleep(held)
	q.pi.Signal(t, "CONT")

	q.awaitAll(t, ids, drainBudget)
	tail := q.pi.LogFrom(t, before)
	for _, id := range inflight {
		o := q.probeOutcome(t, id)
		if o.expired == 0 {
			t.Errorf("probe %s was running on %s when it froze past its lease and records no "+
				"LEASE_EXPIRED, so the coordinator never reaped the attempt this sub-test is about", id, piNode)
			continue
		}
		// The line RenewAll writes when the grant it is holding has run out on
		// this worker's own clock, before it even tries to renew.
		if !expiredHere(tail, string(id)) {
			t.Errorf("the %s worker never expired its own lease on probe %s (%s past a %s grant): its "+
				"deadline is not being measured on its own clock, so on this node — %v out of sync with "+
				"the coordinator — a partitioned handler runs to completion past a lease that has been "+
				"given away.\nIts log for the freeze was:\n%s",
				piNode, id, held, sched.LeaseTTL, q.skew[piNode], tail)
		}
		if o.epoch <= o.expiredEpoch {
			t.Errorf("probe %s committed at epoch %d, not past the reaped attempt's epoch %d: the "+
				"thawed worker's result was the one that won", id, o.epoch, o.expiredEpoch)
		}
	}
	t.Logf("freeze: %d attempt(s) frozen past a %s lease on %s; every one expired by the worker itself "+
		"and committed at a later epoch, one COMPLETED each", len(inflight), sched.LeaseTTL, piNode)
}

// expiredHere reports whether the worker cancelled this task's handler because
// the grant it was holding ran out — RenewAll's own check, the one that does not
// need the coordinator to answer. Deliberately not "lease lost", which is the
// coordinator naming it in a RenewAck: that path needs the round trip a frozen
// or partitioned worker cannot make, so accepting it would let this pass on the
// exact failure it exists to catch.
func expiredHere(log, id string) bool {
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, id) && strings.Contains(line, "fabric/worker: lease expired") {
			return true
		}
	}
	return false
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
// worker_id is "<node>.<boot_id>", so a new process is always a new id.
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

// occupancy is the largest number of these tasks any node held at once,
// reconstructed from the journal by sweeping every attempt's ASSIGNED and the
// event that ended it. It answers with BOTH bounds, because its two callers
// want the error to fall in opposite directions and one number cannot serve
// them: `low` assumes an end and a start on the same millisecond did not
// overlap, `high` assumes they did.
//
// The journal's resolution is milliseconds and a busy node's edges do collide,
// so a single sweep is only ever a bound. `low` is the one that is safe to
// compare against a ceiling — it can under-count, and under-counting cannot
// invent an over-booked node — while `high` is the one that is safe to compare
// against a floor, since only a peak that is low even under the most generous
// reading is evidence that the node was never filled. Reading the floor off
// `low`, as this did, made a healthy fleet red on one coincident millisecond.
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
func (q *quad) occupancy(t *testing.T, ids []fabric.TaskID) (low, high map[string]int) {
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
				open[k] = held{workerNode(p.Worker), ts}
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
	// The same edge list swept twice, differing only in what a tie means.
	// endsFirst is "a task that ended at exactly T did not overlap one that
	// started at T"; the other reading is that it did.
	peak := func(endsFirst bool) map[string]int {
		slices.SortFunc(edges, func(a, b edge) int {
			if a.ts != b.ts {
				return int(a.ts - b.ts)
			}
			if endsFirst {
				return a.d - b.d
			}
			return b.d - a.d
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
	return peak(true), peak(false)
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
