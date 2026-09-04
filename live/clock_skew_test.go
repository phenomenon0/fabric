//go:build live

// This file's property is whether lease ownership is decided by one clock —
// the coordinator's, via store.Reap comparing lease_until against its own
// now() — or by whichever machine happens to be running the worker. That
// question is unanswerable on an injected clock: a fake clock is set by the
// same test that reads it, so a bug that let a worker's own view of time
// decide who holds a lease would be invisible on it, because "the injected
// clock" and "the worker's clock" are the same value by construction. It is
// answerable only against a machine whose clock the coordinator does not
// control and does not agree with. The Pi 4 in this fleet has no
// battery-backed RTC — it free-runs from whatever NTP gave it at its last boot
// and, per setupSkew's own measurement below, sits days behind omen's clock
// today. If lease adjudication were ever rewritten to read a worker's
// advertised clock instead of comparing lease_until against the coordinator's
// own now() (sched/coordinator.go's c.now(), fed straight into
// store.Store.Reap), that node's multi-day skew would make the bug impossible
// to miss: leases reaped off it instantly, or never reaped at all. Landing in
// the same reap window as a node whose clock agrees with omen's to within a
// second is the only evidence there is that the coordinator never looked at
// the worker's clock at all.
package live

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net"
	"os/exec"
	"path/filepath"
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
	"github.com/phenomenon0/fabric/worker"
)

// skewMinDrift is the floor this test demands of the Pi's measured skew
// before it trusts its own result. A bug that let a worker's clock decide
// lease ownership would already be visible at a skew of a few seconds against
// a 30 s LeaseTTL, but a few seconds is also comfortably inside ordinary NTP
// and ssh-round-trip jitter, so a test pinned there would flip on noise as
// often as on a real regression. An hour is nowhere near that line — the Pi's
// observed skew is on the order of days — so demanding at least an hour keeps
// the test from quietly passing on a day the Pi's clock is closer to sane than
// usual while still being far short of the multi-day drift this fleet actually
// produces.
const skewMinDrift = time.Hour

// skewFleet is TestClockSkew's own two-remote-node fleet: omen's embedded
// coordinator, a worker on depths-mac (clock effectively in sync with omen)
// and a worker on the Pi (clock days out of sync), both serving nothing but
// probe.echo. fedora-1 is measured for its skew and never given a worker —
// its clock is not the one this test needs, and starting a fourth process
// under it would exercise nothing the two extremes below do not already
// cover.
type skewFleet struct {
	*fleet
	pi, fed Host
	piArgs  []string
	// skew is each remote host's clock minus omen's, from Host.Skew. It is
	// measured before a single binary is built (see setupSkew) so the test
	// can refuse to run at all rather than pass having checked nothing
	// discriminating, and it is threaded through every log line below so a
	// reader can see the skew and the reap latency on the same line.
	skew map[string]time.Duration
}

// TestClockSkew is BLUEPRINT §16/§10 read for clock disagreement rather than
// for the crash or freeze BLUEPRINT §17 row 2 already covers on one node at a
// time: two workers whose clocks disagree with omen's and with each other by
// roughly 4.6 days, killed back to back, have to be reaped inside the exact
// same coordinator-defined window — because that window (sched.LeaseTTL minus
// worker.HeartbeatEvery, up to §17 row 1's 35 s) names no machine's clock but
// the coordinator's own. Two-node crash and unplug already prove the reap
// timing floor and ceiling hold on the Mac and on the Pi separately; what
// they do not show is that the same run, on the same coordinator, reaps both
// at the same real-world speed despite one of them being wrong about what day
// it is. The failure this guards against is the worst kind: a lease
// adjudicated on the wrong clock either never expires (the dead worker's
// stale claim stands and a live re-placement clashes with a corpse that never
// let go) or expires so fast it steals an attempt from a worker that was
// merely slow — either way, the same task can end up believed-held by two
// workers at once.
func TestClockSkew(t *testing.T) {
	sf := setupSkew(t)

	t.Logf("clock-skew: measured skew vs omen — depths-mac=%s pi=%s fedora-1=%s (omen=0 by definition, "+
		"it is the clock store.Reap actually reads)",
		sf.skew["depths-mac"], sf.skew[piNode], sf.skew[fedNode])

	const n = 3
	macIDs := sf.submitProbe(t, "depths-mac", n, holdSleep)
	piIDs := sf.submitProbe(t, piNode, n, holdSleep)
	ids := append(append([]fabric.TaskID{}, macIDs...), piIDs...)

	sf.awaitRunning(t, macIDs, "depths-mac", 1, 90*time.Second)
	sf.awaitRunning(t, piIDs, piNode, 1, 90*time.Second)

	// Snapshotted right before the kill, exactly like R1's crash and R4's
	// unplug: an assertion made over the whole batch could not tell "the
	// coordinator failed to reap a killed lease" from "the kill arrived after
	// the probe had already finished", and the second is this test losing a
	// race with itself rather than the fabric doing anything wrong.
	macInflight := sf.runningIDs(t, macIDs, "depths-mac")
	piInflight := sf.runningIDs(t, piIDs, piNode)
	if len(macInflight) == 0 || len(piInflight) == 0 {
		t.Fatalf("nothing was in flight on one of the two nodes when the kill was about to land "+
			"(depths-mac=%d, pi=%d); this run interrupted no attempt on that node and the comparison "+
			"below has only one side", len(macInflight), len(piInflight))
	}

	macPid, piPid := sf.mac.Pid(t), sf.pi.Pid(t)
	sf.mac.Signal(t, "KILL")
	sf.pi.Signal(t, "KILL")
	// Dated after both signals, not before either: the ssh round trip to each
	// host is a few hundred milliseconds against a multi-second window, and
	// dating the kill before it lands would make every reap below look faster
	// than it was — in the direction that turns a healthy coordinator into a
	// floor violation. Same convention two_node_test.go's crash uses.
	killed := time.Now()
	t.Logf("clock-skew: kill -9 sent to depths-mac (pid %d, skew %s) and pi (pid %d, skew %s); in flight "+
		"depths-mac=%v pi=%v", macPid, sf.skew["depths-mac"], piPid, sf.skew[piNode], macInflight, piInflight)

	reapBudget := sched.LeaseTTL + 2*sched.CycleEvery + 30*time.Second
	macReapAt := sf.awaitEvent(t, macInflight, "LEASE_EXPIRED", killed, reapBudget)
	piReapAt := sf.awaitEvent(t, piInflight, "LEASE_EXPIRED", killed, reapBudget)
	macReap, piReap := macReapAt.Sub(killed), piReapAt.Sub(killed)
	t.Logf("clock-skew: reap latency depths-mac=%.1fs (skew %s) pi=%.1fs (skew %s), both against one "+
		"coordinator's LeaseTTL %s", macReap.Seconds(), sf.skew["depths-mac"], piReap.Seconds(),
		sf.skew[piNode], sched.LeaseTTL)

	// The tripwire. Both bounds are the same two numbers R1's crash and R4's
	// unplug already enforce per node — sched.LeaseTTL minus
	// worker.HeartbeatEvery on the floor, §17 row 1's 35 s on the ceiling —
	// and neither term is a function of any worker's clock. If store.Reap
	// were ever changed to weigh a worker's own advertised time, the Pi's
	// days of skew would push its reap latency wildly outside this same
	// window while depths-mac's stayed put, which is exactly what the
	// per-node loop below is positioned to catch: not two separate pass/fail
	// checks that happen to both be green, but the SAME window applied to a
	// node the coordinator agrees with and a node it does not.
	floor := sched.LeaseTTL - worker.HeartbeatEvery
	ceil := 35 * time.Second
	for _, c := range []struct {
		node string
		reap time.Duration
	}{{"depths-mac", macReap}, {piNode, piReap}} {
		skew := sf.skew[c.node]
		if c.reap < floor {
			t.Errorf("%s's lease was reaped %.1fs after the kill, sooner than the %s a live worker is "+
				"guaranteed, and this node's clock is %s away from omen's: reaping early specifically on "+
				"the skewed node would mean the coordinator let that node's own clock, not its own, take "+
				"an attempt back from a worker that was merely slow", c.node, c.reap.Seconds(), floor, skew)
		}
		if c.reap > ceil {
			t.Errorf("%s's lease took %.1fs to reap, past §17 row 1's %s ceiling, and this node's clock "+
				"is %s away from omen's: a reap that runs slow specifically on the skewed node is evidence "+
				"the coordinator's timing is reading that node's clock rather than its own",
				c.node, c.reap.Seconds(), ceil, skew)
		}
	}

	// Bring both back and let the batch drain, so the double-commit guard
	// below has something to check: a killed worker's stale attempt has to
	// lose to the re-placement's, on both nodes, whichever one's clock is
	// wrong.
	sf.mac.Start(t, sf.macArgs...)
	sf.pi.Start(t, sf.piArgs...)
	sf.awaitAll(t, ids, drainBudget)

	for _, g := range []struct {
		node     string
		ids      []fabric.TaskID
		inflight []fabric.TaskID
	}{{"depths-mac", macIDs, macInflight}, {piNode, piIDs, piInflight}} {
		was := map[fabric.TaskID]bool{}
		for _, id := range g.inflight {
			was[id] = true
		}
		for _, id := range g.ids {
			// history fatals outright if a task shows more than one COMPLETED
			// event — the double commit this whole test exists to guard
			// against — so every call below is itself part of the tripwire,
			// not just the epoch check that follows it.
			o, rep := sf.probeOutcome(t, id)
			if o.node != g.node {
				t.Errorf("probe %s was pinned to %s and the ledger says it finished on %s", id, g.node, o.node)
			}
			if rep.GetNode() != g.node {
				t.Errorf("probe %s was pinned to %s and its own reply says it ran on %q", id, g.node, rep.GetNode())
			}
			if !was[id] {
				continue // not running at the moment of the kill; nothing to check about the reap
			}
			if o.expired == 0 {
				t.Errorf("probe %s was running on %s when it was killed but records no LEASE_EXPIRED: a "+
					"result from a dead process on a %s-skewed clock was committed with no reap at all",
					id, g.node, sf.skew[g.node])
			}
			if o.epoch <= o.expiredEpoch {
				t.Errorf("probe %s committed at epoch %d, not past the reaped attempt's epoch %d: on a "+
					"node %s away from omen's clock, the killed worker's own stale attempt was the one "+
					"that won", id, o.epoch, o.expiredEpoch, sf.skew[g.node])
			}
		}
	}
	t.Logf("clock-skew: %d probes drained clean across both kills, exactly one COMPLETED each, no lease "+
		"outcome distinguishable by which node's clock was right", len(ids))
}

// ---- setup -----------------------------------------------------------------

func setupSkew(t *testing.T) *skewFleet {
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
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for node omen in "+
			"this run:\n%s\nstop it first: pkill -f %s", localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	mac := Host{Addr: macAddr}
	pi := Host{Addr: piAddr}
	fed := Host{Addr: fedAddr}
	for _, h := range []Host{mac, pi} {
		h.MustIdle(t)
	}

	// Skew, measured before a single binary is built. This is the whole
	// instrument the test depends on, so it is worth failing fast and cheaply
	// (three ssh round trips) rather than after cross-compiling three
	// binaries and standing up a coordinator.
	skew := map[string]time.Duration{
		"depths-mac": mac.Skew(t),
		piNode:       pi.Skew(t),
		fedNode:      fed.Skew(t),
	}
	t.Logf("clock-skew: skew vs omen measured over ssh (`date -u +%%s`, halved round trip) — %v", skew)
	if d := skew[piNode]; d > -skewMinDrift && d < skewMinDrift {
		t.Fatalf("pi's measured skew vs omen is only %s, under this test's %s floor: the whole point of "+
			"running this on the Pi is a disagreement large enough that a coordinator reading the wrong "+
			"clock would be unmissable, and %s is not that — rerun once the Pi has drifted further from "+
			"NTP (it has no battery-backed RTC and free-runs from its last boot)", d, skewMinDrift, d)
	}

	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, localBin("linux", "arm64")))

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
	dbPath := filepath.Join(dir, "fabric.db")
	// No Config.Now: the whole point of this file is the real wall clock on
	// three real machines, so the coordinator gets none of the injection the
	// non-live suites use to skip past a 30 s lease.
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b, Log: slog.Default(),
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

	sf := &skewFleet{
		fleet: &fleet{f: f, db: db, mac: mac, omenLog: filepath.Join(dir, "omen-worker.log")},
		pi:    pi, fed: fed, skew: skew,
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, sf.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen", "-adapters", "probe")

	sf.macArgs = []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac", "-adapters", "probe",
	}
	sf.piArgs = []string{"-nats", piNats, "-cell", liveCell, "-node", piNode, "-adapters", "probe"}
	for _, h := range []struct {
		host Host
		bin  string
		args []string
	}{{mac, macBin, sf.macArgs}, {pi, piBin, sf.piArgs}} {
		h.host.Send(t, h.bin)
		// Registered before Start so cleanup also runs if Start fails halfway.
		host := h.host
		t.Cleanup(func() { host.Stop(t); host.Idle(t); host.Purge(t) })
		h.host.Start(t, h.args...)
	}

	for _, node := range []string{"omen", "depths-mac", piNode} {
		deadline := until(t, 15*time.Second)
		for {
			if _, ok := sf.advert(t, node); ok {
				break
			}
			if time.Now().After(deadline) {
				logs := sf.omenWorkerLog()
				if node == "depths-mac" {
					logs = sf.mac.Log(t)
				} else if node == piNode {
					logs = sf.pi.Log(t)
				}
				t.Fatalf("%s never advertised probe.echo within 15s; its worker log:\n%s", node, logs)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	t.Logf("clock-skew: fleet up — probe.echo on omen, depths-mac and %s; skew vs omen %v", piNode, skew)
	return sf
}

// ---- fleet helpers -----------------------------------------------------

// submitProbe enqueues n probes pinned to one node by its advertised `node`
// attribute — the same attribute filter R4's quad.submitProbe uses, repeated
// here because this file's fleet type is its own.
func (sf *skewFleet) submitProbe(t *testing.T, node string, n, sleepMS int) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), sf.f, "probe.echo",
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("skew-%s-%d", node, i), SleepMs: uint32(sleepMS)},
			fabric.Queue(liveQueue), fabric.Attr("node", node))
		if err != nil {
			t.Fatalf("submit probe %d pinned to %s: %v", i, node, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// probeOutcome is a probe's ledger history plus its own reply, the same shape
// R4's quad.probeOutcome reads — this file just has no quad to hang it off.
func (sf *skewFleet) probeOutcome(t *testing.T, id fabric.TaskID) (outcome, *fabricv0.ProbeReply) {
	t.Helper()
	o, result := sf.history(t, id)
	var rep fabricv0.ProbeReply
	if err := proto.Unmarshal(result, &rep); err != nil {
		t.Fatalf("probe %s reply: %v", id, err)
	}
	return o, &rep
}
