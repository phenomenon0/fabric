//go:build live

// This file's property is whether lease ownership is decided by one clock —
// the coordinator's, via store.Reap comparing lease_until against its own
// now() — or by whichever machine happens to be running the worker. That
// question is unanswerable on a fake clock: sched's fake clock is a value the
// test hands to the code under test, so "the injected clock" and "the worker's
// clock" are the same variable by construction, and a bug that let a worker's
// own view of time decide who holds a lease would be invisible. It is
// answerable only against a machine whose clock the coordinator does not
// control and does not agree with.
//
// skewInject below is not that fake clock, and the difference is the whole
// design. It steps the Pi's real system clock through timedatectl and date, on
// the far side of an ssh connection, before any worker starts. The worker
// process then reads a wrong OS clock it did not choose and cannot see is
// wrong — which is the situation being tested — while this test only ever
// reads omen's. Two machines, two clocks, and the disagreement between them is
// real even though the moment it began was chosen.
//
// It used to be inherited rather than chosen. The Pi 4 in this fleet has no
// battery-backed RTC, so until it was given an NTP source it could reach, it
// free-ran days behind omen on every boot. That was a real fault, and a
// reproducible test only by accident — fixing the fleet's timekeeping
// (ca62568) turned it into a test that could never pass again.
//
// If lease adjudication were ever rewritten to read a worker's advertised
// clock instead of comparing lease_until against the coordinator's own now()
// (sched/coordinator.go's c.now(), fed straight into store.Store.Reap), the
// Pi's skew would make the bug impossible to miss: leases reaped off it
// instantly, or never reaped at all. Landing in the same reap window as a node
// whose clock agrees with omen's to within a second is the only evidence there
// is that the coordinator never looked at the worker's clock at all.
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

// skewMinDrift is the floor this test demands of the Pi's measured skew before
// it trusts its own result. A bug that let a worker's clock decide lease
// ownership would already be visible at a skew of a few seconds against a 30 s
// LeaseTTL, but a few seconds is also comfortably inside ordinary NTP and
// ssh-round-trip jitter, so a test pinned there would flip on noise as often as
// on a real regression. An hour is nowhere near that line.
//
// It is a check on skewInject below, not on the weather. This test used to
// inherit its fault from the hardware: the Pi has no battery-backed RTC and,
// until it was given an NTP source it could actually reach, free-ran days
// behind omen on every boot. That made the test real but not reproducible —
// and the day the fleet was fixed (ca62568) it became a test that could only
// fail. The skew is now set on purpose, and this floor is what catches the
// injection silently not landing, which would otherwise leave the whole run
// asserting against a Pi in perfect sync.
const skewMinDrift = time.Hour

// skewInjected is how far back skewInject puts the Pi's clock. Comfortably over
// skewMinDrift so an ssh round trip cannot straddle the floor, and far short of
// the multi-day drift the hardware used to produce on its own — the property
// under test is that the coordinator's clock decides lease ownership, and one
// clock being hours wrong settles that as well as one being days wrong.
const skewInjected = 5 * time.Hour

// skewInject puts the Pi's clock skewInjected into the past and restores it
// when the test ends. It is the same shape as this suite's other faults — the
// kill -9 in TestFourNodes, the SIGSTOP in TestTwoNodes — a thing done to the
// fleet on purpose, at a known moment, and undone after.
//
// timesyncd has to be stopped before the clock can be moved, or it corrects the
// step within a poll and the test races its own fault. Restoring turns it back
// on rather than stepping the clock forward again, so the Pi re-syncs from the
// source it already has (omen, over the USB link — it has no internet route)
// and lands on the fleet's time rather than on this process's idea of it.
//
// The restore then waits for the step to actually land, because set-ntp true
// only enables the client — the correction arrives a poll later. Returning
// early would leave the next test in a full-suite run measuring a Pi that is
// still skewInjected behind and logging that as its evidence; TestFourNodes
// and TestResourcePlacement only log skew rather than assert on it, so nothing
// would fail, and a wrong number in a passing test's evidence is worse than a
// failure. Waiting here is what makes "undone after" true when it returns.
func skewInject(t *testing.T, h Host) {
	t.Helper()
	// Registered before the clock is touched: a failure between the two
	// commands below must still leave the fleet keeping time.
	t.Cleanup(func() {
		if _, err := h.Try("sudo -n timedatectl set-ntp true"); err != nil {
			t.Errorf("could not re-enable NTP on %s, so it is left with a clock %s behind the "+
				"fleet and every later run of this suite starts from a lie: %v", h.Addr, skewInjected, err)
			return
		}
		// Try rather than Skew: Skew fatals on a bad ssh round trip, and a
		// fatal raised from a cleanup would fail a test that already passed
		// over one flaky connection. Here a blip is just another poll.
		deadline := time.Now().Add(90 * time.Second)
		last := "no successful reading"
		for {
			out, err := h.Try("date -u +%s")
			if err != nil {
				last = fmt.Sprintf("last ssh attempt failed: %v", err)
			} else if sec, perr := strconv.ParseInt(strings.TrimSpace(out), 10, 64); perr != nil {
				last = fmt.Sprintf("last reading %q is not a Unix time", strings.TrimSpace(out))
			} else if d := time.Unix(sec, 0).Sub(time.Now()).Round(time.Second); d > -time.Minute && d < time.Minute {
				return
			} else {
				last = fmt.Sprintf("still %s off omen's clock", d)
			}
			if time.Now().After(deadline) {
				t.Errorf("NTP is back on at %s but it has not resynced after 90s (%s), so the injected "+
					"fault outlived the test that injected it and any later test measuring this node "+
					"is reading a lie", h.Addr, last)
				return
			}
			time.Sleep(2 * time.Second)
		}
	})
	h.Run(t, "sudo -n timedatectl set-ntp false")
	h.Run(t, fmt.Sprintf("sudo -n date -s '-%d seconds'", int64(skewInjected.Seconds())))
}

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

	// The fault goes in before a single binary is built, and the measurement
	// that follows is what proves it landed. Both are worth doing here rather
	// than after cross-compiling three binaries and standing up a coordinator:
	// this is the whole instrument the test depends on, and it costs four ssh
	// round trips to find out it is broken.
	skewInject(t, pi)
	skew := map[string]time.Duration{
		"depths-mac": mac.Skew(t),
		piNode:       pi.Skew(t),
		fedNode:      fed.Skew(t),
	}
	t.Logf("clock-skew: skew vs omen measured over ssh (`date -u +%%s`, halved round trip) — %v", skew)
	if d := skew[piNode]; d > -skewMinDrift && d < skewMinDrift {
		t.Fatalf("skewInject asked for %s of drift on the pi and its measured skew vs omen is only %s, "+
			"under this test's %s floor: the whole point of running this on the Pi is a disagreement "+
			"large enough that a coordinator reading the wrong clock would be unmissable, and %s is not "+
			"that. Check that `sudo -n timedatectl` and `sudo -n date` still run without a password "+
			"there — a silent sudo failure leaves the clock correct and everything below asserting "+
			"nothing", skewInjected, d, skewMinDrift, d)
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
