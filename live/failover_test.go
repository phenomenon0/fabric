//go:build live

package live

import (
	"context"
	"database/sql"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// standbyName is the second fabricd's process name. Same binary as coordName,
// separate name so the preflight and any human reading `pgrep -fl` can tell
// the two coordinators of one run apart, not just one run's from another's.
var standbyName = "fabricd-standby-" + runTag

// TestFailover is BLUEPRINT §13.1 on real hardware, and it is the case
// TestCoordRestart cannot reach: not a coordinator that died and came back,
// but two coordinators alive at once, each convinced it leads.
//
// A restart is the easy half. The process is gone, so there is exactly one
// opinion in the fleet at every instant and the only question is whether the
// new one picks up cleanly. The hard half is a partition: the leader is still
// running, still holding a ledger handle, still able to reach every worker —
// and its lease has expired underneath it. §13.1's fence exists for precisely
// this window, and nothing before this test has ever opened it.
//
// The shape:
//
//   - The bus is hosted by this test process, not by either coordinator. That
//     is not a convenience: a standby has to watch FABRIC_CELLS/coord.<cell>
//     while the leader is frozen, and if the leader hosts the KV then freezing
//     it freezes the very key the standby is watching. The lease could then
//     never be observed to expire. fabricd's -nats flag exists for this.
//
//   - The leader renews at -renew 10m. SIGSTOP cuts a process off from the KV
//     and from its workers alike, so the renewal interval is the only knob
//     that decides how long a thawed leader goes on believing it still leads.
//     At the §16 default it would race its own scheduler cycle on the way back
//     and usually exit before placing anything — testing that a deposed leader
//     dies politely, which is not the invariant in question. Ten minutes makes
//     it a leader that has not noticed yet, which is what a partition is.
//
//   - SIGSTOP, not kill -9. A killed leader cannot come back to contradict
//     anyone. This one does.
//
//   - The deposed leader is killed by this test once the fence has been
//     observed, and that kill stands in for the exit §13.1 says a coordinator
//     performs when it loses its lease. It has to, because of what the first
//     run of this test found: every coordinator op is subscribed in the NATS
//     queue group "coordinator" (sched/coordinator.go), so a deposed leader
//     that still holds its connection keeps receiving half of every worker's
//     start/renew/complete — and answers none of them. coord_epoch fences the
//     coordinator -> worker direction only; the worker -> coordinator lane is
//     load-balanced by subject and knows nothing about leadership. With the
//     leader held artificially alive by -renew 10m, the whole fleet's op lane
//     stays half black-holed for as long as the test lets it live. Measured
//     below rather than worked around.
//
// ponytail: both coordinators share one SQLite file, and keep sharing it now
// that §13.1 rule 3 is built (fabricd -replicate, replica/). Sharing isolates
// the fence and the takeover — the thing this test is for — from the
// replication, and it makes the test strictly harsher, because the stale
// leader's reaper and placer write into the same ledger the new leader is
// using rather than into a copy nobody reads. Replication is covered where it
// can be made to fail: replica/replica_test.go over an in-process bus, and a
// two-fabricd SIGKILL takeover on an external bus. Point the standby at its
// own -db and give both -replicate to exercise the two together, once there is
// a reason to test them coupled rather than separately.
func TestFailover(t *testing.T) {
	fo := setupFailover(t)

	// Batch 1 proves the leader is really leading before anything is broken.
	const batch = 12
	first := fo.submitProbe(t, batch, 1500)
	fo.awaitAll(t, first, drainBudget)
	epochBefore := fo.coordEpoch(t)
	t.Logf("failover: leader placed %d task(s) at coord_epoch %d", batch, epochBefore)

	// The partition. From here until SIGCONT there are two processes that
	// believe they are the coordinator for cell %s, and only one of them can
	// still renew.
	pid := fo.coord.Process.Pid
	if err := fo.coord.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("SIGSTOP to the leader fabricd pid %d: %v", pid, err)
	}
	frozen := time.Now()
	t.Logf("failover: SIGSTOP to leader pid %d", pid)
	// Unfreeze whatever happens below, or a failing test leaves a stopped
	// process holding a ledger handle for the next run to trip over.
	thawed := false
	t.Cleanup(func() {
		if !thawed {
			fo.coord.Process.Signal(syscall.SIGCONT)
		}
	})

	// Work submitted into the partition. Nobody can place it: the leader is
	// stopped and the standby does not lead yet. It is the backlog the standby
	// inherits, and it is what proves the takeover restored service rather than
	// merely moving a key.
	second := fo.submitProbe(t, batch, 1500)

	// cell.LeaseTTL from the leader's last renewal, plus the standby's own
	// retry interval. The freeze can land immediately after a renewal, so the
	// worst case is the full TTL — with -renew 10m the leader's last renewal
	// was at claim time, so in practice this is TTL from very close to setup.
	epochAfter := fo.awaitCoordEpoch(t, epochBefore+1, cell.LeaseTTL+20*time.Second)
	tookOver := time.Now()
	// Measured from the freeze this is the *remaining* lease, not a worst-case
	// RTO: with -renew 10m the leader's only renewal was at claim time, so the
	// standby claims at claim+LeaseTTL however late the freeze landed. The
	// worst case is the full cell.LeaseTTL, which is what a leader renewing at
	// the §16 default leaves behind.
	t.Logf("failover: standby claimed coord_epoch %d -> %d, %.1fs after the freeze (remaining lease; "+
		"worst case is the full %s)", epochBefore, epochAfter, tookOver.Sub(frozen).Seconds(), cell.LeaseTTL)

	// The standby is placing, which is the half of "service restored" that
	// works: ASSIGNED rows for the partition backlog appear under the new
	// epoch. Draining is the half that does not, and it is deliberately not
	// asserted here — see the op-lane measurement below.
	fo.awaitEvent(t, second, "ASSIGNED", tookOver, 60*time.Second)
	if n := fo.assignedSince(t, second, "omen", tookOver) + fo.assignedSince(t, second, "depths-mac", tookOver); n == 0 {
		t.Fatalf("no ASSIGNED row for the %d task(s) submitted during the partition landed after the "+
			"takeover: the standby claimed the key but never resumed placement", batch)
	}
	t.Logf("failover: standby resumed placement on the %d task(s) submitted during the partition", batch)

	// The op-lane measurement, and the reason it gets a fixed dwell rather than
	// whatever window the steps around it happen to leave.
	//
	// Two coordinators are now subscribed in the "coordinator" queue group, and
	// one of them is stopped. NATS round-robins each start/renew/complete
	// between them, so roughly half of every worker's fenced ops go to a
	// process that will never answer. The first run of this test measured that
	// plainly — starts, renews and completes all timing out for ~50 s. The
	// second measured zero, because its frozen window after the takeover
	// happened to be ~15 s and the batch had barely begun. Same hole, different
	// exposure: leaving the window to the timing of the surrounding steps makes
	// the number mean nothing.
	//
	// So: dwell here, with the leader frozen and the standby placing into it.
	// The count below is then a measurement of a named interval, and a zero is
	// itself a result — it would mean the server evicted the stalled client
	// (slow-consumer or ping timeout) fast enough to close the hole on its own.
	const opLaneDwell = 45 * time.Second
	time.Sleep(opLaneDwell)
	frozenLogs := fo.omenWorkerLog() + "\n" + fo.mac.Log(t)
	frozenTimeouts := strings.Count(frozenLogs, `err="context deadline exceeded"`)
	frozenStates := fo.states(t, second)
	t.Logf("failover: %s with a deposed leader still holding its share of the \"coordinator\" queue group: "+
		"%d worker op timeout(s), %d/%d of the partition backlog drained (states %v)",
		opLaneDwell, frozenTimeouts, frozenStates["succeeded"], batch, frozenStates)
	if frozenTimeouts == 0 {
		t.Logf("failover: no op timeouts in that window — the server dropped the stalled subscriber " +
			"before it could take a share of the lane, which bounds the hole without closing it")
	}

	// Batch 3 is the backlog the leader wakes up into. Submitted before the
	// thaw so that the stale leader's first scheduler cycle — which fires
	// immediately on SIGCONT, its sched.CycleEvery ticker being overdue — has
	// something to place. Without a backlog waiting, a deposed leader has
	// nothing to be wrong about and the fence is never exercised.
	third := fo.submitProbe(t, batch*3, 1500)

	if err := fo.coord.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatalf("SIGCONT to the leader fabricd pid %d: %v", pid, err)
	}
	thawed = true
	t.Logf("failover: SIGCONT to leader pid %d, %d task(s) queued for it to be wrong about",
		pid, batch*3)

	// Long enough for several of the thawed leader's sched.CycleEvery ticks to
	// reach a worker and be refused. Not a drain wait: nothing drains cleanly
	// while this process is alive, which is the point being measured.
	time.Sleep(20 * time.Second)

	// The fence. The thawed leader is on the same bus as the workers and can
	// reach every one of them; what stops it is Invariant XV at the worker,
	// which has already seen epochAfter and refuses anything below it. The
	// refusal rides back as AssignAck.error, and place.go logs it — so the
	// deposed leader's own log is where the evidence is.
	leaderLog := readFile(t, fo.coordLog)
	if !strings.Contains(leaderLog, "STALE_COORDINATOR") {
		t.Errorf("the deposed leader was thawed with %d task(s) queued and never had an assign refused as "+
			"STALE_COORDINATOR: either its scheduler cycle placed nothing before it noticed, or a worker "+
			"accepted work from a coordinator it had already seen superseded (§13.1 rule 2).\n"+
			"leader log tail:\n%s", batch*3, tail(leaderLog, 40))
	} else {
		t.Logf("failover: %d assign(s) from the deposed leader refused as STALE_COORDINATOR",
			strings.Count(leaderLog, "STALE_COORDINATOR"))
	}

	// The consequence of the unfenced op lane, now that the leader is awake and
	// taking a full share again. The delta is what accrued while it was thawed;
	// the drain fraction is what that costs. Neither number is asserted on —
	// they are the measurement this test exists to take, and a threshold would
	// only encode the throughput of whatever hardware ran it.
	workerLogs := fo.omenWorkerLog() + "\n" + fo.mac.Log(t)
	timeouts := strings.Count(workerLogs, `err="context deadline exceeded"`)
	stranded := append(append([]fabric.TaskID{}, second...), third...)
	by := fo.states(t, stranded)
	t.Logf("failover: deposed leader alive on the op lane, %d op timeout(s) total (%d during the freeze, "+
		"%d after the thaw); %d/%d task(s) drained (states %v) — the queue group has no epoch fence",
		timeouts, frozenTimeouts, timeouts-frozenTimeouts, by["succeeded"], len(stranded), by)

	// Now close it. In production the leader's own renew would have exited it
	// within cell.RenewEvery of losing the lease; -renew 10m is what holds it
	// alive long enough to observe the fence, so this kill is that exit.
	if err := fo.coord.Process.Kill(); err != nil {
		t.Fatalf("killing the deposed leader pid %d: %v", pid, err)
	}
	<-fo.coordDone
	t.Logf("failover: deposed leader pid %d killed (standing in for §13.1's exit-on-lost-lease)", pid)

	// With one coordinator again, everything the partition stranded drains.
	fo.awaitAll(t, second, drainBudget)
	fo.awaitAll(t, third, drainBudget)

	// The invariant the fence is for. history() fatals on anything but exactly
	// one COMPLETED, so this walk is the exactly-once check across all three
	// batches — including the ones that were in the ledger while two
	// coordinators were writing to it.
	all := append(append(append([]fabric.TaskID{}, first...), second...), third...)
	for _, id := range all {
		fo.history(t, id)
	}
	t.Logf("failover: %d task(s) across the partition, each with exactly one COMPLETED", len(all))
}

// ---- setup -----------------------------------------------------------------

type failoverFleet struct {
	*restartFleet
	standby     *exec.Cmd
	standbyDone <-chan struct{}
}

func setupFailover(t *testing.T) *failoverFleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test cannot host the bus: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	omenPat := bracket(localBin("linux", "amd64"))
	for _, pat := range []string{omenPat, bracket(coordName), bracket(standbyName)} {
		if out, _ := exec.Command("pgrep", "-fl", pat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
			t.Fatalf("omen already runs a process matching %s that this suite did not start:\n%s", pat, out)
		}
	}
	mac := Host{Addr: macAddr}
	mac.MustIdle(t)

	// probe only. §13.1 is about which coordinator gets obeyed, not about what
	// a handler computes, and pulling llama-swap and the Mac's mlx server into
	// this test would make a model server's mood able to fail a fencing check.
	coordBin := buildFabricd(t, filepath.Join(dir, coordName))
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))

	// This process hosts the bus. Both coordinators are clients of it, which is
	// the only arrangement in which freezing one of them leaves the leadership
	// key readable — see TestFailover's doc.
	b, err := natsbus.Open(ctx, natsbus.Config{
		Host: "0.0.0.0", Port: coordPort, Cell: liveCell,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("hosting the bus for both coordinators: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	dbPath := filepath.Join(dir, "fabric.db")
	joinURL := "nats://127.0.0.1:" + strconv.Itoa(coordPort)
	rc := &restartFleet{
		coordBin: coordBin, dbPath: dbPath, coordLog: filepath.Join(dir, "fabricd-leader.log"), b: b,
	}
	rc.coord, rc.coordDone = startCoord(t, coordBin, dbPath, rc.coordLog, liveCell, coordPort, false,
		"-nats", joinURL, "-renew", "10m")
	t.Cleanup(func() {
		if rc.coord != nil && rc.coord.Process != nil {
			// SIGCONT first: Kill does not reach a stopped process's exit path,
			// and a leader left stopped keeps its ledger handle open.
			rc.coord.Process.Signal(syscall.SIGCONT)
			rc.coord.Process.Kill()
			<-rc.coordDone
		}
	})
	// The standby cannot be started until the leader has actually claimed, or
	// the two race for the first epoch and which one becomes "the leader" is a
	// coin toss the rest of the test has no way to observe. Waiting on the key
	// existing rather than on a particular number: what the first epoch is
	// numbered is cell's business, not this test's.
	awaitLeadership(t, rc, 30*time.Second)

	fo := &failoverFleet{restartFleet: rc}
	standbyLog := filepath.Join(dir, "fabricd-standby.log")
	fo.standby, fo.standbyDone = startCoord(t, coordBin, dbPath, standbyLog, liveCell, coordPort, false,
		"-nats", joinURL)
	t.Cleanup(func() {
		if fo.standby != nil && fo.standby.Process != nil {
			fo.standby.Process.Kill()
			<-fo.standbyDone
		}
	})

	subSt, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening the ledger for direct submission: %v", err)
	}
	rc.subSt = subSt
	t.Cleanup(func() { subSt.Close() })

	f, err := fabric.Open(ctx, fabric.Config{
		Node: "failover-client", Cell: liveCell, Bus: b, Objects: filepath.Join(dir, "objects"),
		Log: slog.Default(),
	})
	if err != nil {
		t.Fatalf("fabric.Open (submission client): %v", err)
	}
	t.Cleanup(func() { f.Close() })

	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	rc.fleet = &fleet{f: f, db: db, mac: mac, omenLog: filepath.Join(dir, "omen-worker.log")}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, rc.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen", "-adapters", "probe")

	mac.Send(t, macBin)
	t.Cleanup(func() { mac.Stop(t); mac.Idle(t); mac.Purge(t) })
	mac.Start(t, "-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac", "-adapters", "probe")

	for _, node := range []string{"omen", "depths-mac"} {
		rc.awaitAdvert(t, node, 30*time.Second)
	}
	t.Logf("failover: leader + standby on a bus this test hosts (port %d); probe.echo on omen and depths-mac",
		coordPort)
	// Named so the numbers below are read against the timers that produce
	// them rather than against an assumed margin.
	t.Logf("failover: cell.LeaseTTL=%s sched.CycleEvery=%s; leader -renew 10m (partitioned, has not noticed)",
		cell.LeaseTTL, sched.CycleEvery)
	return fo
}

// awaitLeadership waits until coord.<cell> exists and names an epoch — the
// moment the first fabricd has won the CAS and not a moment before.
func awaitLeadership(t *testing.T, rc *restartFleet, budget time.Duration) {
	t.Helper()
	deadline := until(t, budget)
	for {
		if rc.tryCoordEpoch() != 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no fabricd claimed coord.%s within %s", liveCell, budget)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(b)
}

// tail is the last n lines, for a failure message that has to name what the
// deposed leader actually did without printing a whole run's log.
func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
