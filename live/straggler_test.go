//go:build live

package live

import (
	"context"
	"database/sql"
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
	// stragFastMS is the fast lane's honest probe.echo duration. Not
	// arbitrary: two_node_test.go's injectTokens already anchors "a realistic
	// single task on this fleet" at ~5.5s (512 tokens at depths-mac's own
	// measured ~93 tok/s), and reusing that order of magnitude here means the
	// fast lane's number is not invented for this file alone.
	stragFastMS = 5500

	// stragRatio is the Pi 4's real single-thread slowdown against omen. Read
	// only (no writes, no process starts), measured by timing an identical
	// bash arithmetic busy-loop over ssh on both hosts: pi ~28.2s vs omen
	// ~3.28s, ~8.6x. That brackets the ~7x this suite was briefed with, so 7
	// is used here as the documented, slightly conservative design constant
	// rather than the raw measurement — a busy loop is a CPU proxy, not an
	// end-to-end NATS renewal round trip, and 7 is the number this file's
	// budgets can be justified from without overclaiming the difference.
	stragRatio = 7

	// stragPiMS is the Pi's honest duration for the same task, scaled by
	// stragRatio: 38.5s. Deliberately placed past sched.LeaseTTL (30s) rather
	// than under it — a straggler duration comfortably inside the lease would
	// prove nothing about whether the fabric tolerates honest slowness, only
	// that it tolerates fast work. This number is the whole point of the file.
	stragPiMS = stragFastMS * stragRatio

	// stragFastCount and stragPiCount size the batch so pct()'s nearest-rank
	// formula (i = (p*len+99)/100) puts p50 inside the fast block and both p90
	// and p99 inside the Pi block, with margin on each side rather than
	// landing on the boundary index:
	//   n=48, fast occupies indices 0-39, pi occupies 40-47.
	//   p50 -> index 24 (deep in fast)     p90 -> index 44 (deep in pi)
	//   p99 -> index 48 (max, in pi)
	// 8 Pi samples (not 1) also means p90/p99 are corroborated by more than
	// the single worst case.
	stragFastCount = 40
	stragPiCount   = 8

	// stragQueueMax raises the shared "agents" queue's max_running so it is
	// never the thing throttling either lane during this test. It is the SUM
	// of both nodes' real cpu_milli/1000 (omen 16 + pi 4, from
	// four_node_test.go's cpus map), not four_node_test.go's probeRunning,
	// which is deliberately tighter than its fleet's sum so the queue itself
	// is the bound spread checks. Here the opposite is wanted: the queue must
	// get out of the way so each node's own reservation ledger is the only
	// ceiling, or a Pi straggler sitting in a starved queue slot would look
	// like it dragged the fast lane down when the queue did that, not the Pi.
	stragQueueMax = 20

	// stragOmenConcurrency is omen's -max-concurrency, set well above its real
	// 16-slot ledger ceiling (cpus["omen"]=16000) so that flag is never the
	// fast lane's bottleneck — the default worker flag value is 4, which would
	// otherwise coincidentally equal the Pi's own real ceiling and make it
	// impossible to tell which cap actually bound a given run. Mirrors
	// workerConcurrency's existing rationale for the Pi below, applied to
	// omen's larger real capacity.
	stragOmenConcurrency = 40
)

// stragFleet is this suite's own two-node fleet: omen (fast, local) and the
// Pi (the one straggler). It embeds *fleet for the ledger readers, the drain
// waits and the cross-compiler R1 already built, rather than restating them.
//
// It does not embed *quad. A four-node fleet (plus two model servers) is
// exactly the wrong shape for this property: the claim under test needs one
// straggler in an otherwise unremarkable fleet, and depths-mac/fedora-1 would
// only add startup surface shared with the five other live suites running on
// this same hardware concurrently, without sharpening anything this file
// checks.
type stragFleet struct {
	*fleet
	pi Host
}

// TestStraggler is the property four_node_test.go's spread/filter/latency and
// two_node_test.go's stall do not check: what happens to a lease when the
// worker holding it is not dead and not frozen, just honestly, measurably
// slower than the fleet's other node.
//
// It needs real hardware for a reason a fake clock cannot supply: the ~7x
// slowdown (stragRatio, read-only ssh-measured at ~8.6x) is a fact about two
// different pieces of silicon, not a value this suite chooses, and the thing
// being tested — whether worker.RenewAll's independent renewal ticker
// actually keeps a lease alive through real OS scheduling, real ssh-mediated
// NATS RPCs and real jitter, while a real handler goroutine sleeps for 38.5
// real seconds — has no injected-clock analogue. BLUEPRINT §17 phase 1's
// fake-clock red-team test already covers "the worker died"; this file is the
// complementary, hardware-only case of "the worker is alive and slow".
//
// The tension this sits on: sched.LeaseTTL (30s) is one global constant, not
// tunable per node or per task (grep confirms no per-node override anywhere
// in sched/ or worker/), set short enough to reap a genuinely dead worker in
// bounded time and long enough — worker.RenewEvery=10s, a third of the lease,
// so two renewals can be lost before the reaper acts — to tolerate transient
// RPC loss. It was never sized against how long a handler runs, because
// worker.RenewAll ticks on its own goroutine independent of any task
// handler (worker/worker.go's loop()/Heartbeat/RenewAll): renewal and
// execution are architecturally decoupled. stragPiMS (38.5s) is chosen to sit
// past LeaseTTL specifically so that decoupling has to actually hold for this
// test to pass — a task that finishes in 5s could never expose a bug here.
//
// Three properties, all asserted, in ascending order of sharpness:
//  1. isolation, not amplification: the fast lane's own p50 stays anchored
//     near its own honest duration, unmoved by the Pi's presence in the same
//     admission cycle and the same queue.
//  2. the Pi is not starved: its tasks actually run for close to their own
//     honest duration rather than being truncated or skipped.
//  3. the sharp one: outcome.expired==0 and outcome.attempts==1 for every
//     Pi task. This is a correctness bug, not a perf number, if it fails —
//     Invariant I promises "the lease's lifetime is a function of worker
//     liveness, not of how long dispatch took", and expired>0 or attempts>1
//     is exactly a lease tuned for the fast lane silently converting honest
//     Pi slowness into a fabricated failure plus a duplicate execution. Both
//     signals (LEASE_EXPIRED events, second ASSIGNED at a new epoch) are read
//     from the journal via history(), the same mechanism two_node_test.go's
//     crash/stall use to tell "reaped for being dead" apart from "reaped for
//     being slow" — the two_node_test.go stall sub-test actively SIGSTOPs a
//     worker and checks the coordinator refuses its late Complete; this test
//     never freezes anything and checks the opposite: that nothing here ever
//     needed reaping at all. four_node_test.go's latency phase measures raw
//     Command-lane RTT (fabric.Do, no lease, no placement); this is the Task
//     lane, under lease, end to end.
func TestStraggler(t *testing.T) {
	sf := setupStrag(t)
	t.Run("straggler", sf.straggler)
}

func setupStrag(t *testing.T) *stragFleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight, all fatal: a live test that quietly checked nothing is worse
	// than a red one.
	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	pi := Host{Addr: piAddr}
	pi.MustIdle(t)

	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, localBin("linux", "arm64")))

	// The queue is widened before the coordinator opens the file, not beside
	// it, for the same reason setup4 does this: SetQueue against a second
	// handle on the same SQLite while the cycle goroutine writes it would be a
	// second writer for no reason.
	dbPath := filepath.Join(dir, "fabric.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening the ledger to widen %s: %v", liveQueue, err)
	}
	max := int64(stragQueueMax)
	if err := st.SetQueue(store.Queue{ID: liveQueue, Weight: 5, MaxRunning: &max}); err != nil {
		t.Fatalf("raising %s max_running to %d: %v", liveQueue, stragQueueMax, err)
	}
	st.Close()

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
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

	sf := &stragFleet{
		fleet: &fleet{f: f, db: db, assigns: assigns, omenLog: filepath.Join(dir, "omen-worker.log")},
		pi:    pi,
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, sf.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen",
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(stragOmenConcurrency))

	piArgs := []string{
		"-nats", piNats, "-cell", liveCell, "-node", piNode,
		"-adapters", "probe", "-max-concurrency", fmt.Sprint(workerConcurrency),
	}
	pi.Send(t, piBin)
	// Registered before Start so cleanup also runs if Start fails halfway.
	t.Cleanup(func() { pi.Stop(t); pi.Idle(t); pi.Purge(t) })
	pi.Start(t, piArgs...)

	omenCPU := sf.stragAwaitProbe(t, "omen", 15*time.Second, sf.omenWorkerLog)
	piCPU := sf.stragAwaitProbe(t, piNode, 30*time.Second, func() string { return sf.pi.Log(t) })

	t.Logf("straggler: fleet up; cpu_milli omen=%d pi=%d (real hardware, read from adverts, not "+
		"hardcoded); stragRatio=%d stragFastMS=%d stragPiMS=%d sched.LeaseTTL=%s worker.RenewEvery=%s",
		omenCPU, piCPU, stragRatio, stragFastMS, stragPiMS, sched.LeaseTTL, worker.RenewEvery)
	return sf
}

// stragAwaitProbe is quad.awaitProbe's wait, receiver-adapted to *stragFleet:
// Go does not let one type borrow another's methods, and pulling in *quad
// here to reuse it would drag in the mac/fed/model-server setup this file
// deliberately does not need. The underlying reads (advert, promoted from
// *fleet) are the same code against the same coordinator.
func (sf *stragFleet) stragAwaitProbe(t *testing.T, node string, budget time.Duration, logs func() string) int64 {
	t.Helper()
	deadline := until(t, budget)
	for {
		if ad, ok := sf.advert(t, node); ok {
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
			t.Fatalf("%s never advertised probe.echo within %s; its worker log:\n%s", node, budget, logs())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// stragSubmitProbe mirrors quad.submitProbe, receiver-adapted for the same
// reason stragAwaitProbe is.
func (sf *stragFleet) stragSubmitProbe(t *testing.T, n, sleepMS int, node string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), sf.f, "probe.echo",
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("strag-%s-%d", node, i), SleepMs: uint32(sleepMS)},
			fabric.Queue(liveQueue), fabric.Attr("node", node))
		if err != nil {
			t.Fatalf("submit probe %d pinned to %s: %v", i, node, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// stragProbeOutcome mirrors quad.probeOutcome, reusing the existing
// package-level probeOut type (outcome + the ProbeReply) rather than
// redefining it.
func (sf *stragFleet) stragProbeOutcome(t *testing.T, id fabric.TaskID) probeOut {
	t.Helper()
	o, result := sf.history(t, id)
	var rep fabricv0.ProbeReply
	if err := proto.Unmarshal(result, &rep); err != nil {
		t.Fatalf("probe %s reply: %v", id, err)
	}
	return probeOut{outcome: o, probe: &rep}
}

// straggler submits both lanes into the same admission cycle and the same
// queue, then checks all three properties documented on TestStraggler.
func (sf *stragFleet) straggler(t *testing.T) {
	t0 := time.Now()
	fast := sf.stragSubmitProbe(t, stragFastCount, stragFastMS, "omen")
	pi := sf.stragSubmitProbe(t, stragPiCount, stragPiMS, piNode)
	all := append(append([]fabric.TaskID{}, fast...), pi...)

	sf.awaitAll(t, all, drainBudget)

	fastMS := make([]int64, 0, len(fast))
	for _, id := range fast {
		o := sf.stragProbeOutcome(t, id)
		if o.node != "omen" || o.probe.GetNode() != "omen" {
			t.Fatalf("task %s was pinned to omen but the ledger says %q and the worker that answered "+
				"reports node=%q", id, o.node, o.probe.GetNode())
		}
		if o.expired != 0 {
			t.Errorf("task %s on omen (fast lane) recorded %d LEASE_EXPIRED event(s); a %dms task "+
				"should never brush a %s lease", id, o.expired, stragFastMS, sched.LeaseTTL)
		}
		if o.attempts != 1 {
			t.Errorf("task %s on omen (fast lane) was assigned %d times; Invariant I promises exactly one", id, o.attempts)
		}
		fastMS = append(fastMS, o.runMS)
	}

	piMS := make([]int64, 0, len(pi))
	for _, id := range pi {
		o := sf.stragProbeOutcome(t, id)
		if o.node != piNode || o.probe.GetNode() != piNode {
			t.Fatalf("task %s was pinned to %s but the ledger says %q and the worker that answered "+
				"reports node=%q", id, piNode, o.node, o.probe.GetNode())
		}
		// This is the sharp claim: a stragPiMS task is ~28% past sched.LeaseTTL
		// on wall clock alone, and worker.RenewAll renews on its own ticker
		// (worker.RenewEvery, independent of this handler's own sleep) — so
		// expired must stay 0 and attempts must stay 1 for every single one of
		// these, or the coordinator reaped a live, never-frozen worker mid-task
		// and handed the same probe to a second one: a duplicate execution the
		// ledger would otherwise record as an unremarkable success.
		if o.expired != 0 {
			t.Errorf("task %s on the Pi recorded %d LEASE_EXPIRED event(s): sched.LeaseTTL=%s tuned for "+
				"the fast lane's %dms just reaped an honestly slow (%dms), never-frozen worker mid-task",
				id, o.expired, sched.LeaseTTL, stragFastMS, stragPiMS)
		}
		if o.attempts != 1 {
			t.Errorf("task %s on the Pi was assigned %d times; a second attempt while the first was "+
				"still running IS the false reap: honest slowness fabricated into a failure plus a "+
				"duplicate execution", id, o.attempts)
		}
		piMS = append(piMS, o.runMS)
	}

	t.Logf("straggler: fast(omen) n=%d p50=%dms p99=%dms max=%dms | pi n=%d p50=%dms p99=%dms max=%dms | "+
		"batch wall time=%s", len(fastMS), pct(fastMS, 50), pct(fastMS, 99), slices.Max(fastMS),
		len(piMS), pct(piMS, 50), pct(piMS, 99), slices.Max(piMS), time.Since(t0))

	// (1) isolation, not amplification: the fast lane's own p50 stays near its
	// own honest duration. It is not pinned exactly to stragFastMS because
	// real scheduling/RTT jitter is expected; what would falsify isolation is
	// the Pi's presence dragging it toward Pi-scale numbers.
	if got := pct(fastMS, 50); got > 2*stragFastMS {
		t.Errorf("fast lane p50=%dms is more than 2x its own %dms honest duration; the batch sharing a "+
			"straggler amplified the fast lane instead of the fleet isolating it", got, stragFastMS)
	}
	// (2) the Pi is not starved: it actually ran for close to its own honest
	// duration rather than being truncated, skipped, or drained by some other
	// node stealing its pinned work.
	if got := pct(piMS, 50); got < stragPiMS*9/10 {
		t.Errorf("pi p50=%dms is well under its own %dms honest duration; the straggler's work looks "+
			"cut short rather than actually run", got, stragPiMS)
	}
}
