//go:build live

// TestSoleCapability is a tripwire for the one branch of BLUEPRINT §8's
// placement loop that a fake clock cannot exercise honestly: what happens
// when a task's candidate set is not merely stale but genuinely, provably
// empty, because the one machine that could ever have served it is gone.
// sched/place.go's assign() has a deliberate answer for that case — it writes
// nothing to the ledger at all and lets the task sit where admission left it
// — and the only way to know that answer is honest rather than lucky is to
// make the candidate set empty for real: stop a real process, wait out a real
// WorkerDeadAfter on the coordinator's real 5-second cycle, and watch what a
// real ledger does and does not record while nothing in the fleet can
// possibly pick up the work. A fake-clock unit test always keeps a fake
// worker object around it could, in principle, still route to; this file
// exists because that "in principle" is exactly the gap a regression would
// live in.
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
)

// soleControlBatch is (a)'s size: enough that a single fluke placement is not
// mistaken for the fleet's actual policy, small enough to drain in a couple
// of placement cycles against an otherwise idle queue.
const soleControlBatch = 10

// soleParkBatch is (b)'s size. Same reasoning as soleControlBatch; a little
// larger so the "every one, not just most" checks below are worth writing.
const soleParkBatch = 12

// soleParkHold is how long the parked batch is left alone before this file
// reads its state. A coordinator that only sometimes parks correctly — one
// that placed a task through a stale cache entry on cycle 2 but not cycle 1 —
// is exactly as dangerous as one that never parks at all, because the failure
// would show up on whichever run happens to race a cycle boundary. Four
// cycles is long enough that a bug with that shape would have shown itself at
// least once here; it is short enough that this sub-test does not dominate
// the suite's budget.
const soleParkHold = 4 * sched.CycleEvery

// soleFleet is the four-node fleet this file drives on its own, rather than
// through four_node_test.go's setup4. The property under test — whether a
// task waiting on the only advertiser of a capability sits still, honestly,
// until that advertiser comes back — has nothing to do with which model
// server is warm, and setup4's preflight fatals the whole suite if llama-swap
// or the Mac's mlx server is not already serving a model. depths-mac's model
// server is not always up; tying this file's fate to it would turn a
// sole-capability regression into a false red indistinguishable from
// "somebody hasn't warmed the Mac today," a precondition this file never
// touches. Every node here runs only the probe adapter.
type soleFleet struct {
	*fleet
	fed     Host
	fedArgs []string
}

// setupSole brings up the same four machines setup4 does, each running only
// -adapters probe. Reused: the ssh plumbing (Host), the per-run naming
// (runTag, remoteDir/remoteBin), the cross-compiler (build), the embedded
// coordinator and its read-only ledger handle, and the assignLog that is the
// only witness to a placement attempt that never reached the journal. Not
// reused: setup4 itself, for the reason soleFleet's doc comment gives.
func setupSole(t *testing.T) *soleFleet {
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
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	mac := Host{Addr: macAddr}
	pi := Host{Addr: piAddr}
	fed := Host{Addr: fedAddr}
	for _, h := range []Host{mac, pi, fed} {
		h.MustIdle(t)
	}

	// One binary per platform. No -resources and no model flags on any of the
	// four: probe.echo's only requirement is cpu_milli, which main.go derives
	// from runtime.NumCPU() on every node unconditionally, so there is nothing
	// here for a model server to be a precondition of.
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
	// assignLog again, for the same reason crash/filter/unplug need it: a
	// coordinator that keeps *choosing* a candidate that never acks writes
	// nothing to the ledger, and (b)'s whole claim is that nothing gets chosen
	// at all once the candidate set is empty. The ledger alone cannot tell
	// "correctly parked" from "silently kept retrying a dead advert forever".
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

	fedArgs := []string{
		"-nats", fedNats, "-cell", liveCell, "-node", fedNode, "-adapters", "probe",
	}
	sf := &soleFleet{
		fleet: &fleet{f: f, db: db, mac: mac, assigns: assigns,
			omenLog: filepath.Join(dir, "omen-worker.log")},
		fed: fed, fedArgs: fedArgs,
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})
	startLocal(t, omenBin, sf.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen", "-adapters", "probe")

	macArgs := []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac", "-adapters", "probe",
	}
	piArgs := []string{
		"-nats", piNats, "-cell", liveCell, "-node", piNode, "-adapters", "probe",
	}
	for _, h := range []struct {
		host Host
		bin  string
		args []string
	}{{mac, macBin, macArgs}, {pi, piBin, piArgs}, {fed, omenBin, fedArgs}} {
		h.host.Send(t, h.bin)
		// Registered before Start so cleanup also runs if Start fails halfway.
		host := h.host
		t.Cleanup(func() { host.Stop(t); host.Idle(t); host.Purge(t) })
		h.host.Start(t, h.args...)
	}

	for _, n := range []struct {
		node string
		logs func() string
	}{
		{"omen", sf.omenWorkerLog},
		{"depths-mac", func() string { return mac.Log(t) }},
		{piNode, func() string { return pi.Log(t) }},
		{fedNode, func() string { return fed.Log(t) }},
	} {
		sf.soleAwaitProbe(t, n.node, "", 30*time.Second, n.logs)
	}
	t.Logf("fleet: probe.echo on all four nodes (omen, depths-mac, %s, %s); no model adapters loaded, "+
		"which this file never needs", piNode, fedNode)
	return sf
}

// TestSoleCapability uses fedora-1's real position on this fleet as its
// example: it is the only machine wired to whisper-server on :8083, and while
// fabric has no transcribe adapter today (cmd/fabric-worker/main.go registers
// exactly three: probe, llamaswap, openai), fedora-1 is still the fleet's
// natural instance of "one machine, one capability, nobody else can stand
// in". probe.echo's Attr("node", ...) constraint is used here as the
// stand-in for that same shape — the same mechanism four_node_test.go's
// filter sub-test already proves routes correctly on a healthy fleet.
//
// (a) exclusive is a control, not the point: it asks the question filter
// already answers, more strongly, so that a failure in (b) cannot be blamed
// on the routing plumbing itself.
//
// (b) park is the property filter never touches. fedora-1's worker is
// stopped, new tasks constrained to its node attribute are submitted while it
// is down, and the tripwire is for a coordinator that "fixes" an empty
// candidate set by picking the least-wrong node anyway (silent misroute), or
// by writing a terminal failure for an attempt nothing ever made (dishonest
// failure), instead of doing what sched/place.go's assign() does today —
// leaving the task exactly where admission put it and retrying for free on
// the next cycle.
func TestSoleCapability(t *testing.T) {
	sf := setupSole(t)

	t.Run("exclusive", sf.soleExclusive)
	t.Run("park", sf.soleParkAndDrain)
}

// ---- (a) exclusive --------------------------------------------------------

// soleExclusive is the control described in TestSoleCapability's doc comment:
// every task pinned to fedora-1 lands there, with zero placement attempts
// ever logged against any of the other three — a stronger claim than
// filter's pinned half, which only checks the ledger's landing spot and never
// asks whether the coordinator so much as tried a node that could not have
// won. A scheduler that tried omen, got no responder (the expected outcome
// for a node that is not a candidate), and then tried fedora-1 would still
// pass filter's check while burning a placement attempt on every unrelated
// node every cycle; the assigns-log check below is the only witness that
// would catch it.
func (sf *soleFleet) soleExclusive(t *testing.T) {
	t.Helper()
	t0 := time.Now()
	ids := sf.soleSubmit(t, soleControlBatch, fedNode)
	sf.awaitAll(t, ids, drainBudget)

	for _, id := range ids {
		o := sf.soleOutcome(t, id)
		if o.node != fedNode {
			t.Errorf("probe %s was submitted with Attr(\"node\", %q) and ran on %s: §8 matched a task "+
				"against a capability whose advertised node attr says otherwise", id, fedNode, o.node)
		}
		if o.probe.GetNode() != fedNode {
			t.Errorf("probe %s was pinned to %s and its reply says it ran on %s",
				id, fedNode, o.probe.GetNode())
		}
		// Nothing is disturbed in this half, so any re-attempt or reap here is
		// the fabric paying twice for one answer on a healthy fleet — the same
		// undisturbed-fleet check placement and spread make.
		if o.attempts != 1 || o.expired != 0 {
			t.Errorf("probe %s took %d attempt(s) and lost %d lease(s) with all four nodes healthy",
				id, o.attempts, o.expired)
		}
	}
	if late := sf.assigns.sinceOn(t0, "omen", "depths-mac", piNode); len(late) > 0 {
		t.Errorf("the coordinator tried to place a task pinned to node=%s on %v %d time(s), first %v: "+
			"none of them advertise that attribute, so §8's filter never had them as candidates",
			fedNode, []string{"omen", "depths-mac", piNode}, len(late), late[0])
	}
	t.Logf("exclusive: %d probes pinned to %s all landed there, one attempt each, zero placement "+
		"attempts logged against the other three", soleControlBatch, fedNode)
}

// ---- (b) park --------------------------------------------------------------

// soleParkAndDrain is the property filter never exercises: fedora-1 is the
// only node in this fleet that ever advertises node=fedora-1, so once its
// worker is gone the candidate set for a task pinned there is provably empty
// on every node, for as long as it stays gone. sched/place.go's assign()
// returns (false, nil) on an empty candidate set without writing anything —
// no HELD, no ASSIGNED, no FAILED — a deliberate omission (see the "ponytail"
// comment on that line: writing the reason every cycle would make it the
// journal's dominant content). What this sub-test checks is that the silence
// is honest: the tasks stay exactly where admission left them
// (state=eligible), they are not quietly handed to a node that cannot do the
// work, and they are not marked failed for an attempt nothing ever made — and
// that once fedora-1 comes back, every one of them drains with exactly the
// one attempt it was always going to cost, because parking is free.
func (sf *soleFleet) soleParkAndDrain(t *testing.T) {
	t.Helper()

	dead, ok := sf.advert(t, fedNode)
	if !ok {
		t.Fatalf("%s has no advert in the ledger before it is stopped, so this sub-test cannot tell "+
			"its restart apart from its own absence", fedNode)
	}
	// Stop, not Signal("KILL"): this sub-test is not about recovering from a
	// crash — two_node_test.go's crash and four_node_test.go's unplug already
	// cover that, against depths-mac and the Pi. This is about a capability
	// that has legitimately left the fleet, so the honest signal is the one an
	// operator draining a node would send. Stop sends TERM, waits up to 10s,
	// and falls back to KILL only if the process ignores it.
	stoppedAt := time.Now()
	sf.fed.Stop(t)
	t.Logf("park: %s's worker (%s) stopped", fedNode, dead.GetWorkerId())

	// Wait for the coordinator to actually age the advert out (§6's
	// WorkerDeadAfter), not just for the process to exit. Submitting the park
	// batch before that window closes would leave a few cycles where
	// fedora-1's stale row is still a nominal candidate: assign() would try
	// it, get no responder since nothing is subscribed anymore, log the
	// failure and move on — still correct, but it would blur this sub-test's
	// central claim, which is what the fleet does once it has genuinely
	// forgotten the only provider exists, not what it does in the few seconds
	// before it notices.
	watch := sf.watchDead(t, fedNode, 60*time.Second)
	deadAt, ok := <-watch
	if !ok {
		t.Fatalf("%s never stopped heartbeating for placement within 60s of its worker being stopped",
			fedNode)
	}
	t.Logf("park: %s aged out of the ledger %.1fs after its worker stopped (WorkerDeadAfter %s)",
		fedNode, deadAt.Sub(stoppedAt).Seconds(), sched.WorkerDeadAfter)

	t0 := time.Now()
	ids := sf.soleSubmit(t, soleParkBatch, fedNode)

	// See soleParkHold's doc comment for why this is a hold and not a poll for
	// the first sign of trouble: a park bug that only fires on some cycles is
	// exactly the failure this sub-test exists to catch.
	time.Sleep(soleParkHold)

	states := sf.states(t, ids)
	t.Logf("park: %d tasks held %s with %s down: states=%v", soleParkBatch, soleParkHold, fedNode, states)
	// Parked spans two states, and both of them are correct. §7's admission
	// charges `eligible` against the queue's max_running -- store.Counts says
	// why: an already-eligible task is a dispatch the next cycle will make, so
	// admitting against `running` alone would move a whole backlog to eligible
	// on the first cycle and make the quota checks meaningless -- and liveQueue
	// "agents" caps that at 8 (store.go's defaults). Of the 12 submitted here,
	// 8 are admitted and then park for want of a candidate, and 4 park behind
	// admission itself, never having been offered to placement at all.
	// Requiring all 12 to be eligible would be requiring a 12-deep admission
	// window on an 8-deep queue: unsatisfiable by construction, and a failure
	// that says nothing about parking. What must hold is that none of them
	// LEFT the parked set -- every task is still waiting, in one of the two
	// ways this fabric makes a task wait.
	if got := states["eligible"] + states["pending"]; got != soleParkBatch {
		t.Errorf("%d of %d parked tasks are still waiting (eligible or pending) after %s with the only "+
			"advertiser of node=%s down (states=%v): admission puts a task in one of those two states "+
			"and placement's filter is supposed to leave it in one of them while the candidate set is "+
			"empty", got, soleParkBatch, soleParkHold, fedNode, states)
	}
	// Named individually rather than folded into the count above: each of
	// these is a specific, different way this could go wrong, and a reader of
	// a failed run should not have to guess which one happened from a bare
	// state histogram.
	for _, bad := range []string{"running", "succeeded", "failed", "blocked", "cancelled"} {
		if states[bad] > 0 {
			t.Errorf("%d of the %d parked tasks reached state %q while %s, the sole advertiser of "+
				"node=%s, was down: nothing in this fleet could have honestly produced that state, so "+
				"it is either a misroute to an incapable node or a fabricated outcome",
				states[bad], soleParkBatch, bad, fedNode, fedNode)
		}
	}

	// Not misrouted: an ASSIGNED event for any of these tasks means some
	// worker acked an attempt at this capability, and the only worker that
	// ever advertises node=fedora-1 is the one this sub-test just stopped.
	in, args := inClause(ids)
	var assigned int
	if err := sf.db.QueryRow(`SELECT count(*) FROM task_events WHERE task_id IN `+in+
		` AND type='ASSIGNED'`, args...).Scan(&assigned); err != nil {
		t.Fatalf("counting ASSIGNED events for the parked batch: %v", err)
	}
	if assigned > 0 {
		t.Errorf("%d ASSIGNED event(s) recorded for tasks pinned to node=%s while its only advertiser "+
			"was down: something ran this work, which the state histogram above should also have "+
			"caught, but this is the ledger row that proves it", assigned, fedNode)
	}

	// And the coordinator's own log agrees: it never tried the three siblings
	// (they were never candidates — §8's filter working as designed, the same
	// negative check soleExclusive makes) and it stopped trying fedora-1's own
	// stale advert once §6's window closed, the same cutoff crash and unplug
	// use.
	if late := sf.assigns.sinceOn(t0, "omen", "depths-mac", piNode); len(late) > 0 {
		t.Errorf("the coordinator tried to place a task pinned to node=%s on %v %d time(s), first %v, "+
			"while it was down: none of them advertise that attribute",
			fedNode, []string{"omen", "depths-mac", piNode}, len(late), late[0])
	}
	cutoff := deadAt.Add(sched.CycleEvery)
	if late := sf.assigns.since(cutoff, []string{dead.GetWorkerId()}); len(late) > 0 {
		t.Errorf("the coordinator was still trying to place work on %s's stale advert %s after it aged "+
			"out — %d attempt(s), first %v: §6 gives it %s to be forgotten and placement went on "+
			"choosing the corpse", dead.GetWorkerId(), sched.CycleEvery, len(late), late[0],
			sched.WorkerDeadAfter)
	}
	t.Logf("park: %d tasks parked cleanly for %s: states=%v (eligible = admitted and waiting for a "+
		"candidate, pending = still behind §7's max_running), zero ASSIGNED, zero placement attempts "+
		"against the other three or against %s's stale advert",
		soleParkBatch, soleParkHold, states, fedNode)

	// Bring the provider back, and drain. Not the corpse's advert: its row
	// survives for workerRetention and still carries probe.echo, so accepting
	// it would let this drain start against a process that has not
	// reconnected yet.
	sf.fed.Start(t, sf.fedArgs...)
	sf.soleAwaitProbe(t, fedNode, dead.GetWorkerId(), 60*time.Second, func() string { return sf.fed.Log(t) })
	sf.awaitAll(t, ids, drainBudget)

	for _, id := range ids {
		o := sf.soleOutcome(t, id)
		if o.node != fedNode {
			t.Errorf("parked probe %s ran on %s, not %s: it was constrained to node=%s and only %s "+
				"ever advertises that attribute", id, o.node, fedNode, fedNode, fedNode)
		}
		// This is the number that separates a park from crash/unplug's "one
		// re-placement after a kill": these tasks were never assigned while
		// the provider was gone (proved above by the zero-ASSIGNED check), so
		// their first attempt after it returns should be their only one.
		if o.attempts != 1 {
			t.Errorf("parked probe %s took %d attempts to complete: it was never assigned while %s was "+
				"down, so parking should have cost it nothing and its first attempt should be the only "+
				"one, the one after %s came back", id, o.attempts, fedNode, fedNode)
		}
		if o.expired != 0 {
			t.Errorf("parked probe %s lost %d lease(s): a task that was never assigned cannot have had "+
				"a lease to lose, so something granted one during the down window this sub-test already "+
				"proved had zero ASSIGNED events", id, o.expired)
		}
	}
	t.Logf("park: all %d parked tasks drained on %s after it returned, one attempt each, zero reaps: "+
		"parking cost this batch nothing", len(ids), fedNode)
}

// ---- helpers ---------------------------------------------------------------

// soleSubmit enqueues n probe.echo tasks constrained to node via §8's own
// attribute filter, fabric.Attr("node", ...) — the same mechanism probe.go
// advertises and the one filter's pinned half already proves routes correctly
// on a healthy fleet. This file does not invent a new way to address one
// machine; it asks what happens to the existing one when the machine behind
// it is gone.
func (sf *soleFleet) soleSubmit(t *testing.T, n int, node string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		id, err := fabric.Submit(context.Background(), sf.f, "probe.echo",
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("sole-%d", i)},
			fabric.Queue(liveQueue), fabric.Attr("node", node))
		if err != nil {
			t.Fatalf("submit probe %d pinned to %s: %v", i, node, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// soleOutcome is four_node_test.go's probeOutcome, copied rather than called:
// probeOutcome is a method on *quad and this file deliberately does not stand
// up a quad (see soleFleet's doc comment), so there is no receiver to call it
// through. What it duplicates is only the four-line reply-unmarshalling tail;
// the walk over task_events that actually decides what happened is history(),
// inherited unchanged from *fleet.
func (sf *soleFleet) soleOutcome(t *testing.T, id fabric.TaskID) probeOut {
	t.Helper()
	o, result := sf.history(t, id)
	var rep fabricv0.ProbeReply
	if err := proto.Unmarshal(result, &rep); err != nil {
		t.Fatalf("probe %s reply: %v", id, err)
	}
	return probeOut{outcome: o, probe: &rep}
}

// soleAwaitProbe is four_node_test.go's awaitProbe, copied for the same
// reason soleOutcome is: it is a *quad method and this file has no quad.
// notWorker guards the same corpse the original does — a stopped worker's row
// survives for workerRetention (4x WorkerDeadAfter) and still carries
// probe.echo, so after soleParkAndDrain's restart this would otherwise return
// from the dead worker's own row before the new process had dialed NATS at
// all.
func (sf *soleFleet) soleAwaitProbe(t *testing.T, node, notWorker string, budget time.Duration, logs func() string) {
	t.Helper()
	deadline := until(t, budget)
	for {
		if ad, ok := sf.advert(t, node); ok && ad.GetWorkerId() != notWorker {
			for _, c := range ad.GetCaps() {
				if c.GetName() == "probe.echo" {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never advertised probe.echo from a worker other than %q within %s; its "+
				"worker log:\n%s", node, notWorker, budget, logs())
		}
		time.Sleep(250 * time.Millisecond)
	}
}
