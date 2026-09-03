//go:build live

package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// coordName is the name this run's fabricd binary is built under. It carries
// runTag for the same reason remoteBin and localBin do: the preflight below
// asks "is a fabricd already running", and the honest answer for a suite
// sharing omen with another one is "yes, and it is not mine".
var coordName = "fabricd-" + runTag

// TestCoordRestart is BLUEPRINT §13.1 on real hardware: fabricd dies mid-run
// while four real workers hold leases, restarts from the same SQLite file, and
// nothing runs twice.
//
// The coordinator under test is a real child process, killed with a real
// SIGKILL, not an in-process Run/Close — cmd/fabricd already IS the whole of
// what §13.1 says dies and restarts, and adding a second entry point into the
// library so this file could kill something in-process would be testing a
// second implementation of serve() rather than the binary an operator runs.
func TestCoordRestart(t *testing.T) {
	rc := setupRestart(t)

	const perModel, probes = 20, 20
	var ids []fabric.TaskID
	ids = append(ids, rc.submit(t, rc.macModel, perModel, injectTokens, longPrompt)...)
	ids = append(ids, rc.submit(t, rc.omenModel, perModel, injectTokens, longPrompt)...)
	ids = append(ids, rc.submitProbe(t, probes, 2000)...)

	rc.awaitRunning(t, ids, "", 5, 90*time.Second)
	inflight := rc.runningIDs(t, ids, "")
	if len(inflight) < 5 {
		t.Fatalf("only %d of %d tasks were running when the batch was sampled for the kill, fewer than "+
			"the 5 this criterion asks to interrupt", len(inflight), len(ids))
	}
	epochBefore := rc.coordEpoch(t)

	pid := rc.coord.Process.Pid
	if err := rc.coord.Process.Kill(); err != nil {
		t.Fatalf("kill -9 to fabricd pid %d: %v", pid, err)
	}
	<-rc.coordDone
	killed := time.Now()
	t.Logf("restart: kill -9 to fabricd pid %d, %d task(s) in flight: %v", pid, len(inflight), inflight)

	time.Sleep(5 * time.Second)

	rc.coord, rc.coordDone = startCoord(t, rc.coordBin, rc.dbPath, rc.coordLog, liveCell, coordPort, true)
	restarted := time.Now()
	t.Logf("restart: new fabricd started %.1fs after the kill (5s wait + %.1fs to relaunch)",
		restarted.Sub(killed).Seconds(), restarted.Sub(killed).Seconds()-5)

	// The lease the dead process held can still show a live `until` for up to
	// cell.LeaseTTL after its last renewal (kill -9 skips Release), so the new
	// process's claim can have to wait that out. 35 s covers the worst case: a
	// kill that lands right after a renewal, minus the 5 s already slept above.
	epochAfter := rc.awaitCoordEpoch(t, epochBefore+1, 35*time.Second)
	if epochAfter != epochBefore+1 {
		t.Errorf("coord_epoch went from %d to %d across the restart, not exactly +1", epochBefore, epochAfter)
	}
	t.Logf("restart: coord_epoch %d -> %d", epochBefore, epochAfter)

	// The embedded NATS server is listening again well before leadership is
	// claimed (serve() opens the bus before it calls cell.Claim), so a worker's
	// reconnect-and-heartbeat is bounded by its own reconnect backoff and
	// HeartbeatEvery, not by the epoch takeover above.
	for _, node := range []string{"omen", "depths-mac", piNode, fedNode} {
		hb := rc.awaitAdvertAfter(t, node, restarted, 15*time.Second)
		t.Logf("restart: %s advert reappeared %.1fs after the restart", node, hb.Sub(restarted).Seconds())
	}

	firstAssign := rc.awaitEvent(t, ids, "ASSIGNED", restarted, drainBudget)
	recovery := firstAssign.Sub(restarted)

	rc.awaitAll(t, ids, drainBudget)

	// Every node has to have been handed at least one assign under the new
	// epoch, or this run never actually exercised its acceptance of the
	// takeover — a node that only ever heard the dead coordinator would pass
	// every check above on the strength of work it did before the kill.
	for _, node := range []string{"omen", "depths-mac", piNode, fedNode} {
		if n := rc.assignedSince(t, ids, node, restarted); n == 0 {
			t.Errorf("%s accepted no assign after the restart: either it never resumed placement under "+
				"the new coord_epoch, or the batch drained before any of its backlog reached it", node)
		}
	}

	logs := rc.omenWorkerLog() + "\n" + rc.mac.Log(t) + "\n" + rc.pi.Log(t) + "\n" + rc.fed.Log(t)
	rerun := 0
	for _, id := range ids {
		o, _ := rc.history(t, id) // fatal on anything but exactly one COMPLETED
		if o.expired == 0 {
			continue
		}
		rerun++
		if o.epoch <= o.expiredEpoch {
			t.Errorf("task %s committed at epoch %d, not past the reaped attempt's epoch %d: a stale "+
				"result from before the restart may have won", id, o.epoch, o.expiredEpoch)
		}
		// The renew that raced the restart either timed out against a dead
		// coordinator (RenewAll's own "renew" warning, nothing aborted by it) or
		// landed on the new one naming a lease it had already reaped
		// (RenewAck.lost) — either way the worker has to have noticed and
		// refused to let a stale result win, which is what restartLeaseLost checks.
		if !restartLeaseLost(logs, string(id)) {
			t.Errorf("task %s lost a lease across the restart but no worker log records it being told "+
				"LEASE_LOST, refusing a lease no longer held, or failing to reach the dead coordinator "+
				"at all when it tried to complete", id)
		}
	}
	if rerun > len(inflight) {
		t.Errorf("%d tasks were re-run, more than the %d that were actually running when fabricd was killed",
			rerun, len(inflight))
	}
	t.Logf("restart: recovery %.1fs (restart -> first new assign), %d/%d tasks re-run (%d running at kill time)",
		recovery.Seconds(), rerun, len(ids), len(inflight))
}

// ---- setup -----------------------------------------------------------------

type restartFleet struct {
	*fleet
	pi, fed          Host
	coordBin, dbPath string
	coordLog         string
	coord            *exec.Cmd
	coordDone        <-chan struct{}
	b                *natsbus.Bus
	subSt            *store.Store
}

func setupRestart(t *testing.T) *restartFleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight, all of it fatal: a live test that quietly checked nothing is
	// worse than a red one. Same checks setup4 makes, for the same reasons —
	// this is the same four-node fleet, just with the coordinator itself as
	// the thing being killed instead of one worker.
	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so fabricd cannot listen: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	// Both patterns are this run's own binary names. A worker or a fabricd
	// belonging to a suite running beside this one is in a different cell on a
	// different port and cannot be mistaken for this run's, and failing on it
	// would make the parallel stages this fleet is meant to be tested under
	// impossible to run at all.
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	if out, _ := exec.Command("pgrep", "-fl", bracket(coordName)).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start:\n%s\nstop it first: pkill -f %s",
			coordName, out, coordName)
	}
	swap, err := exec.Command("curl", "-sf", "--max-time", "5", swapURL+"/running").CombinedOutput()
	if err != nil {
		t.Fatalf("omen: curl -sf %s/running: %v: %s", swapURL, err, swap)
	}
	if !hasReadyModel(swap) {
		t.Fatalf("omen: llama-swap at %s holds no model in state \"ready\": %s", swapURL, strings.TrimSpace(string(swap)))
	}
	mac := Host{Addr: macAddr}
	mac.Run(t, "curl -sf --max-time 5 "+mlxURL+"/v1/models > /dev/null")
	pi := Host{Addr: piAddr}
	fed := Host{Addr: fedAddr}
	for _, h := range []Host{mac, pi, fed} {
		h.MustIdle(t)
	}

	coordBin := buildFabricd(t, filepath.Join(dir, coordName))
	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, localBin("linux", "arm64")))

	dbPath := filepath.Join(dir, "fabric.db")
	coordLog := filepath.Join(dir, "fabricd.log")
	rc := &restartFleet{
		pi: pi, fed: fed, coordBin: coordBin, dbPath: dbPath, coordLog: coordLog,
	}
	rc.coord, rc.coordDone = startCoord(t, coordBin, dbPath, coordLog, liveCell, coordPort, false)
	t.Cleanup(func() {
		if rc.coord != nil && rc.coord.Process != nil {
			rc.coord.Process.Kill()
			<-rc.coordDone
		}
	})

	url := "nats://127.0.0.1:" + strconv.Itoa(coordPort)
	b := dialCoord(t, url, liveCell, 15*time.Second)
	rc.b = b
	t.Cleanup(func() { b.Close() })

	// fabric.Submit needs Config.Store, and Config.Store makes an Open() the
	// cell's coordinator (leadCell) — a second one on this file would collide
	// with the real fabricd this test is about to kill (exactly the
	// ErrStaleCoordinator §13.1 exists to refuse). So submission here goes
	// straight at the ledger file instead, the same "second process, same db"
	// shape cmd/fabric's approve/reject already uses against a live fabricd:
	// resolve the capability with sched.CapOf against the workers table the
	// real coordinator's heartbeats already populate, then Store.Submit the
	// row and let that coordinator's own 5s cycle (sched.CycleEvery) place it
	// — see submitVia below.
	subSt, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("opening the ledger for direct submission: %v", err)
	}
	rc.subSt = subSt
	t.Cleanup(func() { subSt.Close() })

	f, err := fabric.Open(ctx, fabric.Config{
		Node: "restart-client", Cell: liveCell, Bus: b, Objects: filepath.Join(dir, "objects"),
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
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen",
		"-adapters", "probe,llamaswap", "-resources", "vram_bytes=24GiB")

	macArgs := []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "probe,openai", "-openai.base", mlxURL, "-openai.server", "mlx",
	}
	piArgs := []string{"-nats", piNats, "-cell", liveCell, "-node", piNode, "-adapters", "probe"}
	fedArgs := []string{"-nats", fedNats, "-cell", liveCell, "-node", fedNode, "-adapters", "probe"}
	for _, h := range []struct {
		host Host
		bin  string
		args []string
	}{{mac, macBin, macArgs}, {pi, piBin, piArgs}, {fed, omenBin, fedArgs}} {
		h.host.Send(t, h.bin)
		host := h.host
		t.Cleanup(func() { host.Stop(t); host.Idle(t); host.Purge(t) })
		h.host.Start(t, h.args...)
	}

	rc.macModel, _ = rc.advertised(t, "depths-mac", 15*time.Second, func() string { return rc.mac.Log(t) })
	rc.omenModel, _ = rc.advertised(t, "omen", 15*time.Second, rc.omenWorkerLog)
	for _, node := range []string{piNode, fedNode} {
		rc.awaitAdvert(t, node, 15*time.Second)
	}
	t.Logf("fleet: depths-mac=%s omen=%s; probe.echo on all four", rc.macModel, rc.omenModel)
	return rc
}

// buildFabricd cross-... — actually native: fabricd runs on omen, the machine
// running this test, so no GOOS/GOARCH override is needed the way the worker
// binaries need one for the Mac and the Pi.
func buildFabricd(t *testing.T, out string) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), until(t, buildTimeout))
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", out, "./cmd/fabricd")
	cmd.Dir = root
	cmd.Env = os.Environ()
	if o, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build fabricd: %v: %s", err, o)
	}
	return out
}

// startCoord launches fabricd as a real child process against dbPath and
// coordPort. appendLog keeps the restart's own output after the first run's,
// the same way Host.Start appends a remote worker's log across a restart in
// setup4's unplug.
// startCoord launches fabricd and returns the *exec.Cmd alongside a done
// channel that closes once its single background goroutine's cmd.Wait()
// returns. Wait() is not safe to call twice on the same *exec.Cmd (os/exec
// tracks ProcessState with no lock of its own), so every other caller in this
// file that needs to know the process has exited — the restart step's kill and
// setupRestart's t.Cleanup — selects on the returned channel instead of
// calling cmd.Wait() itself.
func startCoord(t *testing.T, bin, dbPath, logPath, cell string, port int, appendLog bool, extra ...string) (*exec.Cmd, <-chan struct{}) {
	t.Helper()
	flags := os.O_CREATE | os.O_WRONLY
	if appendLog {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	lf, err := os.OpenFile(logPath, flags, 0o644)
	if err != nil {
		t.Fatalf("opening %s: %v", logPath, err)
	}
	cmd := exec.Command(bin, append([]string{
		"-db", dbPath, "-host", "0.0.0.0", "-port", strconv.Itoa(port), "-cell", cell,
	}, extra...)...)
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		lf.Close()
		t.Fatalf("starting fabricd: %v", err)
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); lf.Close(); close(done) }()
	return cmd, done
}

// dialCoord connects to fabricd's embedded NATS server as a plain client,
// retrying while the socket is not open yet.
func dialCoord(t *testing.T, url, cell string, budget time.Duration) *natsbus.Bus {
	t.Helper()
	deadline := until(t, budget)
	for {
		b, err := natsbus.Open(context.Background(), natsbus.Config{URL: url, Cell: cell})
		if err == nil {
			return b
		}
		if time.Now().After(deadline) {
			t.Fatalf("dialling fabricd at %s: %v", url, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// coordEpoch reads coord.<cell> straight from FABRIC_CELLS, the same record
// cell.Claim writes and cmd/fabricd/main_test.go's TestLosingLeadershipExitsTheProcess
// reads to drive its own takeover.
func (rc *restartFleet) coordEpoch(t *testing.T) uint64 {
	t.Helper()
	e, err := rc.b.Get(context.Background(), bus.KeyCoord(liveCell))
	if err != nil {
		t.Fatalf("reading coord_epoch: %v", err)
	}
	var rec bus.CellRecord
	if err := json.Unmarshal(e.Value, &rec); err != nil {
		t.Fatalf("decoding coord.%s: %v", liveCell, err)
	}
	return rec.Epoch
}

// tryCoordEpoch is coordEpoch for a poll loop: 0 on any read failure, which a
// key still held by the dead process's own last-written record never produces
// (the key exists and decodes from the moment the first fabricd claimed it).
func (rc *restartFleet) tryCoordEpoch() uint64 {
	e, err := rc.b.Get(context.Background(), bus.KeyCoord(liveCell))
	if err != nil {
		return 0
	}
	var rec bus.CellRecord
	if json.Unmarshal(e.Value, &rec) != nil {
		return 0
	}
	return rec.Epoch
}

// awaitCoordEpoch polls until coord_epoch reaches exactly `want`, and fails
// fast if it is ever observed to have gone past it — this fabricd's single
// restart claims one epoch, not two.
func (rc *restartFleet) awaitCoordEpoch(t *testing.T, want uint64, budget time.Duration) uint64 {
	t.Helper()
	deadline := until(t, budget)
	for {
		if got := rc.tryCoordEpoch(); got == want {
			return got
		} else if got > want {
			t.Fatalf("coord_epoch reached %d, past the %d this restart was expected to claim", got, want)
		}
		if time.Now().After(deadline) {
			t.Fatalf("coord_epoch never reached %d within %s of the restart", want, budget)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// awaitAdvert waits until a node has any advert in the ledger, with no claim
// about its content — used only for the Pi and fedora-1 in setup, which serve
// nothing but probe.echo and need no model resolved.
func (rc *restartFleet) awaitAdvert(t *testing.T, node string, budget time.Duration) {
	t.Helper()
	deadline := until(t, budget)
	for {
		if _, ok := rc.advert(t, node); ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never advertised within %s", node, budget)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// awaitAdvertAfter waits until a node's last heartbeat lands after `after` —
// the moment its worker has reconnected and heartbeated through the new
// fabricd, told apart from an advert its still-cached row already held before
// the kill.
func (rc *restartFleet) awaitAdvertAfter(t *testing.T, node string, after time.Time, budget time.Duration) time.Time {
	t.Helper()
	deadline := until(t, budget)
	for {
		var hb sql.NullInt64
		if err := rc.db.QueryRow(`SELECT max(last_heartbeat_at) FROM workers WHERE node=?`, node).Scan(&hb); err != nil {
			t.Fatalf("reading %s's last heartbeat: %v", node, err)
		}
		if hb.Valid {
			ts := time.UnixMilli(hb.Int64)
			if ts.After(after) {
				return ts
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s's advert never reappeared within %s of the restart", node, budget)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// assignedSince counts ASSIGNED events on `node` at or after `after`, over
// these tasks. A historical read, not a poll: called after the batch has
// already drained, to ask whether this node's backlog was ever handed to it
// under the new coord_epoch.
//
// "On this node" is decided in Go by workerNode, not by a SQL LIKE. The pattern
// this carried, `<node>/%`, outlived §5.2's separator change and then matched
// nothing for any node, so the count came back 0 whatever the fleet had done and
// every caller read that as a failure to place. `<node>.%` would be wrong the
// other way: it also matches pi.local's workers. One definition of "on this
// node", in workerNode, which has a test that runs without hardware.
func (rc *restartFleet) assignedSince(t *testing.T, ids []fabric.TaskID, node string, after time.Time) int {
	t.Helper()
	in, args := inClause(ids)
	args = append(args, after.UnixMilli())
	rows, err := rc.db.Query(`SELECT coalesce(json_extract(payload_json,'$.worker'),'') FROM task_events `+
		`WHERE task_id IN `+in+` AND type='ASSIGNED' AND ts >= ?`, args...)
	if err != nil {
		t.Fatalf("counting post-restart assigns on %s: %v", node, err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var worker string
		if err := rows.Scan(&worker); err != nil {
			t.Fatalf("counting post-restart assigns on %s: %v", node, err)
		}
		if workerNode(worker) == node {
			n++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("counting post-restart assigns on %s: %v", node, err)
	}
	return n
}

// submitProbe enqueues n probe.echo tasks with no node constraint — any of the
// four is a candidate, exactly like the batch's llm.generate half is
// constrained only by model.
func (rc *restartFleet) submitProbe(t *testing.T, n, sleepMS int) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, rc.submitVia(t, "probe.echo", nil,
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("probe-%d", i), SleepMs: uint32(sleepMS)}))
	}
	return ids
}

// submit shadows fleet.submit (fabric.Submit needs rc.f to have Config.Store,
// which this file's rc.f deliberately has not — see setupRestart) with the
// same n-identical-generations-constrained-to-one-model shape, routed through
// submitVia instead.
func (rc *restartFleet) submit(t *testing.T, model string, n, tokens int, ask string) []fabric.TaskID {
	t.Helper()
	ids := make([]fabric.TaskID, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, rc.submitVia(t, "llm.generate", map[string]string{"model": model},
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: ask}},
				Model:     model,
				MaxTokens: uint32(tokens),
			}))
	}
	return ids
}

// submitVia is fabric.Submit's admission-free half (§13.1: this file's client
// cannot safely hold Config.Store — see setupRestart's comment): it resolves
// the capability the same way Submit does, sched.CapOf against the workers
// table, then writes the row with Store.Submit. It does not nudge a
// scheduler cycle — there is no local one — so a submission here lands within
// one sched.CycleEvery (5s) of the real fabricd's own ticker, not immediately.
//
// ponytail: skips §11's spill-to-CAS path (fabric.Submit's f.spill) — every
// payload this suite submits (a short chat prompt, a probe string) is well
// under the 64 KiB inline limit. A caller that needs a large request would
// need that path added here too.
func (rc *restartFleet) submitVia(t *testing.T, cap string, attrs map[string]string, in proto.Message) fabric.TaskID {
	t.Helper()
	ws, err := rc.subSt.Workers()
	if err != nil {
		t.Fatalf("reading workers to submit %s: %v", cap, err)
	}
	var found *fabricv0.Capability
	for _, w := range ws {
		if c := sched.CapOf(w.Advert, cap, attrs, nil); c != nil {
			found = c
			break
		}
	}
	if found == nil {
		t.Fatalf("no worker currently advertises %s with attrs %v", cap, attrs)
	}
	payload, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("marshalling %s request: %v", cap, err)
	}
	attempts := int64(3)
	if !found.GetIdempotent() {
		attempts = 1
	}
	id, _, err := rc.subSt.Submit(time.Now(), store.Submission{
		Queue: liveQueue, Capability: cap, Attrs: attrs,
		Requires: found.GetRequires().GetUnits(), RequestFP: found.GetRequestFp(), Request: payload,
		Idempotent: found.GetIdempotent(), MaxAttempts: attempts,
	})
	if err != nil {
		t.Fatalf("submitting %s: %v", cap, err)
	}
	return fabric.TaskID(id)
}

// restartLeaseLost extends leaseLost (two_node_test.go) with the one shape
// only a coordinator restart produces, never a worker crash or freeze: the
// old coordinator is not merely slow to answer, its process — and the
// embedded NATS server the worker's Complete rides on — is not there at all.
// w.call then fails with a plain transport error ("fabric/bus: no
// responders", "context deadline exceeded"), not a fenced Complete_Error
// whose code is LEASE_LOST, because there is nothing left to run store.Commit's
// fence. Verified against a real run: depths-mac's worker.log logged exactly
// `fabric/worker: complete task=<id> err="fabric/bus: no responders"` for
// tasks in flight when fabricd was killed, which leaseLost's "LEASE_LOST"
// substring check does not recognize.
//
// That transport failure is still proof the stale attempt did not win: the
// Complete never reached anywhere, which is exactly why the new coordinator's
// reaper was free to hand the task to a second attempt (checked separately,
// above, via o.epoch > o.expiredEpoch). Any "fabric/worker: complete" line
// for this id is sufficient — a transport failure by definition never
// delivers a clean success.
func restartLeaseLost(log, id string) bool {
	if leaseLost(log, id) {
		return true
	}
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, id) && strings.Contains(line, "fabric/worker: complete") {
			return true
		}
	}
	return false
}
