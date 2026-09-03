//go:build live

// Package live is BLUEPRINT §17 row 2: the tests that are only worth anything
// against real hardware. Everything else in this repo runs on an injected
// clock and a simulated worker; these run two real nodes, two real model
// servers and real signals, because the properties row 2 asks about — per-node
// throughput, zero double-commits, exactly-once re-placement after a kill —
// are properties of wall time, sockets and SIGKILL, and a fake clock cannot
// be wrong about them.
//
// A live test never skips. A skip here would report "nothing to see" for the
// one thing the suite exists to check, so an unreachable host, a model server
// that is not serving or a busy port is a t.Fatal naming the host and the
// command that failed.
package live

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// remoteDir is the only directory these tests write to on a remote host, and
// worker.log / worker.pid the only files in it besides the binary. Nothing
// here ever touches a path outside it or a process it did not start.
//
// Both carry runTag, which is what lets two suites share this fleet. They were
// constants, and constants meant one run at a time: a second Send truncated the
// first run's log and overwrote its binary, and a second Start overwrote
// worker.pid — the only handle a run has on its own worker — so the first run's
// cleanup killed the second run's worker. The tag is in the binary name and not
// only in the path because the process name is what pgrep sees, and "is a
// worker of *mine* still running" is a different question from "is any worker
// running" the moment two stages run at once.
var (
	remoteDir = "fabric/run-" + runTag
	remoteBin = "fabric-worker-" + runTag
)

// sshTimeout bounds a control command (start, signal, read the log). Generous
// enough for a laptop that has to wake its wifi, short enough that a wedged
// ssh fails the test instead of eating the suite's budget.
const sshTimeout = 30 * time.Second

// copyTimeout bounds the scp of a ~20 MB static binary over the LAN.
const copyTimeout = 2 * time.Minute

// Host is a machine reached over the system ssh. os/exec over the ssh binary,
// not a Go ssh library: the operator's ~/.ssh/config already holds the alias,
// the key, the ProxyJump and the host key, and a library would need all four
// re-expressed in Go to reach the same machine the same way.
type Host struct {
	Addr string // ssh destination: an alias ("depths-mac") or user@ip
}

// Try runs a shell script on the host and returns its combined output.
func (h Host) Try(script string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sshTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ssh",
		"-o", "BatchMode=yes", "-o", "ConnectTimeout=10", h.Addr, script)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("ssh %s %q: %w: %s", h.Addr, script, err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// Run is Try, fatal on failure: a live test that cannot reach its second node
// has nothing left to measure.
func (h Host) Run(t *testing.T, script string) string {
	t.Helper()
	out, err := h.Try(script)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return out
}

// Send copies a locally built binary into this run's remote dir and makes it
// executable.
func (h Host) Send(t *testing.T, local string) {
	t.Helper()
	// The log is truncated here and appended by every Start after it, so each
	// run's file is exactly that run's evidence while a restart inside a test
	// still keeps what the first worker wrote.
	h.Run(t, "mkdir -p ~/"+remoteDir+" && : > ~/"+remoteDir+"/worker.log")
	ctx, cancel := context.WithDeadline(context.Background(), until(t, copyTimeout))
	defer cancel()
	dst := h.Addr + ":" + remoteDir + "/" + remoteBin
	cmd := exec.CommandContext(ctx, "scp", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", local, dst)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("scp %s %s: %v: %s", local, dst, err, strings.TrimSpace(string(out)))
	}
	h.Run(t, "chmod +x ~/"+remoteDir+"/"+remoteBin)
}

// Start launches the worker in the background and returns its pid.
//
// The pid file is the whole point: these tests kill, stop and continue a
// process by number, and reaching for pkill instead would be a pattern that
// also matches the ssh command carrying it (and, on a shared machine, somebody
// else's process). The log is appended, not truncated, so a restart in the
// middle of a test keeps the evidence the earlier run wrote.
//
// Only the worker itself is backgrounded, and the braces are what make that
// true. `cd X && cmd & echo $!` backgrounds the whole `cd && cmd` list, and a
// shell cannot exec a two-command list — so it forks one that lives as long as
// the worker does, still holding the stdout and stderr ssh handed it. ssh then
// waits for an EOF that only arrives when the worker exits, and Try kills the
// call at sshTimeout with the worker already running and no pid file written.
// macOS's shell happens to exec through it and the Pi's bash does not, which is
// why two nodes' worth of runs never showed it.
func (h Host) Start(t *testing.T, args ...string) int {
	t.Helper()
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	h.Run(t, "cd ~/"+remoteDir+" && { nohup ./"+remoteBin+" "+strings.Join(q, " ")+
		" >> worker.log 2>&1 </dev/null & echo $! > worker.pid; }")
	pid := h.Pid(t)
	if pid <= 0 {
		t.Fatalf("%s: started %s but its pid file holds %d; log:\n%s", h.Addr, remoteBin, pid, h.Log(t))
	}
	return pid
}

// Pid reads this run's worker.pid.
func (h Host) Pid(t *testing.T) int {
	t.Helper()
	n, err := strconv.Atoi(strings.TrimSpace(h.Run(t, "cat ~/"+remoteDir+"/worker.pid")))
	if err != nil {
		t.Fatalf("%s: reading ~/%s/worker.pid: %v", h.Addr, remoteDir, err)
	}
	return n
}

// killScript signals the recorded pid, but only after checking it still names a
// fabric-worker.
//
// The pid file outlives the run: a cleanup that fires before Start ever wrote
// one — a failed scp, a preflight that fatals — would otherwise signal a number
// an earlier run left behind, and on a machine that has been up for weeks that
// number may have been recycled to a process this suite did not start. The
// brief's rule is that we touch only what we started, and a pid alone is not
// evidence of that.
func killScript(sig string) string {
	return "p=$(cat ~/" + remoteDir + "/worker.pid 2>/dev/null); " +
		`[ -n "$p" ] && ps -p "$p" -o command= 2>/dev/null | grep -q ` + remoteBin +
		` && kill -` + sig + ` "$p"`
}

// Signal sends one signal to the recorded pid: "KILL", "STOP", "CONT", "TERM".
// A signal that could not be delivered is fatal — the crash and stall tests are
// measuring what happens after it lands, and a silent miss would be scored as
// the fabric behaving badly.
func (h Host) Signal(t *testing.T, sig string) {
	t.Helper()
	if _, err := h.Try(killScript(sig)); err != nil {
		t.Fatalf("%s: delivering SIG%s to the worker named in ~/%s/worker.pid: %v",
			h.Addr, sig, remoteDir, err)
	}
}

// Alive reports whether the recorded pid still exists.
func (h Host) Alive(t *testing.T) bool {
	t.Helper()
	out, _ := h.Try("kill -0 $(cat ~/" + remoteDir + "/worker.pid) 2>/dev/null && echo yes || echo no")
	return strings.TrimSpace(out) == "yes"
}

// Skew is the host's clock minus this machine's, measured over the ssh that is
// already open. Seconds, not milliseconds: BSD date on the Mac has no %N, and
// the quantity this exists to report is days — the Pi on this fleet runs about
// 4.6 days behind omen. The ssh round trip is halved out for tidiness, not for
// precision; nothing here is asked to resolve a second.
//
// It is a measurement rather than a precondition. §10's Assign carries the
// lease as a duration (lease_ms), so every worker-side deadline is now two
// readings of one machine's clock, and a fleet out of sync is a fact about the
// fleet rather than something this suite has to demand be fixed first.
func (h Host) Skew(t *testing.T) time.Duration {
	t.Helper()
	before := time.Now()
	out := h.Run(t, "date -u +%s")
	mid := before.Add(time.Since(before) / 2)
	sec, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	if err != nil {
		t.Fatalf("%s: `date -u +%%s` answered %q, which is not a Unix time", h.Addr, strings.TrimSpace(out))
	}
	return time.Unix(sec, 0).Sub(mid).Round(time.Second)
}

// Log is everything the worker has written this run. Best-effort by design: its
// only callers are the diagnostic interpolations inside a fatal message, where
// a second failure would bury the first.
func (h Host) Log(t *testing.T) string {
	t.Helper()
	out, _ := h.Try("cat ~/" + remoteDir + "/worker.log 2>/dev/null")
	return out
}

// LogSize is the log's current length, the offset a later LogFrom reads from.
func (h Host) LogSize(t *testing.T) int {
	t.Helper()
	out, err := h.Try("wc -c < ~/" + remoteDir + "/worker.log")
	if err != nil {
		t.Fatalf("%s: sizing ~/%s/worker.log: %v", h.Addr, remoteDir, err)
	}
	n, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		t.Fatalf("%s: sizing ~/%s/worker.log: %q is not a byte count", h.Addr, remoteDir, out)
	}
	return n
}

// LogFrom is the log from a byte offset, fatal on an ssh failure — the reader an
// assertion uses.
//
// The arithmetic happens on the host on purpose. Slicing a best-effort local
// read at an offset taken a minute earlier panics with a slice bound when the
// second ssh comes back short, and a partial read is worse than that: it
// silently finds none of the lines it was looking for and reports the fence as
// broken on the strength of a dropped transport error.
func (h Host) LogFrom(t *testing.T, off int) string {
	t.Helper()
	out, err := h.Try(fmt.Sprintf("tail -c +%d ~/%s/worker.log", off+1, remoteDir))
	if err != nil {
		t.Fatalf("%s: reading ~/%s/worker.log from byte %d: %v", h.Addr, remoteDir, off, err)
	}
	return out
}

// Stop ends the worker and waits for it to be gone. It is best-effort by
// design: it runs from t.Cleanup, including after a failure that may have left
// the pid file naming a process that is already dead, and turning that into a
// second failure would bury the first one.
func (h Host) Stop(t *testing.T) {
	t.Helper()
	h.Try(killScript("TERM"))
	for i := 0; i < 20; i++ {
		if !h.Alive(t) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	h.Try(killScript("KILL"))
	// The pid file goes with the process it named, so the next run's cleanup
	// cannot inherit a number that now belongs to somebody else.
	h.Try("rm -f ~/" + remoteDir + "/worker.pid")
}

// workers lists the fabric-workers *this run* is responsible for on the host.
//
// The pattern is remoteBin, which carries runTag, so a worker belonging to a
// suite running beside this one is deliberately not reported: this is the
// answer to "did I leave a mess", and another run's live worker is not mine to
// kill or to fail on.
//
// The bracket in the pattern keeps pgrep from matching the shell that carries
// it: pgrep -f reads whole command lines, and the login shell's own argv
// contains the pattern, so the naive form reports a running worker on a host
// that has none. The `|| true` turns pgrep's "nothing matched" exit 1 into an
// empty answer, so a non-nil error means the ssh itself failed and is never
// reported as a dirty host.
func (h Host) workers() (string, error) {
	out, err := h.Try("pgrep -fl '" + bracket(remoteBin) + "' || true")
	return strings.TrimSpace(out), err
}

// otherWorkers lists fabric-workers on the host that belong to somebody else —
// another run happening right now, or one that died without cleaning up.
//
// It exists to be logged, never to fail. When two stages share the fleet on
// purpose the neighbours are the point, and a throughput or latency number
// measured next to three other workers means something different from one
// measured on an idle box. Printing who else was on the machine is what makes
// the difference readable later instead of looking like noise.
func (h Host) otherWorkers() (string, error) {
	out, err := h.Try("pgrep -fl '" + bracket("fabric-worker") + "' | grep -v '" + runTag + "' || true")
	return strings.TrimSpace(out), err
}

// Idle reports leftover workers, from t.Cleanup. It is the brief's "leave the
// host clean" made into an assertion, checked in the test rather than by hand
// afterwards, and it reports rather than fatals because a cleanup failure must
// not mask the test's own.
func (h Host) Idle(t *testing.T) {
	t.Helper()
	out, err := h.workers()
	if err != nil {
		t.Errorf("%s: checking for leftover workers: %v", h.Addr, err)
		return
	}
	if out != "" {
		t.Errorf("%s still runs a worker this suite started:\n%s", h.Addr, out)
	}
	// The second half of the load sample MustIdle starts. MustIdle runs during
	// setup, before this run has started a worker anywhere — so when two suites
	// launch together it truthfully reports "none" for a run that had a
	// neighbour for its entire measured life, which reads as "this ran on an
	// idle fleet" and is the opposite of the truth. One sample at each end
	// brackets the run instead of describing an instant before it began.
	if others, err := h.otherWorkers(); err != nil {
		t.Errorf("%s: checking for workers of other runs: %v", h.Addr, err)
	} else if others != "" {
		t.Logf("%s: another run's workers were still on this host at cleanup:\n%s", h.Addr, others)
	} else {
		t.Logf("%s: no other run's workers at cleanup", h.Addr)
	}
}

// Purge removes this run's directory once its workers are down.
//
// Under the old constant path every run reused ~/fabric and there was nothing
// to clean up. A per-run directory holds a ~20 MB static binary, so leaving
// them behind turns "runs are isolated" into "runs fill the Pi's card" — which
// is interference with a slower fuse. It refuses to run while a worker of this
// run is still alive, so a mis-ordered cleanup deletes a binary out from under
// its own process loudly rather than silently, and it reports rather than
// fatals for the same reason Idle does.
func (h Host) Purge(t *testing.T) {
	t.Helper()
	if out, err := h.workers(); err != nil {
		t.Errorf("%s: checking before purge: %v", h.Addr, err)
		return
	} else if out != "" {
		t.Errorf("%s: refusing to remove ~/%s while this run's worker is still up:\n%s", h.Addr, remoteDir, out)
		return
	}
	// Belt and braces on a path built from a tag: never let an empty or
	// unexpected remoteDir turn this into an rm of the home directory.
	if !strings.HasPrefix(remoteDir, "fabric/run-") {
		t.Errorf("refusing to purge unexpected remote dir %q", remoteDir)
		return
	}
	if _, err := h.Try("rm -rf ~/" + remoteDir); err != nil {
		t.Errorf("%s: removing ~/%s: %v", h.Addr, remoteDir, err)
	}
}

// MustIdle is Idle as a precondition, and it has to be fatal.
//
// A worker left behind by an earlier run under this run's own name is still
// dialing this cell and still answering for this node. Start would overwrite
// worker.pid — the only handle this suite has on the stranger — so it could
// neither be killed at cleanup nor told apart from the one we started: two
// workers would answer for one node, the crash sub-test would watch the
// survivor go on heartbeating for the node it just killed, and the host would
// be left dirty. Since runTag makes that name unique per process this should
// now be unreachable, and it stays because "unreachable" is a claim about
// runTag that is cheaper to assert than to trust.
//
// Workers belonging to *other* runs are logged and allowed. They cannot cause
// the failure above — different binary, different pid file, different cell,
// different embedded NATS — and refusing to start beside them is precisely the
// behaviour that made parallel stages impossible.
func (h Host) MustIdle(t *testing.T) {
	t.Helper()
	out, err := h.workers()
	if err != nil {
		t.Fatalf("%s: checking for leftover workers: %v", h.Addr, err)
	}
	if out != "" {
		t.Fatalf("%s already runs a %s this suite did not start, and starting a second one "+
			"would leave two workers answering for this node:\n%s\nkill it first: ssh %s 'kill <pid>'",
			h.Addr, remoteBin, out, h.Addr)
	}
	others, err := h.otherWorkers()
	if err != nil {
		t.Fatalf("%s: checking for workers of other runs: %v", h.Addr, err)
	}
	if others != "" {
		t.Logf("%s: sharing this host with another run's workers, which is allowed — "+
			"read any throughput number below as measured under this load:\n%s", h.Addr, others)
	} else {
		t.Logf("%s: no other run's workers present", h.Addr)
	}
}

// workerSep is the separator in §5.2's worker id, and it is a const because
// this suite reads that id in four places and only one of them can call a
// helper: workerNode cuts on it, two SQL LIKEs must spell it because a query
// cannot call a Go func, and assignedWorkers prefix-matches it in Go.
//
// The const exists because of how it drifted. e43cf5c changed the separator
// from "/" to "." and fixed exactly the readers that were spelled
// strings.SplitN(worker, "/", 2) -- by introducing workerNode -- and missed the
// other three, which are string concatenations and so matched no grep for the
// old split. The result was silent for hours: a node filter that matches
// nothing does not fail, it reports "0 running" forever, so TestFourNodes'
// unplug and freeze and every per-node assertion in this suite were asserting
// over the empty set. Spelling the separator once is what makes the next change
// to it a one-line change instead of a four-line one somebody finds three of.
const workerSep = "."

// workerNode is the node half of §5.2's worker id, "<node>.<boot_id>". It cuts
// at the LAST dot, not the first: a node name may itself hold dots — the
// default is os.Hostname, and this fleet's Mac answers "Depths-Mac-Studio.local"
// — while a boot id is a ULID, which never does. Splitting at the first dot
// would report that node as "Depths-Mac-Studio" and quietly make every
// per-node assertion in these tests about a machine that does not exist.
func workerNode(worker string) string {
	if i := strings.LastIndex(worker, workerSep); i >= 0 {
		return worker[:i]
	}
	return worker
}
