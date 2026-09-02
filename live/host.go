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
const (
	remoteDir = "fabric"
	remoteBin = "fabric-worker"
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

// Send copies a locally built binary into ~/fabric and makes it executable.
func (h Host) Send(t *testing.T, local string) {
	t.Helper()
	h.Run(t, "mkdir -p ~/"+remoteDir)
	ctx, cancel := context.WithTimeout(context.Background(), copyTimeout)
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
func (h Host) Start(t *testing.T, args ...string) int {
	t.Helper()
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	h.Run(t, "cd ~/"+remoteDir+" && nohup ./"+remoteBin+" "+strings.Join(q, " ")+
		" >> worker.log 2>&1 </dev/null & echo $! > worker.pid")
	pid := h.Pid(t)
	if pid <= 0 {
		t.Fatalf("%s: started %s but its pid file holds %d; log:\n%s", h.Addr, remoteBin, pid, h.Log(t))
	}
	return pid
}

// Pid reads ~/fabric/worker.pid.
func (h Host) Pid(t *testing.T) int {
	t.Helper()
	n, err := strconv.Atoi(strings.TrimSpace(h.Run(t, "cat ~/"+remoteDir+"/worker.pid")))
	if err != nil {
		t.Fatalf("%s: reading ~/%s/worker.pid: %v", h.Addr, remoteDir, err)
	}
	return n
}

// Signal sends one signal to the recorded pid: "KILL", "STOP", "CONT", "TERM".
func (h Host) Signal(t *testing.T, sig string) {
	t.Helper()
	h.Run(t, "kill -"+sig+" $(cat ~/"+remoteDir+"/worker.pid)")
}

// Alive reports whether the recorded pid still exists.
func (h Host) Alive(t *testing.T) bool {
	t.Helper()
	out, _ := h.Try("kill -0 $(cat ~/" + remoteDir + "/worker.pid) 2>/dev/null && echo yes || echo no")
	return strings.TrimSpace(out) == "yes"
}

// Log is everything the worker has written this run.
func (h Host) Log(t *testing.T) string {
	t.Helper()
	out, _ := h.Try("cat ~/" + remoteDir + "/worker.log 2>/dev/null")
	return out
}

// Stop ends the worker and waits for it to be gone. It is best-effort by
// design: it runs from t.Cleanup, including after a failure that may have left
// the pid file naming a process that is already dead, and turning that into a
// second failure would bury the first one.
func (h Host) Stop(t *testing.T) {
	t.Helper()
	h.Try("kill -TERM $(cat ~/" + remoteDir + "/worker.pid) 2>/dev/null")
	for i := 0; i < 20; i++ {
		if !h.Alive(t) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	h.Try("kill -KILL $(cat ~/" + remoteDir + "/worker.pid) 2>/dev/null")
}

// Idle fatals if any worker of ours is still running. It is the brief's
// "leave the host clean" made into an assertion, checked in the test rather
// than by hand afterwards.
//
// The bracket in the pattern keeps pgrep from matching the shell that carries
// it: pgrep -f reads whole command lines, and the login shell's own argv
// contains the pattern, so the naive form reports a running worker on a host
// that has none.
func (h Host) Idle(t *testing.T) {
	t.Helper()
	out, _ := h.Try("pgrep -fl '[f]abric-worker'")
	if strings.TrimSpace(out) != "" {
		t.Errorf("%s still runs a worker this suite started:\n%s", h.Addr, out)
	}
}
