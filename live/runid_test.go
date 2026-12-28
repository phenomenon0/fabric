//go:build live

package live

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strconv"
)

// runTag is what makes two `go test -tags live` processes able to share this
// fleet at the same time.
//
// Every name this suite plants on a machine it does not own used to be a
// constant: ~/fabric/worker.pid, the binary beside it, the cell, port 4222.
// One run was therefore the only run — a second one truncated the first's log
// in Send, overwrote the pid file in Start (so the first run's cleanup killed
// the second run's worker), and tripped MustIdle before it got that far. That
// was fine while the suite was the only thing on the fleet and fatal the
// moment stages run in parallel, which is also the only way this fabric ever
// gets tested under concurrent load.
//
// The tag is per test *process*, not per test: tests inside one binary run
// sequentially and are meant to share the binary they scp'd. The pid half
// makes it unique among the runs alive right now, which is what concurrency
// needs; the random half makes it unique against a directory left behind by a
// dead run whose pid has since been recycled, which is what a shared host
// needs. Both halves are in every path and every process name, so a human
// reading `pgrep -fl` on the Mac can tell which run owns what.
var runTag = func() string {
	var b [3]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("live: reading random for runTag: " + err.Error())
	}
	return fmt.Sprintf("%d-%s", os.Getpid(), hex.EncodeToString(b[:]))
}()

// bracket turns a process name into a pgrep -f pattern that cannot match the
// shell carrying it: pgrep reads whole command lines, and the login shell's
// argv contains the pattern itself, so the naive form reports a worker on a
// host that has none. Same trick host_test.go's workers() always used, lifted
// out because the name it is applied to is now computed.
func bracket(name string) string {
	if name == "" {
		return name
	}
	return "[" + name[:1] + "]" + name[1:]
}

// liveCell is not "home": these tests start an embedded NATS server and a
// coordinator lease, and running them in the cell a real fabricd uses would
// have them fight over coord.home. It carries runTag for the same reason as
// everything else here — two runs must not fight over coord.live either.
//
// The cell is in fact already isolated by construction, since each run has its
// own embedded NATS server and its own SQLite file, so nothing crosses between
// them even under one name. The tag is here anyway because it costs nothing and
// it makes the isolation legible in a log line instead of being a property you
// have to reconstruct from the topology.
var liveCell = "live-" + runTag

// coordPort is the port this run's coordinator listens on, asked of the kernel
// once per process rather than hardcoded to 4222.
//
// 4222 was the single hardest blocker to running two suites at once: the second
// one's preflight found the first one's coordinator on the port and fatally
// refused to start. Per process and not per test is deliberate — tests inside
// one binary run sequentially, which is the same assumption the constant made,
// and one port keeps piNats and fedNats plain package-level values instead of
// functions threaded through every worker's argv.
//
// The listener is closed before the value is used, so there is a gap in which
// something else could take the port. That is strictly better than what it
// replaces, which lost the race to *itself* every single time; and the tests
// keep their explicit pre-bind check, which now fails naming a port that was
// free moments ago rather than one that was never going to be.
var coordPort = func() int {
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		panic("live: asking the kernel for a free coordinator port: " + err.Error())
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}()

// coordURL is the coordinator's address as seen from a given route into omen.
// The host differs per node — the Mac and fedora-1 come in over Tailscale, the
// Pi over its USB-ethernet link — and only the port is shared.
func coordURL(host string) string {
	return "nats://" + host + ":" + strconv.Itoa(coordPort)
}

// localBin is the name this run's omen-side worker binary is built under. The
// local worker is started directly rather than through Host, so it needs the
// tag in its filename for the same reason remoteBin does: the pgrep that guards
// "nobody else is answering for node omen" reads process names, and without the
// tag it sees every concurrent run's omen worker and refuses to start.
func localBin(goos, goarch string) string {
	return "fabric-worker-" + runTag + "-" + goos + "-" + goarch
}
