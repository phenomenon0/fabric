package sched_test

import (
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// wire is a TCP forwarder with one knob: cut severs every live connection and
// blackholes new ones until heal. It sits between a worker and the bus so a
// test can take the network away and give it back.
//
// It exists because closing the worker's own Bus — what TestNATSWorkerLossIsReaped
// does — cannot reach the case below. A Close is orderly and permanent: the
// NATS client shuts down deliberately and never comes back, so the worker that
// lost its link is gone for good and the only question left is whether the
// coordinator reaps it. A real partition is neither. The connection dies with
// no goodbye, the client reconnects by itself the moment the path is back, and
// the worker was healthy and executing the whole time. That returning worker,
// still holding the lease it was granted before the cut, is the thing nothing
// in this package has tested.
//
// ponytail: cut/heal only. Toxiproxy is the ready-made version of this and
// carries latency, jitter, bandwidth and slow-close as well — worth adopting if
// a test ever needs to assert on those, but a knob with no assertion behind it
// is the `draining` bug in miniature, so this stays at the one fault that has
// a test.
type wire struct {
	ln  net.Listener
	url string

	mu    sync.Mutex
	cut   bool
	conns []net.Conn
}

// newWire forwards a fresh local port to upstream (a nats:// URL) and returns
// the forwarder's own URL for a worker to dial.
func newWire(t *testing.T, upstream string) *wire {
	t.Helper()
	host := upstream
	if i := len("nats://"); len(host) > i && host[:i] == "nats://" {
		host = host[i:]
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("wire listen: %v", err)
	}
	w := &wire{ln: ln, url: "nats://" + ln.Addr().String()}
	go w.serve(host)
	t.Cleanup(func() {
		ln.Close()
		w.Cut()
	})
	return w
}

func (w *wire) serve(upstream string) {
	for {
		c, err := w.ln.Accept()
		if err != nil {
			return // listener closed
		}
		w.mu.Lock()
		down := w.cut
		w.mu.Unlock()
		if down {
			// Refuse rather than accept-and-hang: a client that gets a closed
			// connection retries on its own backoff, which is what a machine
			// whose route is gone actually sees.
			c.Close()
			continue
		}
		up, err := net.Dial("tcp", upstream)
		if err != nil {
			c.Close()
			continue
		}
		w.mu.Lock()
		w.conns = append(w.conns, c, up)
		w.mu.Unlock()
		go func() { io.Copy(up, c); up.Close() }()
		go func() { io.Copy(c, up); c.Close() }()
	}
}

// Cut drops the network. Every open connection is closed from under both ends
// and new ones are refused until Heal.
func (w *wire) Cut() {
	w.mu.Lock()
	w.cut = true
	conns := w.conns
	w.conns = nil
	w.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
}

// Heal puts the network back. The NATS client reconnects on its own.
func (w *wire) Heal() {
	w.mu.Lock()
	w.cut = false
	w.mu.Unlock()
}

// TestAWorkerThatLostTheNetworkCannotCommitWhenItComesBack is the fault every
// other test in this package reaches by proxy and none reaches directly: the
// link dies, the work is reaped and redone elsewhere, and then the original
// worker — never stopped, never restarted, still holding the attempt it was
// running — gets its network back and tries to report success.
//
// Both halves matter and they fail differently.
//
// If the reap does not happen, the fabric waits forever on a worker that cannot
// answer: work stranded by a partition, which is the failure a lease exists to
// prevent. If the fence does not hold, the returning worker's COMPLETE lands on
// top of an attempt that already finished on another node, and the task commits
// twice — a double effect, from a run that looked healthy from every side.
// §5.2 fences worker writes on {task_id, lease_epoch, worker_id}, and this is
// the case that fence is for: not a hostile worker, just a slow one holding a
// receipt that stopped being valid while it was away.
//
// A cut, not a Close: see wire. The worker has to survive its own partition for
// the second half of the test to exist at all.
func TestAWorkerThatLostTheNetworkCannotCommitWhenItComesBack(t *testing.T) {
	f := newNetFx(t)
	hold := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	defer release() // before the workers close, so no handler is stuck

	// w1 dials through the forwarder; it is the only worker at submit time, so
	// the task is certainly on the node whose network is about to go, rather
	// than wherever placement felt like putting it.
	net1 := newWire(t, f.url)
	f.addNodeVia("w1", net1.url, map[string]string{"model": "a"}, hold)
	f.waitWorkers(1)

	const label = "partitioned"
	id := f.submit(label, map[string]string{"model": "a"})
	f.waitState(id, "running")

	// Somewhere for the work to go, on the real URL: this test partitions one
	// node, not the fleet.
	f.addNode("w2", map[string]string{"model": "a"}, nil)
	f.waitWorkers(2)

	// The partition. w1's process is untouched — its handler is still parked in
	// `hold`, its ticker still fires, and every renew it makes from here fails
	// on a dead socket instead of not being made at all.
	net1.Cut()

	// §16: past the granted lease the reaper judges w1's leases expired and its
	// heartbeat older than the 15 s liveness rule. advancePast rereads rather
	// than advancing a guessed interval, because a renew already on the wire
	// when the cut landed still extends the lease from whenever it applied.
	f.advancePast(map[string]string{label: id})
	f.waitState(id, "pending")
	f.clk.Advance(2 * time.Second) // §5.1 backoff: readmission is its own step

	// Redone on w2 while w1 is still away.
	f.waitState(id, "succeeded")
	if got := f.events(id, "COMPLETED"); got != 1 {
		t.Fatalf("task %s has %d COMPLETED events after the reap, want exactly 1", label, got)
	}

	// The half a Close can never reach: the network comes back, w1's client
	// reconnects on its own, and the handler it has been holding all along
	// finally returns — into a fabric that moved on without it.
	net1.Heal()
	release()

	// Proof that w1 genuinely came back, and the reason it is an assertion
	// rather than a comment: without it every check below passes just as well
	// when the network stays down, and this test would be measuring a worker
	// that never returned. The clock is stepped first so a heartbeat written
	// after the heal is distinguishable from the one before it — on a frozen
	// clock every heartbeat carries the same instant and "it wrote again" is
	// not observable.
	f.clk.Advance(time.Second)
	back := f.clk.Now()
	rejoined := time.Now().Add(15 * time.Second)
	for {
		ws, err := f.st.Workers()
		if err != nil {
			t.Fatalf("workers: %v", err)
		}
		seen := false
		for _, w := range ws {
			if w.ID == testWorkerID("w1") && !w.LastHeartbeat.Before(back) {
				seen = true
			}
		}
		if seen {
			break
		}
		if time.Now().After(rejoined) {
			t.Fatalf("w1 never heartbeat again after the network came back, so nothing below is " +
				"testing a returning worker")
		}
		time.Sleep(netTick)
	}

	// Nothing about w1's return may change the outcome. A second COMPLETED here
	// is a task committed twice; a state that is no longer succeeded is a
	// finished task reopened by a straggler. Polled rather than asserted once,
	// because the stale COMPLETE travels over a reconnecting client and would
	// otherwise be raced by the assertion that is supposed to catch it.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := f.events(id, "COMPLETED"); got != 1 {
			t.Fatalf("task %s has %d COMPLETED events after w1 came back, want exactly 1: the "+
				"returning worker committed on top of the attempt that already finished on w2", label, got)
		}
		got, err := f.st.Get(id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if got.State != "succeeded" {
			t.Fatalf("task %s is %q after w1 came back, want it left succeeded", label, got.State)
		}
		time.Sleep(netTick)
	}

	// Both workers ran it — that is at-least-once doing its job, and is not a
	// defect. Exactly one of those runs was allowed to commit, which is the
	// once-only half, and it is the assertion above that holds it.
	ran := f.ranBy(label)
	if ran["w1"] != 1 || ran["w2"] != 1 {
		t.Fatalf("task %s ran %v, want it started once on each: once on w1 before the cut and once "+
			"on w2 after the reap", label, ran)
	}
	t.Logf("netfault: %s ran on %v, exactly one COMPLETED; w1 rejoined holding a stale lease and "+
		"changed nothing", label, fmt.Sprintf("%v", ran))
}
