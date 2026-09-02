package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
)

// TestLosingLeadershipExitsTheProcess drives the whole shutdown shape §13.1
// asks for, not the predicate inside it: a fabricd that is deposed has to
// *return*, with an error a supervisor can see. The parts that make that hard
// are all outside the predicate — the coordinator's cycle goroutine only stops
// when the context does, so returning with the signal context still live
// deadlocks in co.Close() and the deposed process keeps running placement
// passes forever with no exit code and no restart. Which is the split brain the
// fence exists to prevent, arrived at through the fence itself.
func TestLosingLeadershipExitsTheProcess(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()

	exit := make(chan error, 1)
	go func() {
		exit <- serve(ctx, stop, config{
			db: filepath.Join(dir, "fabric.db"), host: "127.0.0.1", port: port, cell: "home",
			// A renewal every 200 ms: the takeover below is still noticed in
			// milliseconds instead of a third of a 30 s lease, but the CAS
			// window between two renewals is wide enough that a Get→Update
			// round trip fits inside it. At 20 ms it did not, under -race with
			// every other package building in parallel: the revision moved
			// under every attempt for the whole 15 s and the suite went red on
			// a coordinator that was behaving perfectly.
			renew: 200 * time.Millisecond,
		}, quiet())
	}()

	// A second client on the same bus, standing in for the fabricd that comes
	// up on another host — or, in the failure this actually guards, the same
	// one restarted while this process still thinks it leads.
	b := dial(t, port)
	defer b.Close()
	key := bus.KeyCoord("home")

	// Take coord.home by CAS, exactly as cell.Claim does after an expiry. The
	// retry is not a poll for readiness: the leader is renewing every 200 ms, so
	// the revision moves under us and losing the race means trying the next one.
	deadline := time.Now().Add(15 * time.Second)
	var took bool
	var tries int
	var lastErr error // the last Get or Update failure, so a deadline can say which it lost to
	for !took && time.Now().Before(deadline) {
		tries++
		e, err := b.Get(ctx, key)
		if err != nil {
			// Not there yet: the coordinator has not claimed it.
			lastErr = err
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var cur bus.CellRecord
		if err := json.Unmarshal(e.Value, &cur); err != nil {
			t.Fatal(err)
		}
		val, _ := json.Marshal(bus.CellRecord{
			Owner: "another-fabricd", Epoch: cur.Epoch + 1, Until: time.Now().Add(30 * time.Second),
		})
		if _, err := b.Update(ctx, key, val, e.Revision); err == nil {
			took = true
		} else if !errors.Is(err, bus.ErrConflict) {
			t.Fatal(err)
		} else {
			lastErr = err
		}
	}
	if !took {
		// Naming the count and the last error is the difference between a
		// future flake that can be chased and one that cannot: "the key never
		// appeared" and "every CAS lost to the renewal" are different bugs and
		// the bare message told them apart in neither direction.
		t.Fatalf("never got coord.home away from the running coordinator in %d attempts; last failure: %v",
			tries, lastErr)
	}

	select {
	case err := <-exit:
		if !errors.Is(err, fabric.ErrLeaseLost) {
			t.Fatalf("serve returned %v, want LEASE_LOST: a supervisor has to be able to tell a deposed coordinator from a clean stop", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a deposed coordinator never exited; it is still placing work with an epoch every worker refuses")
	}
}

// freePort picks a port the embedded server can have. The test needs to know it
// in advance because it dials the same server as a second client, and asking
// the OS for one (Port: -1) would leave the URL only in the log line.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func dial(t *testing.T, port int) *natsbus.Bus {
	t.Helper()
	url := "nats://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, err := natsbus.Open(t.Context(), natsbus.Config{URL: url, Cell: "home"})
		if err == nil {
			return b
		}
		if time.Now().After(deadline) {
			t.Fatalf("dialling the coordinator's bus: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
