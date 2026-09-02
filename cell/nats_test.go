package cell_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestCellOverNATS runs §13's two-holder case on the transport where the two
// holders really do both receive the message. inproc picks one subscriber per
// Request, so the expired holder is often simply not asked; NATS has no queue
// group on a cell mailbox (§9.2) and delivers to every subscriber, and whichever
// replies first is the answer the caller acts on. So the expired holder here is
// being handed all ten messages and must execute none of them — and the caller
// must still get the live holder's result, not the ghost's.
func TestCellOverNATS(t *testing.T) {
	b, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })

	clk := &clock{now: t0}
	// An interval longer than the test: A never renews, so it is expired and
	// unaware of it.
	cfg := cell.Config{Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A",
		Interval: time.Hour, Now: clk.Now, Log: quiet()}
	var ran [2]atomic.Int32
	handler := func(i int) cell.Handler {
		return func(context.Context, *fabricv0.Envelope) ([]byte, error) {
			ran[i].Add(1)
			return []byte("from-" + string(rune('A'+i))), nil
		}
	}

	a, err := cell.Spawn(t.Context(), cfg, handler(0))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	cl := cell.NewClient(b, "home", "user:test")
	if out, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, 2*time.Second); err != nil {
		t.Fatalf("Ask to the live holder: %v", err)
	} else if string(out) != "from-A" {
		t.Fatalf("Ask = %q, want from-A", out)
	}

	clk.Advance(cell.LeaseTTL + time.Second)
	cfg.Owner = "B"
	bb, err := cell.Spawn(t.Context(), cfg, handler(1))
	if err != nil {
		t.Fatal(err)
	}
	defer bb.Close()
	if bb.Epoch() != 2 {
		t.Fatalf("takeover epoch = %d, want 2", bb.Epoch())
	}

	// Ten in a row: A is delivered every one of them (that is what no queue
	// group means), so ran[0] staying at 1 is the assertion that matters — the
	// reply race is decided by the transport, but whether the deposed holder
	// touches the device is decided here. A running even once after the takeover
	// is the fleethub double-controller bug.
	for i := range 10 {
		out, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, 2*time.Second)
		if err != nil {
			t.Fatalf("Ask %d after the takeover: %v", i, err)
		}
		if string(out) != "from-B" {
			t.Fatalf("Ask %d = %q, want from-B: the expired holder answered", i, out)
		}
	}
	if got := ran[0].Load(); got != 1 {
		t.Fatalf("the expired holder ran %d times, want 1 (the Ask made while it held the lease)", got)
	}
	if got := ran[1].Load(); got != 10 {
		t.Fatalf("the live holder ran %d times, want 10", got)
	}
}
