package cell_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/cell"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

var t0 = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

// clock is the fake time every lease test runs on: §13's TTL is 30 s and no
// test may wait it out.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// TestClaimIsExclusive is the `viznode-fleet-smoke.timer` incident as a test
// (§13): two would-be holders, one resource. If the second claim succeeded
// while the first was live, both would answer the mailbox and both would stamp
// replies with an epoch a caller cannot tell apart.
func TestClaimIsExclusive(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	key := bus.KeyCell("home", "fleet")

	a, err := cell.Claim(t.Context(), b, key, "A", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	if a.Epoch() != 1 {
		t.Fatalf("first epoch = %d, want 1", a.Epoch())
	}
	if _, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now); !errors.Is(err, cell.ErrHeld) {
		t.Fatalf("claim against a live lease = %v, want ErrHeld", err)
	}
	// Even the same owner is refused: a restarted process must not reuse the
	// epoch its predecessor's in-flight replies are still carrying.
	if _, err := cell.Claim(t.Context(), b, key, "A", cell.LeaseTTL, clk.Now); !errors.Is(err, cell.ErrHeld) {
		t.Fatalf("re-claim by the same owner = %v, want ErrHeld", err)
	}

	// Renewing keeps it out of reach across the original expiry.
	clk.Advance(cell.RenewEvery)
	if err := a.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(cell.LeaseTTL - cell.RenewEvery)
	if _, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now); !errors.Is(err, cell.ErrHeld) {
		t.Fatalf("claim against a renewed lease = %v, want ErrHeld", err)
	}
}

// TestTakeoverBumpsEpoch: an expired lease is takeable, the epoch moves, and
// the old holder finds out on its next renewal instead of carrying on. The
// monotonic epoch is what makes a late reply from A detectable after B took
// over — without the bump both would say "epoch 1".
func TestTakeoverBumpsEpoch(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	key := bus.KeyCell("home", "fleet")

	a, err := cell.Claim(t.Context(), b, key, "A", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(cell.LeaseTTL + time.Second)

	bb, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	if bb.Epoch() != a.Epoch()+1 {
		t.Fatalf("takeover epoch = %d, want %d", bb.Epoch(), a.Epoch()+1)
	}
	if err := a.Renew(t.Context()); !errors.Is(err, fabric.ErrLeaseLost) {
		t.Fatalf("old holder's renew = %v, want LEASE_LOST", err)
	}
	// And B, who actually holds it, still can.
	if err := bb.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestAskCarriesEpoch is §13 rule 2 on the happy path: the reply is the
// handler's answer and the epoch it ran under, so a caller can fence on it.
func TestAskCarriesEpoch(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	c, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "omen", Now: clk.Now, Log: quiet(),
	}, func(_ context.Context, env *fabricv0.Envelope) ([]byte, error) {
		var in fabricv0.Progress
		if err := proto.Unmarshal(env.GetPayload(), &in); err != nil {
			return nil, err
		}
		return []byte("saw:" + in.GetNote()), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	cl := cell.NewClient(b, "home", "user:test")
	out, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{Note: "hello"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "saw:hello" {
		t.Fatalf("Ask = %q, want %q", out, "saw:hello")
	}

	// A handler error comes back as a §4.2 code, not a bare string.
	c2 := cl
	if _, err := c2.Ask(t.Context(), "missing", &fabricv0.Progress{}, time.Second); !errors.Is(err, fabric.ErrNotFound) {
		t.Fatalf("Ask to an unheld cell = %v, want NOT_FOUND", err)
	}
}

// TestStaleHolderRejected is the fence itself: after the caller has seen epoch
// 2, a reply stamped epoch 1 is a message from a holder that has been replaced,
// and taking it would be the fleethub double-controller bug with extra steps.
func TestStaleHolderRejected(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	cfg := cell.Config{Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A", Now: clk.Now, Log: quiet()}
	echo := func(_ context.Context, env *fabricv0.Envelope) ([]byte, error) { return []byte("ok"), nil }

	a, err := cell.Spawn(t.Context(), cfg, echo)
	if err != nil {
		t.Fatal(err)
	}
	cl := cell.NewClient(b, "home", "user:test")
	if _, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second); err != nil {
		t.Fatal(err)
	}
	a.Close()

	clk.Advance(cell.LeaseTTL + time.Second)
	cfg.Owner = "B"
	bb, err := cell.Spawn(t.Context(), cfg, echo)
	if err != nil {
		t.Fatal(err)
	}
	if bb.Epoch() != 2 {
		t.Fatalf("B's epoch = %d, want 2", bb.Epoch())
	}
	if _, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second); err != nil {
		t.Fatal(err)
	}
	bb.Close()

	// A ghost: the old holder answering at its old epoch, which is exactly what
	// a process that was paused past its lease does when it wakes up.
	ghost, err := b.Subscribe(bus.SubjCell("home", "fleet"), "", func(m bus.Msg) {
		rep, _ := proto.Marshal(&fabricv0.Complete{Epoch: 1,
			Outcome: &fabricv0.Complete_Result{Result: []byte("stale")}})
		m.Reply(rep)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ghost.Unsubscribe()

	out, err := cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second)
	if !errors.Is(err, fabric.ErrLeaseLost) {
		t.Fatalf("stale reply = %q, err %v, want LEASE_LOST", out, err)
	}
}

// TestTellIsSerialised: §13 calls a Cell a single writer, and the state the
// handler closes over has no lock. If two deliveries could overlap, that
// promise would be false and every Cell would need one.
func TestTellIsSerialised(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	var n int // deliberately unguarded: the Cell is the guard
	done := make(chan struct{})
	c, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: b, Cell: "home", Name: "counter", Owner: "omen", Now: clk.Now, Log: quiet(),
	}, func(context.Context, *fabricv0.Envelope) ([]byte, error) {
		n++
		if n == 50 {
			close(done)
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	cl := cell.NewClient(b, "home", "user:test")
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := cl.Tell(t.Context(), "counter", &fabricv0.Progress{}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cell handled fewer than 50 messages")
	}
}
