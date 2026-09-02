package cell_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/cell"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/worker"
)

// TestExpiredHolderStopsServing is the two-holder case §9.2 makes possible by
// design: the cell mailbox has no queue group, so an expired holder that is
// still subscribed receives every message the new holder does. Nothing in the
// bus stops it — only the holder's own `until` check does, and if that check
// goes away both handlers run and the cell has two writers (Invariant IV).
func TestExpiredHolderStopsServing(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	// An interval longer than the test: A never renews, so it is expired and
	// entirely unaware of it —
	// the state a process paused past its lease wakes up in.
	cfg := cell.Config{Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A",
		Interval: time.Hour, Now: clk.Now, Log: quiet()}

	var ran [2]atomic.Int32
	served := make(chan struct{}, 2)
	handler := func(i int) cell.Handler {
		return func(context.Context, *fabricv0.Envelope) ([]byte, error) {
			ran[i].Add(1)
			served <- struct{}{}
			return []byte("ok"), nil
		}
	}
	a, err := cell.Spawn(t.Context(), cfg, handler(0))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	clk.Advance(cell.LeaseTTL + time.Second)
	cfg.Owner = "B"
	bb, err := cell.Spawn(t.Context(), cfg, handler(1))
	if err != nil {
		t.Fatal(err)
	}
	defer bb.Close()

	// Tell, not Ask: a publish reaches every subscriber on the subject, which
	// is exactly the delivery an expired holder is still receiving.
	cl := cell.NewClient(b, "home", "user:test")
	if err := cl.Tell(t.Context(), "fleet", &fabricv0.Progress{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("nobody served the message")
	}
	if got := ran[0].Load(); got != 0 {
		t.Fatalf("the expired holder ran the handler %d times, want 0", got)
	}
	if got := ran[1].Load(); got != 1 {
		t.Fatalf("the live holder ran the handler %d times, want 1", got)
	}
}

// TestLeaseLostCancelsTheHandler: §13's epoch exists because a paused holder
// must stop acting on the thing it no longer owns. Fencing the reply is only
// half — the handler's own writes to the device keep going until something
// cancels it.
func TestLeaseLostCancelsTheHandler(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	entered, stopped := make(chan struct{}), make(chan error, 1)
	a, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A",
		// A real renew loop, ticking fast against the fake clock: the lease
		// times out because the clock moved, not because the test waited.
		Interval: time.Millisecond, Now: clk.Now, Log: quiet(),
	}, func(ctx context.Context, _ *fabricv0.Envelope) ([]byte, error) {
		close(entered)
		<-ctx.Done()
		stopped <- ctx.Err()
		return nil, ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	go func() {
		cl := cell.NewClient(b, "home", "user:test")
		_, _ = cl.Ask(context.Background(), "fleet", &fabricv0.Progress{}, 10*time.Second)
	}()
	<-entered

	// B takes over while A's handler is still inside the device call.
	clk.Advance(cell.LeaseTTL + time.Second)
	bb, err := cell.Claim(t.Context(), b, bus.KeyCell("home", "fleet"), "B", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	if bb.Epoch() != 2 {
		t.Fatalf("takeover epoch = %d, want 2", bb.Epoch())
	}
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler ctx ended with %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the deposed holder's handler was never cancelled")
	}
}

// lossyKV writes through and then reports the conflict anyway, which is what a
// JetStream Update whose ack is lost looks like from the client: the key HAS
// moved on, and it moved to what this holder wrote.
type lossyKV struct {
	bus.KV
	mu   sync.Mutex
	drop int
}

func (k *lossyKV) Update(ctx context.Context, key string, val []byte, rev uint64) (uint64, error) {
	next, err := k.KV.Update(ctx, key, val, rev)
	k.mu.Lock()
	defer k.mu.Unlock()
	if err == nil && k.drop > 0 {
		k.drop--
		return 0, bus.ErrConflict
	}
	return next, err
}

// TestRenewSurvivesALostAck is why Renew reads the key back before concluding
// LEASE_LOST. Treating the conflict as a takeover would tear down a fabricd
// that still owns coord.home — and, because the client's revision never heals
// on its own, it would do it on every renewal from then on.
func TestRenewSurvivesALostAck(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	kv := &lossyKV{KV: b}
	key := bus.KeyCell("home", "fleet")

	l, err := cell.Claim(t.Context(), kv, key, "A", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	kv.mu.Lock()
	kv.drop = 1
	kv.mu.Unlock()

	clk.Advance(cell.RenewEvery)
	if err := l.Renew(t.Context()); err != nil {
		t.Fatalf("renew through a lost ack = %v, want nil", err)
	}
	if l.Epoch() != 1 {
		t.Fatalf("epoch moved to %d; a lost ack is not a takeover", l.Epoch())
	}
	// The revision healed: the next renewal is an ordinary one.
	clk.Advance(cell.RenewEvery)
	if err := l.Renew(t.Context()); err != nil {
		t.Fatalf("renew after recovery = %v, want nil", err)
	}
	if want := clk.Now().Add(cell.LeaseTTL); !l.Until().Equal(want) {
		t.Fatalf("until = %v, want %v", l.Until(), want)
	}
	// And a genuine takeover is still LEASE_LOST.
	clk.Advance(cell.LeaseTTL + time.Second)
	if _, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now); err != nil {
		t.Fatal(err)
	}
	if err := l.Renew(t.Context()); !errors.Is(err, fabric.ErrLeaseLost) {
		t.Fatalf("renew after a real takeover = %v, want LEASE_LOST", err)
	}
}

// TestHandlerErrorsKeepTheirCode: a cell handler's plain error is a failure the
// caller may retry, not §5.3's INTERRUPTED_NON_IDEMPOTENT — that code says a
// side effect may have half-landed and routes the task to `blocked` and a human
// (§14). Handing it to every uncoded error makes review queues out of typos.
func TestHandlerErrorsKeepTheirCode(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	var fail error
	c, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A", Now: clk.Now, Log: quiet(),
	}, func(context.Context, *fabricv0.Envelope) ([]byte, error) { return nil, fail })
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cl := cell.NewClient(b, "home", "user:test")

	fail = errors.New("bad note")
	_, err = cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second)
	var e *fabric.Error
	if !errors.As(err, &e) {
		t.Fatalf("Ask = %v, want a coded error", err)
	}
	if e.Code != "WORKER_LOST" || !e.Retryable {
		t.Fatalf("plain handler error = %+v, want a retryable WORKER_LOST", e)
	}

	// A coded error keeps its own code rather than being re-labelled.
	fail = &fabric.Error{Code: "BUDGET_EXCEEDED", Message: "too dear"}
	_, err = cl.Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second)
	if !errors.As(err, &e) || e.Code != "BUDGET_EXCEEDED" {
		t.Fatalf("coded handler error = %v, want BUDGET_EXCEEDED", err)
	}
}

// TestReleaseLetsTheNextClaimInImmediately is the redeploy case. FABRIC_CELLS
// has no TTL (Invariant XV needs the epoch to survive), so a holder that just
// exits leaves a record whose `until` refuses every challenger — including its
// own restart, which is a different owner — for a full LeaseTTL. Handing the
// key back has to work without moving the clock, and it has to leave the epoch
// where it was so the next holder still writes prev+1.
func TestReleaseLetsTheNextClaimInImmediately(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	key := bus.KeyCell("home", "fleet")
	a, err := cell.Claim(t.Context(), b, key, "A", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	// Without the release this is ErrHeld: the clock has not moved.
	if _, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now); !errors.Is(err, cell.ErrHeld) {
		t.Fatalf("claim over a live lease = %v, want ErrHeld", err)
	}
	if err := a.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	bb, err := cell.Claim(t.Context(), b, key, "B", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatalf("claim after release = %v, want the key handed over with no wait", err)
	}
	if bb.Epoch() != a.Epoch()+1 {
		t.Fatalf("epoch after release = %d, want %d; releasing must hand the key back, not reset the fence",
			bb.Epoch(), a.Epoch()+1)
	}
}

// TestDeposedCellReportsItself: a holder whose lease was taken stops serving,
// and the process that spawned it has to be able to learn that. Without
// Done/Err the host keeps running beside a cell that answers nothing and the
// only symptom is every caller timing out.
func TestDeposedCellReportsItself(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	a, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: b, Cell: "home", Name: "fleet", Owner: "A",
		Interval: time.Millisecond, Now: clk.Now, Log: quiet(),
	}, func(context.Context, *fabricv0.Envelope) ([]byte, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	select {
	case <-a.Done():
		t.Fatal("a live cell reported itself done")
	default:
	}

	clk.Advance(cell.LeaseTTL + time.Second)
	if _, err := cell.Claim(t.Context(), b, bus.KeyCell("home", "fleet"), "B", cell.LeaseTTL, clk.Now); err != nil {
		t.Fatal(err)
	}
	select {
	case <-a.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the deposed holder never closed Done; its host cannot tell it stopped serving")
	}
	if !errors.Is(a.Err(), fabric.ErrLeaseLost) {
		t.Fatalf("Err = %v, want ErrLeaseLost so the host knows it was deposed rather than shut down", a.Err())
	}
}

// TestOnlyALostLeaseEndsAHolder is §16's timing margin as a predicate.
// RenewEvery is a third of LeaseTTL precisely so two round trips can fail while
// the lease is still held; a holder that tears down on the first failed renewal
// makes that margin unreachable, and one that tears down on none of them is the
// split brain the epoch exists to prevent. Both renewLoop here and fabricd's
// leadership loop ask this one question.
func TestOnlyALostLeaseEndsAHolder(t *testing.T) {
	held := t0.Add(20 * time.Second)  // still ours
	stale := t0.Add(-1 * time.Second) // ran out while we were failing to renew

	for _, c := range []struct {
		name  string
		err   error
		until time.Time
		want  bool
	}{
		{"a bus hiccup inside the lease", errors.New("nats: timeout"), held, false},
		{"a bus hiccup past the lease", errors.New("nats: timeout"), stale, true},
		{"a takeover, lease not yet expired", fabric.ErrLeaseLost, held, true},
		{"a wrapped takeover", &fabric.Error{Code: "LEASE_LOST"}, held, true},
	} {
		if got := cell.Fatal(c.err, c.until, t0); got != c.want {
			t.Errorf("%s: Fatal = %v, want %v", c.name, got, c.want)
		}
	}
}

// unreadableKV is lossyKV plus the failure that arrives with it: the reconnect
// that dropped the Update's ack is the same reconnect that fails the read-back
// Renew does to decide whether the conflict was a takeover.
type unreadableKV struct {
	*lossyKV
	blind atomic.Bool
}

func (k *unreadableKV) Get(ctx context.Context, key string) (bus.Entry, error) {
	if k.blind.Load() {
		return bus.Entry{}, errors.New("nats: no responders available for request")
	}
	return k.lossyKV.Get(ctx, key)
}

// TestRenewKeepsTheLeaseWhenTheReadBackFails: "I could not read the key" is not
// "somebody took the key". Answering LEASE_LOST from the failed Get would spend
// the whole of §16's margin on the first bad round trip — fabricd exits on that
// code — and it would do it in exactly the case the read-back was added for,
// because a bus that just dropped an ack is the one most likely to fail the
// next request too. The lease must survive it and still heal afterwards.
func TestRenewKeepsTheLeaseWhenTheReadBackFails(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	kv := &unreadableKV{lossyKV: &lossyKV{KV: b}}
	key := bus.KeyCell("home", "fleet")

	l, err := cell.Claim(t.Context(), kv, key, "A", cell.LeaseTTL, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	kv.mu.Lock()
	kv.drop = 1
	kv.mu.Unlock()
	kv.blind.Store(true)

	clk.Advance(cell.RenewEvery)
	err = l.Renew(t.Context())
	if err == nil {
		t.Fatal("renew through a failed read-back reported success")
	}
	if errors.Is(err, fabric.ErrLeaseLost) {
		t.Fatalf("renew = %v; an unreadable key is not a takeover", err)
	}
	if cell.Fatal(err, l.Until(), clk.Now()) {
		t.Fatalf("Fatal(%v) with %v left on the lease; the margin is what makes two failed round trips survivable",
			err, l.Until().Sub(clk.Now()))
	}

	// The bus comes back: the stale revision heals and the holder is still on
	// its own epoch, having never given the key up.
	kv.blind.Store(false)
	if err := l.Renew(t.Context()); err != nil {
		t.Fatalf("renew after the bus came back = %v, want nil", err)
	}
	if l.Epoch() != 1 {
		t.Fatalf("epoch moved to %d; nobody took this lease", l.Epoch())
	}
}

// sickKV fails writes outright — a timeout, not a conflict — for a while.
type sickKV struct {
	bus.KV
	fail atomic.Int32
}

func (k *sickKV) Update(ctx context.Context, key string, val []byte, rev uint64) (uint64, error) {
	if k.fail.Add(-1) >= 0 {
		return 0, errors.New("nats: timeout")
	}
	k.fail.Store(0)
	return k.KV.Update(ctx, key, val, rev)
}

// TestRenewLoopRidesOutABusHiccup is the same margin one level up: the loop, not
// the predicate. A cell that tore itself down on a failed renewal would cancel
// every in-flight handler and drop the mailbox over a hiccup it still holds the
// lease through — the outage §16 chose 10 s against 30 s to avoid.
func TestRenewLoopRidesOutABusHiccup(t *testing.T) {
	b, clk := inproc.New(), &clock{now: t0}
	kv := &sickKV{KV: b}
	kv.fail.Store(3)
	c, err := cell.Spawn(t.Context(), cell.Config{
		Bus: b, KV: kv, Cell: "home", Name: "fleet", Owner: "A",
		Interval: time.Millisecond, Now: clk.Now, Log: quiet(),
	}, func(context.Context, *fabricv0.Envelope) ([]byte, error) { return []byte("ok"), nil })
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	deadline := time.After(5 * time.Second)
	for kv.fail.Load() > 0 {
		select {
		case <-c.Done():
			t.Fatalf("the cell gave up on a hiccup: %v", c.Err())
		case <-deadline:
			t.Fatal("the renew loop never got through its failures")
		default:
		}
	}
	if _, err := cell.NewClient(b, "home", "user:test").
		Ask(t.Context(), "fleet", &fabricv0.Progress{}, time.Second); err != nil {
		t.Fatalf("ask after the hiccup = %v; the cell stopped serving over a failure it still held the lease through", err)
	}
}

// TestCellAndTaskLeasesAgree keeps §16's four numbers in step. cell states them
// itself rather than aliasing sched/worker — aliasing made every Cell host link
// sched -> store -> modernc.org/sqlite — so this is the assert that would
// otherwise be the alias: a cell lease and a task lease answer the same
// question, and a fleet controller whose lease outlives a task lease (or renews
// slower) is a holder judged live by one half of the system and dead by the
// other. The import cost lands in the test binary, where nothing ships it.
func TestCellAndTaskLeasesAgree(t *testing.T) {
	if cell.LeaseTTL != sched.LeaseTTL {
		t.Errorf("cell.LeaseTTL = %v, sched.LeaseTTL = %v", cell.LeaseTTL, sched.LeaseTTL)
	}
	if cell.RenewEvery != worker.RenewEvery {
		t.Errorf("cell.RenewEvery = %v, worker.RenewEvery = %v", cell.RenewEvery, worker.RenewEvery)
	}
	if cell.RenewEvery*3 != cell.LeaseTTL {
		t.Errorf("renewing every %v against a %v lease: §16 renews at a third of the TTL so two round trips can fail",
			cell.RenewEvery, cell.LeaseTTL)
	}
}
