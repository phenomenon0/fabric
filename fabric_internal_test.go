package fabric

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"google.golang.org/protobuf/proto"
)

// These two live inside the package because the behaviour they check is
// reached through the store: a lease has to expire 30 s from now (§16) and a
// queue has to be given a budget, and §4's caller API exposes neither a clock
// nor a queue setter. Driving f.st directly is the smallest way to put a real
// Fabric in the state and then ask the public call what it says about it.

func openInternal(t *testing.T, cap Capability, h func(context.Context, *fabricv0.Envelope) (*fabricv0.Envelope, error)) *Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := Open(ctx, Config{
		Node:      "omen",
		Store:     internalStorePath(t),
		Resources: Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	if err := Provide(f, cap, h); err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f
}

// Invariant XII: a non-idempotent task whose lease expired is never re-run, so
// the caller waiting on it must be told that — with the reason — instead of
// waiting out a retry that will not happen. Await returning nothing here is the
// failure mode that turns "we do not know if the reboot happened" into a hang.
func TestAwaitOnABlockedTaskSaysWhyInsteadOfWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started := make(chan struct{})
	f := openInternal(t, Capability{
		Name: "test.reboot", Idempotent: false, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})

	id, err := Submit(ctx, f, "test.reboot", &fabricv0.Envelope{Id: "reboot"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("handler never started")
	}

	// The lease is real and 30 s long; the reaper is the only thing that has
	// to believe it is later than that.
	if _, err := f.st.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}

	_, err = Await[*fabricv0.Envelope](ctx, f, id)
	e, ok := err.(*Error)
	if !ok {
		t.Fatalf("await err = %v (%T), want *fabric.Error", err, err)
	}
	if e.Code != ErrBlocked.Code {
		t.Fatalf("await code = %q, want %q", e.Code, ErrBlocked.Code)
	}
	if !strings.Contains(e.Message, "INTERRUPTED_NON_IDEMPOTENT") {
		t.Errorf("await message = %q, want the block reason in it", e.Message)
	}

	st, err := Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != StateBlocked || st.BlockReason != "INTERRUPTED_NON_IDEMPOTENT" {
		t.Errorf("status = %+v, want blocked/INTERRUPTED_NON_IDEMPOTENT", st)
	}
}

// §8.5: a task the budget refuses is held, not failed — and Invariant VIII says
// it has to carry the code for why. Without it the caller sees a task sitting
// in pending forever with nothing to distinguish "no money this window" from
// "no worker", which are a wait and a bug respectively.
func TestStatusNamesTheBudgetThatIsHoldingATask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	release := make(chan struct{})
	f := openInternal(t, Capability{
		Name: "test.paid", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
		Cost: Cost{PerCall: 1000, Unit: "call"},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		<-release
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})
	defer close(release)

	budget, window := int64(1500), int64(60_000)
	if err := f.st.SetQueue(store.Queue{
		ID: "batch", Weight: 1, BudgetMicro: &budget, BudgetWindowMS: &window,
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}

	if _, err := Submit(ctx, f, "test.paid", &fabricv0.Envelope{Id: "first"}); err != nil {
		t.Fatalf("submit first: %v", err)
	}
	// One call is 1000 micro-USD, so the second does not fit in 1500.
	second, err := Submit(ctx, f, "test.paid", &fabricv0.Envelope{Id: "second"})
	if err != nil {
		t.Fatalf("submit second: %v", err)
	}

	// Wait on the journal, not on a poll loop. That the refusal produces an
	// event is the point: §7 says the refusal is visible in Watch, and a
	// caller with nothing to wake on has no way to tell "held" from "nobody
	// has looked at it yet" except by asking again on a timer.
	evs, err := Watch(ctx, f, second)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	for e := range evs {
		if e.Type == EventHeld {
			break
		}
		if e.Type == EventAdmitted {
			t.Fatal("the second task was admitted; 2000 micro-USD went through a 1500 budget")
		}
	}
	st, err := Status(f, second)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.Reason == nil {
		t.Fatalf("second task = %+v, want a refusal recorded", st)
	}
	if st.Reason.Code != ErrBudgetExceeded.Code {
		t.Fatalf("refusal code = %q, want %q", st.Reason.Code, ErrBudgetExceeded.Code)
	}
	if st.State != StatePending {
		t.Errorf("state = %q, want pending: a refused task waits, it does not fail", st.State)
	}
	if st.Reason.RetryAfter <= 0 {
		t.Errorf("retry-after = %v, want the rest of the window", st.Reason.RetryAfter)
	}
}

// §5.1 draws two edges out of blocked and §14 makes them the approval decision.
// Through §4's API they are the difference between "a human can still resume
// it" as a comment and as a thing a human can do: without them the reaper's
// blocked state is a one-way door and every interrupted non-idempotent task in
// the table stays there for the life of the process.
func TestBlockedTasksCanBeResumedOrRejectedThroughTheAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started := make(chan string, 8)
	f := openInternal(t, Capability{
		Name: "test.reboot", Idempotent: false, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		started <- in.GetId()
		<-ctx.Done()
		return nil, ctx.Err()
	})

	ids := map[string]TaskID{}
	for _, name := range []string{"resume-me", "reject-me"} {
		id, err := Submit(ctx, f, "test.reboot", &fabricv0.Envelope{Id: name})
		if err != nil {
			t.Fatalf("submit %s: %v", name, err)
		}
		ids[name] = id
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("both handlers never started")
		}
	}
	if _, err := f.st.Reap(time.Now().Add(sched.LeaseTTL + time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}
	for name, id := range ids {
		if st, err := Status(f, id); err != nil || st.State != StateBlocked {
			t.Fatalf("%s = %+v (err %v), want blocked", name, st, err)
		}
	}

	if err := Resume(ctx, f, ids["resume-me"]); err != nil {
		t.Fatalf("resume: %v", err)
	}
	// The decision is taken once. A second approval of the same task — a
	// double-clicked button, a retried request — must not queue a second run
	// of the very capability that is not safe to run twice.
	err := Resume(ctx, f, ids["resume-me"])
	if e, ok := err.(*Error); !ok || e.Code != ErrNotFound.Code {
		t.Errorf("second resume = %v, want NOT_FOUND", err)
	}

	if err := Reject(ctx, f, ids["reject-me"], "not safe to repeat"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	// A rejected task is finished, so the caller stops waiting instead of
	// being left on a task nothing will ever move.
	_, err = Await[*fabricv0.Envelope](ctx, f, ids["reject-me"])
	e, ok := err.(*Error)
	if !ok || e.Code != ErrCancelled.Code {
		t.Fatalf("await after reject = %v (%T), want CANCELLED", err, err)
	}
	if !strings.Contains(e.Message, "not safe to repeat") {
		t.Errorf("await message = %q, want the human's reason in it", e.Message)
	}
	if st, _ := Status(f, ids["reject-me"]); st.State != StateFailed {
		t.Errorf("state = %q, want failed (§5.1's blocked --reject--> failed)", st.State)
	}
}

// Two nodes providing one capability are interchangeable only when every part
// of the callable contract agrees. Choosing request/reply schemas, retryability,
// timeout, price, or safety policy by worker-id order changes the meaning of a
// durable task when it is retried on another node. Attrs and Requires are the
// deliberate exceptions: they describe an instance and placement freezes the
// selected instance's values separately.
func TestOneCapabilityFromTwoDisagreeingProviders(t *testing.T) {
	// This test reads f.capability against adverts it upserts directly, so the
	// registered capability is only there to open the fabric. It still needs a
	// handler: an advert with nothing behind it is what ProvideAll refuses.
	f := openInternal(t, Capability{Name: "unused"},
		func(context.Context, *fabricv0.Envelope) (*fabricv0.Envelope, error) { return nil, nil })
	base := &fabricv0.Capability{
		Name: "fs.write", RequestFp: []byte("request"), ReplyFp: []byte("reply"),
		RequestType: "example.Request", ReplyType: "example.Reply", Idempotent: true,
		Risk: string(RiskLowWrite), SideEffect: string(SideEffectPersistent), TimeoutMs: 1000,
		Cost:  &fabricv0.Cost{PerCallMicro: 11, PerUnitMicro: 2, Unit: "item"},
		Attrs: map[string]string{"node": "a"}, Requires: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 1}},
	}
	other := proto.Clone(base).(*fabricv0.Capability)
	other.Attrs = map[string]string{"node": "b"}
	other.Requires = &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 2}}
	upsert := func(tb testing.TB, a, b *fabricv0.Capability) {
		tb.Helper()
		for id, cap := range map[string]*fabricv0.Capability{"a-node": a, "b-node": b} {
			if err := f.st.UpsertWorker(f.cfg.Now(), &fabricv0.Advert{
				WorkerId: id + ".boot", Node: id, BootId: "boot", Caps: []*fabricv0.Capability{cap},
			}); err != nil {
				tb.Fatalf("upsert %s: %v", id, err)
			}
		}
	}
	upsert(t, base, other)
	if _, _, err := f.capability("fs.write", nil); err != nil {
		t.Fatalf("instance attrs/requires disagreement = %v, want providers to remain interchangeable", err)
	}

	cases := map[string]func(*fabricv0.Capability){
		"request schema": func(c *fabricv0.Capability) { c.RequestFp = []byte("other") },
		"reply schema":   func(c *fabricv0.Capability) { c.ReplyFp = []byte("other") },
		"request type":   func(c *fabricv0.Capability) { c.RequestType = "other.Request" },
		"reply type":     func(c *fabricv0.Capability) { c.ReplyType = "other.Reply" },
		"idempotence":    func(c *fabricv0.Capability) { c.Idempotent = false },
		"risk":           func(c *fabricv0.Capability) { c.Risk = string(RiskDangerous) },
		"side effect":    func(c *fabricv0.Capability) { c.SideEffect = string(SideEffectDestructive) },
		"timeout":        func(c *fabricv0.Capability) { c.TimeoutMs++ },
		"price":          func(c *fabricv0.Capability) { c.Cost.PerCallMicro++ },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			changed := proto.Clone(other).(*fabricv0.Capability)
			mutate(changed)
			upsert(t, base, changed)
			_, _, err := f.capability("fs.write", nil)
			var e *Error
			if !errorAs(err, &e) || e.Code != ErrSchemaMismatch.Code {
				t.Fatalf("provider disagreement = %v, want SCHEMA_MISMATCH", err)
			}
			if !strings.Contains(e.Message, "fabric.Attr") {
				t.Errorf("refusal = %q; want the way to constrain provider choice", e.Message)
			}
		})
	}
}

// errorAs is errors.As, named so the table above reads as one line.
func errorAs(err error, out **Error) bool { return errors.As(err, out) }

// §13.2's federation adapter marks a child task's delegation handle with
// fabric.Parent so store.Task.Parent — and eventually D1's idempotency key —
// is set without the adapter reaching past Submit into store.Submission
// itself. A Parent option that silently drops on the floor between TaskSpec
// and the row would leave every relayed child indistinguishable from a
// locally submitted task.
func TestParentOptionReachesTheStoredTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := openInternal(t, Capability{
		Name: "test.echo", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})

	id, err := Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "child"},
		Parent("edge/parent-task-1"))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	got, err := f.st.Get(string(id))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Parent != "edge/parent-task-1" {
		t.Errorf("Parent = %q, want %q: fabric.Parent did not reach the row",
			got.Parent, "edge/parent-task-1")
	}
}

// §13.2's adapter builds its upward advert (D5) from Workers() rather than
// the KV bucket (see Workers' doc comment). If this read the wrong thing — an
// empty slice, or something other than what the coordinator itself placement
// filters — a parent cell would see a fabric with no capabilities to place
// onto, silently.
func TestWorkersReturnsTheProvidingWorkersAdvert(t *testing.T) {
	f := openInternal(t, Capability{
		Name: "test.echo", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return in, nil
	})
	ws, err := f.Workers()
	if err != nil {
		t.Fatalf("workers: %v", err)
	}
	if len(ws) != 1 {
		t.Fatalf("len(workers) = %d, want 1", len(ws))
	}
	found := false
	for _, c := range ws[0].Advert.GetCaps() {
		if c.GetName() == "test.echo" {
			found = true
		}
	}
	if !found {
		t.Errorf("workers[0].Advert caps = %v, want test.echo in it", ws[0].Advert.GetCaps())
	}
}

// Attach exists because Open cannot serve this case (see Attach's doc
// comment): a process that already leads a cell cannot Open a second Fabric
// onto it without racing itself for the lease it is holding —
// TestOpenLeadsACellOnlyByHoldingItsLease (streams_test.go) proves that
// refusal from a stranger's side; this proves it from the leader's own side,
// and that Attach is the way out of it. A Fabric built from the leading
// process's own store and coordinator has to be able to Submit and Await into
// that cell with no lease of its own, sharing the one the leader holds.
func TestAttachSubmitsIntoACellItsOwnProcessAlreadyLeads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Not *inproc.Bus: leadCell only claims a real lease over a bus it does
	// not recognise as private (see leadCell), so this has to be a distinct
	// type wrapping one to reach the CAS path in-process, exactly as
	// TestOpenLeadsACellOnlyByHoldingItsLease does.
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 1)}
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	dir := t.TempDir()
	cfg := Config{
		Node: "omen", Cell: "home", Bus: b, Store: filepath.Join(dir, "fabric.db"),
		Objects: filepath.Join(dir, "objects"), Resources: Resources{"cpu_milli": 4000},
		Log: quiet,
	}

	lead, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { lead.Close() })
	if err := Provide(lead, Capability{
		Name: "test.echo", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	}); err != nil {
		t.Fatalf("provide: %v", err)
	}

	// The failure Attach exists to route around: a second Open onto the same
	// cell, from the same process, is refused exactly like a stranger's would
	// be.
	_, err = Open(ctx, cfg)
	var fe *Error
	if !errorAs(err, &fe) || fe.Code != ErrStaleCoordinator.Code {
		t.Fatalf("a second Open onto a cell this process already leads = %v, want %s",
			err, ErrStaleCoordinator.Code)
	}

	att, err := Attach(ctx, cfg, lead.st, lead.coord, lead.coordEpoch())
	if err != nil {
		t.Fatalf("attach: %v", err)
	}
	t.Cleanup(func() { att.Close() })

	id, err := Submit(ctx, att, "test.echo", &fabricv0.Envelope{Id: "via-attach"})
	if err != nil {
		t.Fatalf("submit through attach: %v", err)
	}
	out, err := Await[*fabricv0.Envelope](ctx, att, id)
	if err != nil {
		t.Fatalf("await through attach: %v", err)
	}
	if out.GetId() != "via-attach" {
		t.Errorf("result id = %q, want via-attach", out.GetId())
	}

	// Attach must not have taken lead's lease, and Close must not have
	// released it either — lead is still the coordinator, and its own view of
	// the task (through the one store they share) is the proof.
	st, err := Status(lead, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != StateSucceeded {
		t.Errorf("lead's own view of the task = %q, want succeeded: Attach and lead "+
			"share one store, not two", st.State)
	}
}

// internalStorePath is the package-internal twin of the external-package
// testStorePath helper: it owns the store directory and removes it with a
// retry that tolerates a draining SQLite WAL reader recreating the sidecars
// (the "TempDir RemoveAll cleanup: directory not empty" flake).
func internalStorePath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fabric-internal-store-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for i := 0; i < 200; i++ {
			err := os.RemoveAll(dir)
			if err == nil || !errors.Is(err, syscall.ENOTEMPTY) {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	return filepath.Join(dir, "fabric.db")
}
