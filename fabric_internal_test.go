package fabric

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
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
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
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

// Two nodes providing one capability is the normal case (§15.1's mac and omen
// both serve llm.generate), and they can disagree about two things Submit reads
// off the advert. Neither disagreement may be resolved by whichever worker_id
// sorted first.
//
// Risk resolves to the strictest claim: §14's gate is what stops a side effect
// nobody wanted, and one provider saying "this is destructive" is evidence that
// the others' silence is wrong. It resolves as a verdict and not as a swapped
// capability, because a provider is only entitled to classify the danger — the
// reservation the quota is charged, the price the budget spends and the timeout
// still have to be the ones the returned provider published, and only
// request_fp is guaranteed equal between the two.
//
// request_fp does not resolve at all. A task row carries exactly one, and
// placement refuses every candidate that does not match it — so a task
// submitted against two disagreeing schemas can only ever run on whichever node
// happened to be read first, and is refused by the other forever. Saying so at
// Submit is the only answer that does not leave work eligible for nobody.
func TestOneCapabilityFromTwoDisagreeingProviders(t *testing.T) {
	f := openInternal(t, Capability{Name: "unused"}, nil)

	// Written in both worker_id orders, because the whole failure mode is a
	// merge that reads the first provider against itself: the risk verdict and
	// the schema refusal have to come out the same either way.
	for _, order := range [][2]string{{"a-node", "b-node"}, {"b-node", "a-node"}} {
		t.Run(order[0]+"-first", func(t *testing.T) {
			for _, id := range order {
				if err := f.st.DeleteWorker(id); err != nil {
					t.Fatalf("delete %s: %v", id, err)
				}
			}
			// The safe-looking one is written first in each order, and it is
			// the one whose classification must not win.
			// The two differ in price as well as in risk, because that is the
			// half of the merge that must NOT move: a provider is entitled to
			// classify the danger, not to dictate what the work reserves or
			// costs.
			plain := &fabricv0.Capability{
				Name: "fs.write", RequestFp: []byte("v1"), ReplyFp: []byte("r"),
				Cost: &fabricv0.Cost{PerCallMicro: 11},
			}
			dangerous := &fabricv0.Capability{
				Name: "fs.write", RequestFp: []byte("v1"), ReplyFp: []byte("r"),
				Risk: string(RiskDangerous),
				Cost: &fabricv0.Cost{PerCallMicro: 22},
			}
			caps := map[string]*fabricv0.Capability{order[0]: plain, order[1]: dangerous}
			for _, id := range order {
				if err := f.st.UpsertWorker(f.cfg.Now(), &fabricv0.Advert{
					WorkerId: id, Node: id, Caps: []*fabricv0.Capability{caps[id]},
				}); err != nil {
					t.Fatalf("upsert %s: %v", id, err)
				}
			}
			got, gated, err := f.capability("fs.write", nil)
			if err != nil {
				t.Fatalf("capability: %v", err)
			}
			if !gated {
				t.Errorf("gated = false with %s read first, want true: an approval gate "+
					"decided by worker_id order is not a gate", order[0])
			}
			// And the capability itself is still whichever provider was read
			// first — worker_id order, a disclosed ceiling — not the one that
			// shouted loudest. Workers() is ordered by worker_id, so that is
			// a-node in both runs; what must not happen is a-node's price being
			// replaced by b-node's because b-node called the verb dangerous.
			if want := caps["a-node"].GetCost().GetPerCallMicro(); got.GetCost().GetPerCallMicro() != want {
				t.Errorf("capability price = %d, want %d: the merge is the verdict, not the "+
					"whole advert — a provider that classifies a verb as destructive must not "+
					"thereby dictate what the queue reserves and the budget spends",
					got.GetCost().GetPerCallMicro(), want)
			}

			// Now the schemas disagree. This is the case the old merge could
			// not see: it compared the merged capability's fingerprint against
			// the one it had just merged in, which for the stricter provider is
			// the same pointer and always equal.
			dangerous.RequestFp = []byte("v2")
			if err := f.st.UpsertWorker(f.cfg.Now(), &fabricv0.Advert{
				WorkerId: order[1], Node: order[1], Caps: []*fabricv0.Capability{dangerous},
			}); err != nil {
				t.Fatalf("upsert: %v", err)
			}
			_, _, err = f.capability("fs.write", nil)
			var e *Error
			if !errorAs(err, &e) || e.Code != ErrSchemaMismatch.Code {
				t.Fatalf("capability with two request schemas = %v, want SCHEMA_MISMATCH: "+
					"one task row carries one request_fp, and the other provider would "+
					"refuse every placement of it", err)
			}
			if !strings.Contains(e.Message, "fabric.Attr") {
				t.Errorf("refusal = %q; it has to name the way out, which is constraining "+
					"the choice with an attr", e.Message)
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
