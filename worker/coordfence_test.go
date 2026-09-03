package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestCoordEpochIsSeededFromKV is Invariant XV's hard case: the takeover
// happened while this worker was not running, so no message ever told it the
// epoch had moved. §13.1 rule 2 says the mark is "the highest coord_epoch seen
// in KV" for exactly this reason — a mark learned only from Assigns starts at 0
// on every process start, and a superseded leader's first Assign after a
// restart would be obeyed.
//
// It runs twice. `deaf` is a bus whose Watch delivers nothing, which is what
// the KV half of a real transport looks like for the first instants after
// Serve returns: a JetStream watcher replays the current keys on its own
// goroutine, so a worker that only subscribed would be judging Assigns with a
// mark of 0 until that replay lands. Serve reads the key synchronously for
// exactly that window, and `deaf` is the only way to hold the window open —
// inproc replays inline, so the two mechanisms are otherwise indistinguishable
// and either one alone would pass.
func TestCoordEpochIsSeededFromKV(t *testing.T) {
	t.Run("watching", func(t *testing.T) { coordFence(t, func(b *inproc.Bus) fenceBus { return b }) })
	t.Run("before the watch replays", func(t *testing.T) {
		coordFence(t, func(b *inproc.Bus) fenceBus { return deaf{b} })
	})
}

// fenceBus is what the worker needs of a transport here: §9.1's Bus plus the
// KV half Invariant XV's mark is read from.
type fenceBus interface {
	bus.Bus
	bus.KV
}

type deaf struct{ fenceBus }

func (deaf) Watch(string, func(string, []byte, bool)) (bus.Sub, error) { return noSub{}, nil }

type noSub struct{}

func (noSub) Unsubscribe() error { return nil }

func coordFence(t *testing.T, wrap func(*inproc.Bus) fenceBus) {
	b := wrap(inproc.New())
	rec, err := json.Marshal(bus.CellRecord{Owner: "standby", Epoch: 2, Until: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(t.Context(), bus.KeyCoord("home"), rec); err != nil {
		t.Fatal(err)
	}

	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	done := make(chan string, 4)
	w := New(Config{
		Bus: b, Cell: "home", ID: "omen/boot", Node: "omen", BootID: "boot",
		Total: oneCPU, MaxConcurrency: 1, Log: quiet,
		OnDone: func(task string, err error) { done <- task },
	})
	if err := w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
	}, func(_ context.Context, req []byte) ([]byte, error) { return req, nil }); err != nil {
		t.Fatal(err)
	}
	for _, subj := range []string{bus.SubjStart("home", w.ID()), bus.SubjComplete("home", w.ID())} {
		if _, err := b.Subscribe(subj, "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); w.Close() }()
	if err := w.Serve(ctx); err != nil {
		t.Fatal(err)
	}

	assign := func(task string, coordEpoch uint64) *fabricv0.AssignAck {
		t.Helper()
		raw, err := proto.Marshal(&fabricv0.Assign{
			TaskId: task, Epoch: 1, CoordEpoch: coordEpoch,
			LeaseMs: uint64(time.Hour / time.Millisecond),
			Task:    &fabricv0.Envelope{Id: task, Capability: "test.echo", Payload: []byte(task)},
			Reserve: &fabricv0.Resources{Units: oneCPU},
		})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.Request(context.Background(), bus.SubjAssign("home", w.ID()), raw, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var ack fabricv0.AssignAck
		if err := proto.Unmarshal(rb, &ack); err != nil {
			t.Fatal(err)
		}
		return &ack
	}

	// The deposed leader, still holding epoch 1, places work here. This worker
	// has never heard from either leader.
	if got := assign("t1", 1).GetError().GetCode(); got != "STALE_COORDINATOR" {
		t.Fatalf("assign from the superseded leader = %q, want STALE_COORDINATOR", got)
	}
	// The leader that actually holds coord.home is obeyed.
	if e := assign("t2", 2).GetError(); e != nil {
		t.Fatalf("assign from the current leader refused: %v", e)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the accepted assignment never ran")
	}
}

// fenceRig starts a worker on b with test.echo registered and the coordinator's
// own subjects answered, and returns a function that places one task.
func fenceRig(t *testing.T, b fenceBus) func(task, capability string, coordEpoch uint64) *fabricv0.AssignAck {
	t.Helper()
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	w := New(Config{
		Bus: b, Cell: "home", ID: "omen/boot", Node: "omen", BootID: "boot",
		Total: oneCPU, MaxConcurrency: 1, Log: quiet,
	})
	if err := w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
	}, func(_ context.Context, req []byte) ([]byte, error) { return req, nil }); err != nil {
		t.Fatal(err)
	}
	for _, subj := range []string{bus.SubjStart("home", w.ID()), bus.SubjComplete("home", w.ID())} {
		if _, err := b.Subscribe(subj, "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); w.Close() })
	if err := w.Serve(ctx); err != nil {
		t.Fatal(err)
	}
	return func(task, capability string, coordEpoch uint64) *fabricv0.AssignAck {
		t.Helper()
		raw, err := proto.Marshal(&fabricv0.Assign{
			TaskId: task, Epoch: 1, CoordEpoch: coordEpoch,
			LeaseMs: uint64(time.Hour / time.Millisecond),
			Task:    &fabricv0.Envelope{Id: task, Capability: capability, Payload: []byte(task)},
			Reserve: &fabricv0.Resources{Units: oneCPU},
		})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.Request(context.Background(), bus.SubjAssign("home", w.ID()), raw, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var ack fabricv0.AssignAck
		if err := proto.Unmarshal(rb, &ack); err != nil {
			t.Fatal(err)
		}
		return &ack
	}
}

// TestCoordEpochRisesOnARefusal: §13.1 rule 2 is "the highest coord_epoch this
// worker has *seen*", and a new leader's first contact with a node is very
// often a refusal — a capability this node dropped, or a worker already at
// max_concurrency. A mark that only rose when the task was accepted would stay
// where the deposed leader left it, and the very next Assign from that
// superseded leader would be obeyed.
func TestCoordEpochRisesOnARefusal(t *testing.T) {
	assign := fenceRig(t, inproc.New())
	if got := assign("t1", "no.such.capability", 3).GetError().GetCode(); got != "SCHEMA_MISMATCH" {
		t.Fatalf("assign for an unserved capability = %q, want SCHEMA_MISMATCH", got)
	}
	if got := assign("t2", "test.echo", 2).GetError().GetCode(); got != "STALE_COORDINATOR" {
		t.Fatalf("assign from the leader superseded by the refused one = %q, want STALE_COORDINATOR; "+
			"the mark has to rise on refusals too", got)
	}
}

// TestCoordEpochRisesFromTheWatch is the idle-worker case. A takeover that
// happens while this worker has nothing in flight is announced by exactly one
// thing: the CAS write to FABRIC_CELLS/coord.home that the new leader's Claim
// makes. If the worker did not follow that key — or if the transport's Watch
// did not report CAS writes — the mark would only move on the next message,
// and the deposed leader's next Assign would be obeyed.
func TestCoordEpochRisesFromTheWatch(t *testing.T) {
	b := inproc.New()
	key := bus.KeyCoord("home")
	rec, err := json.Marshal(bus.CellRecord{Owner: "a", Epoch: 1, Until: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	rev, err := b.Create(t.Context(), key, rec)
	if err != nil {
		t.Fatal(err)
	}

	assign := fenceRig(t, b)
	if e := assign("t1", "test.echo", 1).GetError(); e != nil {
		t.Fatalf("assign from the live leader refused: %v", e)
	}

	// The takeover, written the way cell.Claim writes it: CAS at the revision
	// the old record had.
	next, err := json.Marshal(bus.CellRecord{Owner: "b", Epoch: 2, Until: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Update(t.Context(), key, next, rev); err != nil {
		t.Fatal(err)
	}

	if got := assign("t2", "test.echo", 1).GetError().GetCode(); got != "STALE_COORDINATOR" {
		t.Fatalf("assign from the deposed leader = %q, want STALE_COORDINATOR; the worker never "+
			"saw the takeover written to coord.home", got)
	}
}

// blindKV and unwatchable are the two ways a transport that HAS a KV can fail
// to answer for it: the read fails, or the watch cannot be established.
type blindKV struct{ fenceBus }

func (blindKV) Get(context.Context, string) (bus.Entry, error) {
	return bus.Entry{}, errors.New("nats: no responders available for request")
}

type unwatchable struct{ fenceBus }

func (unwatchable) Watch(string, func(string, []byte, bool)) (bus.Sub, error) {
	return nil, errors.New("nats: jetstream not enabled")
}

// TestServeRefusesToComeUpWithoutTheCoordEpoch: a failing KV is not an absent
// one. Coming up anyway leaves Invariant XV's high-water mark at 0 — and a
// worker at 0 obeys the first Assign any coordinator sends it, including one
// that was superseded hours ago, with a log line as the only trace. Refusing to
// start is loud: the supervisor restarts, and a worker that never joins is a
// visible outage rather than a silent fence failure.
func TestServeRefusesToComeUpWithoutTheCoordEpoch(t *testing.T) {
	for _, c := range []struct {
		name string
		wrap func(*inproc.Bus) fenceBus
	}{
		{"the coordinator key cannot be read", func(b *inproc.Bus) fenceBus { return blindKV{b} }},
		{"the bucket cannot be watched", func(b *inproc.Bus) fenceBus { return unwatchable{b} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := New(Config{
				Bus: c.wrap(inproc.New()), Cell: "home", ID: "omen/boot", Node: "omen", BootID: "boot",
				Total: oneCPU, MaxConcurrency: 1,
				Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
			})
			t.Cleanup(func() { w.Close() })
			if err := w.Serve(t.Context()); err == nil {
				t.Fatalf("Serve came up with coord_epoch %d and no way to learn better", w.coordEpoch.Load())
			}
		})
	}
}
