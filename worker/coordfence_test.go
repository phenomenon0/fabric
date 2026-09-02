package worker

import (
	"context"
	"encoding/json"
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
	for _, subj := range []string{bus.SubjStart("home"), bus.SubjComplete("home")} {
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
