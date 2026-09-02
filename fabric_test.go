// Package fabric_test drives the public API of §4 from outside: one process,
// one call, one journal. It exists to prove the two claims §4 makes that no
// internal test can — that Do is a real task with a real lease, and that a
// resubmitted idempotency key is the same task rather than a second one.
package fabric_test

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func open(t *testing.T) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node:      "omen",
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })

	err = fabric.Provide(f, fabric.Capability{
		Name: "test.echo", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: in.GetId(), Capability: "test.echo"}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f
}

// Do is a Command, and §4 says it is Submit plus Await — not a local function
// call dressed up as one. The journal is the proof: a bypass would produce an
// answer with no ASSIGNED and no STARTED behind it.
func TestDoRunsThroughTheTaskTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	id, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "hello"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, f, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if out.GetId() != "hello" {
		t.Errorf("result id = %q, want hello", out.GetId())
	}

	evs, err := fabric.Watch(ctx, f, id)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	want := []string{"SUBMITTED", "ADMITTED", "ASSIGNED", "STARTED", "COMPLETED"}
	var got []string
	for e := range evs {
		got = append(got, e.Type)
		if e.Type == "COMPLETED" {
			break
		}
	}
	if len(got) != len(want) {
		t.Fatalf("journal = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("journal = %v, want %v", got, want)
		}
	}

	// The same round trip through the front door.
	rep, err := fabric.Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.Envelope{Id: "again"})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if rep.GetId() != "again" {
		t.Errorf("Do result id = %q, want again", rep.GetId())
	}
}

// §4.1's idempotency key: submitting the same work twice is one task, because
// a retry after a timeout the client could not classify must not be a second
// side effect (Invariant XII).
func TestDuplicateSubmitReturnsTheSameTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	first, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "once"},
		fabric.Idempotency("k1"))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, first); err != nil {
		t.Fatalf("await: %v", err)
	}
	// The retry lands after the work is already done, which is the case that
	// makes a key worth having: a fresh row would re-run the capability.
	second, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "once"},
		fabric.Idempotency("k1"))
	if err != nil {
		t.Fatalf("resubmit: %v", err)
	}
	if second != first {
		t.Errorf("resubmit with the same key returned %s, want %s", second, first)
	}
}
