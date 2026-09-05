package fabric_test

// FNDW4-05: fabric.Await distinguishes a dependency park from a human gate
// through the canonical store.ParseDependencyBlockReason (the single constant
// the durable writer and the worker's Block hint share), not raw prefix text.
// A block whose reason is not a dependency park — any human-gate wording, even
// one sharing the "dependency"-ish spelling — returns the distinct BLOCKED
// error; only the canonical "dependency:<child>" park keeps Await waiting.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/store"
)

func openBlockKindFabric(t *testing.T, ctx context.Context) (*fabric.Fabric, *store.Store) {
	t.Helper()
	db := filepath.Join(t.TempDir(), "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "node-a", Store: db, Resources: fabric.Resources{"cpu_milli": 4000},
		Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	s, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return f, s
}

// blockedTask inserts a task row, leases it and blocks it with the given
// reason, exactly as a worker's fenced Block lands.
func blockedTask(t *testing.T, s *store.Store, now time.Time, reason, key string) fabric.TaskID {
	t.Helper()
	id, _, err := s.Submit(now, store.Submission{
		Queue: "batch", Capability: "x", Request: []byte(key), Requires: map[string]int64{"cpu_milli": 1},
		RequestFP: []byte("fp"), Idempotent: true, IdempotencyKey: "kind-" + key,
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := s.Admit(now, string(id)); err != nil || !moved {
		t.Fatalf("admit %s = %v, %v", id, moved, err)
	}
	epoch, err := s.Lease(now, string(id), "w.boot", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Block(now, string(id), epoch, "w.boot", reason); err != nil {
		t.Fatalf("block %s: %v", id, err)
	}
	return fabric.TaskID(id)
}

// TestAwaitBlockKindDistinguishesHumanGateFromDependencyPark: a block with a
// non-dependency reason returns BLOCKED even if the wording resembles a
// dependency; only the canonical dependency:<child> park is a continuation
// that Await keeps waiting through.
func TestAwaitBlockKindDistinguishesHumanGateFromDependencyPark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	now := time.Now()
	f, s := openBlockKindFabric(t, ctx)

	// Human gate, human wording: Await answers BLOCKED immediately, with the
	// reason intact for the caller to re-poll against.
	human := blockedTask(t, s, now, "human:operator approval required", "human")
	if _, err := fabric.AwaitBytes(ctx, f, human); err != nil {
		var ferr *fabric.Error
		if !errors.As(err, &ferr) || ferr.Code != "BLOCKED" {
			t.Fatalf("Await on a human block = %v, want BLOCKED", err)
		}
		if ferr.Message == "" {
			t.Fatal("BLOCKED error carried no reason text")
		}
	} else {
		t.Fatal("Await on a human block returned success")
	}

	// A dependency-LIKE prefix that is not the canonical format is still a
	// human gate as far as Await is concerned: the branch is on the shared
	// parser, not on spelling.
	humanish := blockedTask(t, s, now, "dependency-review:audit", "humanish")
	if _, err := fabric.AwaitBytes(ctx, f, humanish); err != nil {
		var ferr *fabric.Error
		if !errors.As(err, &ferr) || ferr.Code != "BLOCKED" {
			t.Fatalf("Await on a lookalike block = %v, want BLOCKED (parser, not prefix)", err)
		}
	} else {
		t.Fatal("Await on a lookalike block returned success")
	}

	// The canonical dependency park: Await must NOT return BLOCKED — it keeps
	// waiting for the child's terminal event. The bounded context is the
	// deadlock bound; the assertion is that the park is not reported as a
	// terminal/human error.
	parked := blockedTask(t, s, now, store.DependencyBlockReason("child-7"), "parked")
	short, done := context.WithTimeout(context.Background(), 300*time.Millisecond)
	_, aerr := fabric.AwaitBytes(short, f, parked)
	done()
	if aerr == nil {
		t.Fatal("Await on a dependency park returned success while the child never ran")
	}
	var ferr *fabric.Error
	if errors.As(aerr, &ferr) && ferr.Code == "BLOCKED" {
		t.Fatalf("Await on a dependency park returned BLOCKED (%v); it must keep waiting", aerr)
	}
}
