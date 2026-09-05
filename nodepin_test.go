package fabric_test

// Journey-7A hard source-node pin, root surface: fabric.Node(name) is a hard
// locality fence distinct from the fabric.Scope preference. The pin rides the
// durable submission (encoded in the row's scope column so placement and the
// worker both see it), the "required-node:" prefix is a reserved namespace
// only the validated Node path may write (FNDW5-01/-02), and a task pinned to
// a node this cell does not run never executes on remote capacity.

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

func openNodePinFabric(t *testing.T, ctx context.Context) (*fabric.Fabric, *store.Store) {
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
	err = fabric.Provide[*fabricv0.Envelope, *fabricv0.Envelope](f, fabric.Capability{
		Name: "x.echo", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(_ context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: "echo:" + in.GetId()}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

// openCountingEchoFabric counts handler entries so a test can prove a job never
// ran anywhere: only the pinned-to-present job may increment the counter.
func openCountingEchoFabric(t *testing.T, ctx context.Context) (*fabric.Fabric, *store.Store, *atomic.Int32) {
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
	var ran atomic.Int32
	err = fabric.Provide[*fabricv0.Envelope, *fabricv0.Envelope](f, fabric.Capability{
		Name: "x.echo", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(_ context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		ran.Add(1)
		return &fabricv0.Envelope{Id: "echo:" + in.GetId()}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return f, s, &ran
}

// TestNodePinRidesTheDurableScopeAndIsDistinctFromScope: fabric.Node is
// encoded into the durable submission as worker.RequiredNodeScopePrefix +
// node (the one per-task string placement and the worker both read),
// fabric.Scope stays the verbatim preference it always was, and the two are
// mutually exclusive.
func TestNodePinRidesTheDurableScopeAndIsDistinctFromScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, s := openNodePinFabric(t, ctx)

	submit := func(opts ...fabric.TaskOption) (fabric.TaskID, error) {
		return fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "hello"}, opts...)
	}

	pinned, err := submit(fabric.Node("node-a"))
	if err != nil {
		t.Fatalf("pinned submit: %v", err)
	}
	want := worker.RequiredNodeScopePrefix + "node-a"
	if got := mustTask(t, s, string(pinned)).Scope; got != want {
		t.Fatalf("pinned row scope = %q, want %q (writer and parsers share the prefix)", got, want)
	}

	pref, err := submit(fabric.Scope("node-a/session-7"))
	if err != nil {
		t.Fatalf("scope submit: %v", err)
	}
	if got := mustTask(t, s, string(pref)).Scope; got != "node-a/session-7" {
		t.Fatalf("preference row scope = %q, want the verbatim scope", got)
	}

	// Mutually exclusive: a job cannot be both hard-pinned and preference-
	// scoped; the syntax of the node name is part of the contract.
	if _, err := submit(fabric.Node("node-a"), fabric.Scope("elsewhere")); err == nil {
		t.Fatal("RequiredNode and Scope together were accepted")
	}
	if _, err := submit(fabric.Node("bad>node")); err == nil {
		t.Fatal("an invalid required-node token was accepted")
	}
	if _, err := submit(fabric.Node("")); err == nil {
		t.Fatal("fabric.Node with an empty name was accepted (an intended pin must not silently demote to any-compatible)")
	}
}

// TestReservedPinPrefixRejectedInScope (FNDW5-01): the "required-node:" prefix
// is reserved for the validated fabric.Node path. Any Scope that carries it —
// a preference typo that would otherwise become a hard pin, or an empty/inert
// shape that would otherwise silently drop the fence — fails closed at submit.
func TestReservedPinPrefixRejectedInScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, _ := openNodePinFabric(t, ctx)

	for _, scope := range []string{
		worker.RequiredNodeScopePrefix + "node-x", // preference typo → would pin
		worker.RequiredNodeScopePrefix,            // empty node → would demote to inert
		worker.RequiredNodeScopePrefix + "",       // same, explicit
		worker.RequiredNodeScopePrefix + " ",      // blank node
		worker.RequiredNodeScopePrefix + "bad>node",
	} {
		if _, err := fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "x"},
			fabric.Scope(scope)); err == nil {
			t.Fatalf("Scope %q used the reserved pin prefix and was accepted", scope)
		}
	}
	// A scope that merely CONTAINS the prefix later is not reserved: only a
	// value STARTING with the prefix collides with the pin namespace.
	if _, err := fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "x"},
		fabric.Scope("tenant/required-node:decorative")); err != nil {
		t.Fatalf("a non-prefixed scope containing the words was rejected: %v", err)
	}
}

// TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity: pinned to this
// cell's node the job completes; pinned to a node nobody runs, the job waits
// in the queue while identical remote capacity sits idle — CT14's
// remote-capacity-locality rejection, end to end. No wall clock is asserted:
// the load-bearing proof is that after the local pinned job has fully
// completed (which deterministically required coordinator cycles that also saw
// the remote job), the remote job has still never executed anywhere and holds
// no lease.
func TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, s, ran := openCountingEchoFabric(t, ctx)

	// Submit the pinned-to-absent job FIRST so that any (broken) placement
	// would reach it before or alongside the local one.
	remote, err := fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "remote"},
		fabric.Node("node-x"))
	if err != nil {
		t.Fatal(err)
	}

	local, err := fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "local"},
		fabric.Node("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, f, local)
	if err != nil {
		t.Fatalf("job pinned to the present required node did not run: %v", err)
	}
	if out.GetId() != "echo:local" {
		t.Fatalf("result = %q, want echo:local", out.GetId())
	}

	// Local completion is the sync point: the coordinator ran cycles that saw
	// the remote job too (it was submitted first, same queue, same capacity).
	// If the pin were broken the remote job would have executed — the counter
	// proves it never did, and the row state proves it is still waiting
	// unleased rather than merely not-yet-scheduled.
	if n := ran.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want exactly 1: the pinned-to-absent job must never execute on remote capacity", n)
	}
	st, err := fabric.Status(f, remote)
	if err != nil {
		t.Fatal(err)
	}
	switch st.State {
	case "pending", "eligible":
	default:
		t.Fatalf("pinned-to-absent job state = %q, want it waiting (pending/eligible, never remote)", st.State)
	}
	if got := mustTask(t, s, string(remote)).LeaseNode; got != "" {
		t.Fatalf("pinned-to-absent job was leased to node %q", got)
	}
}

func mustTask(t *testing.T, s *store.Store, id string) *store.Task {
	t.Helper()
	task, err := s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return task
}
