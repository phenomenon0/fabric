package fabric_test

// Journey-7A hard source-node pin, root surface: fabric.Node(name) is a hard
// locality fence distinct from the fabric.Scope preference. The pin rides the
// durable submission (encoded in the row's scope column so placement and the
// worker both see it), the two options are mutually exclusive, and a task
// pinned to a node this cell does not run never executes on remote capacity.

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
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

// TestNodePinRidesTheDurableScopeAndIsDistinctFromScope: fabric.Node is
// encoded into the durable submission as "required-node:<node>" (the one
// per-task string placement and the worker both read), fabric.Scope stays the
// verbatim preference it always was, and the two are mutually exclusive.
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
	if got := mustTask(t, s, string(pinned)).Scope; got != "required-node:node-a" {
		t.Fatalf("pinned row scope = %q, want required-node:node-a", got)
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
}

// TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity: pinned to this
// cell's node the job completes; pinned to a node nobody runs, the job waits
// in the queue while identical remote capacity sits idle — CT14's
// remote-capacity-locality rejection, end to end.
func TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, s := openNodePinFabric(t, ctx)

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

	// Same capability, same capacity, but pinned to a node this cell does not
	// run: it must never execute on node-a's worker. The bounded wait is the
	// assertion: an unpinned job of the same shape completed above in
	// milliseconds, so a full second of waiting with no result is the job being
	// held on its pin rather than a slow placement.
	remote, err := fabric.Submit(ctx, f, "x.echo", &fabricv0.Envelope{Id: "remote"},
		fabric.Node("node-x"))
	if err != nil {
		t.Fatal(err)
	}
	short, done := context.WithTimeout(context.Background(), time.Second)
	_, aerr := fabric.Await[*fabricv0.Envelope](short, f, remote)
	done()
	if aerr == nil {
		t.Fatal("a job pinned to an absent required node completed on remote capacity")
	}
	st, err := fabric.Status(f, remote)
	if err != nil {
		t.Fatal(err)
	}
	if st.State == "succeeded" || st.State == "running" || st.State == "leased" {
		t.Fatalf("pinned-to-absent job state = %q, want it waiting (never remote)", st.State)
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
