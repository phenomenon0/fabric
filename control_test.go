package fabric_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestCallParksAGatedCapabilityWithoutRunningIt is §14 through the control
// surface, and the reason Call returns rather than waits.
//
// An agent invoking a destructive verb must get three things back: the task
// exists, it did not run, and here is the line that releases it. Any one of
// them missing is a worse outcome than no surface at all — a call that hung
// would look like a slow reboot, and a call that errored would invite a retry
// of a reboot already queued.
func TestCallParksAGatedCapabilityWithoutRunningIt(t *testing.T) {
	f, ran := openForCall(t, fabric.RiskHighWrite, fabric.SideEffectDestructive)

	res, err := fabric.Call(t.Context(), f, "system.reboot", nil, json.RawMessage(`{"id":"x"}`))
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if !res.Blocked {
		t.Fatal("a destructive capability was not gated: §14's whole point is that this one waits for a human")
	}
	if res.TaskID == "" {
		t.Fatal("blocked with no task id: the caller cannot approve what it cannot name")
	}
	if !strings.Contains(res.Approve, string(res.TaskID)) {
		t.Fatalf("Approve = %q, want the command that releases %s", res.Approve, res.TaskID)
	}
	if len(res.Reply) != 0 {
		t.Fatalf("Reply = %s on a blocked call, want nothing", res.Reply)
	}
	// The load-bearing assertion. A task sitting in `blocked` whose side
	// effect already happened is not gated at all.
	if n := ran.Load(); n != 0 {
		t.Fatalf("the handler ran %d times before anyone approved", n)
	}

	// And the gate opens: after approval the same task runs, once.
	if err := fabric.Resume(t.Context(), f, res.TaskID); err != nil {
		t.Fatalf("resume: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, err := fabric.AwaitBytes(ctx, f, res.TaskID); err != nil {
		t.Fatalf("await after approval: %v", err)
	}
	if n := ran.Load(); n != 1 {
		t.Fatalf("the handler ran %d times after one approval, want 1", n)
	}
}

// TestCallBuildsTheRequestFromTheCapabilitysOwnDescriptor is the claim that
// makes a JSON surface possible at all: nothing on the wire carries a request
// schema, only fingerprints, but the capability names its request type — so
// the proto descriptor IS the schema and no shape is written down twice.
//
// The negative half matters more than the positive one. A JSON field that does
// not exist in the request type has to be refused here, at the caller, not
// silently dropped into a zero value the worker then acts on.
func TestCallBuildsTheRequestFromTheCapabilitysOwnDescriptor(t *testing.T) {
	f, ran := openForCall(t, fabric.RiskReadOnly, fabric.SideEffectNone)

	res, err := fabric.Call(t.Context(), f, "system.reboot", nil, json.RawMessage(`{"id":"round-trip"}`))
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(res.Reply, &got); err != nil {
		t.Fatalf("reply %s is not JSON: %v", res.Reply, err)
	}
	if got["id"] != "round-trip" {
		t.Fatalf("reply = %s, want the id echoed back through the reply descriptor", res.Reply)
	}
	if n := ran.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want 1", n)
	}

	if _, err := fabric.Call(t.Context(), f, "system.reboot", nil, json.RawMessage(`{"no_such_field":1}`)); err == nil {
		t.Fatal("a field the request type does not have was accepted: it would have reached the worker as a zero value nobody asked for")
	}
}

func openForCall(t *testing.T, risk fabric.Risk, se fabric.SideEffect) (*fabric.Fabric, *atomic.Int64) {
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

	var ran atomic.Int64
	err = fabric.Provide(f, fabric.Capability{
		Name: "system.reboot", Idempotent: true, Risk: risk, SideEffect: se,
	}, func(_ context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		ran.Add(1)
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f, &ran
}
