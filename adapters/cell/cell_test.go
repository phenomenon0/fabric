package cell

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// openCell is the setup every test here needs: a real led cell with its own
// store, on a bus the caller keeps a handle to (the bridge's worker.New has
// to share that exact bus — see Register's use of cfg.Bus). Not
// fabric.Attach — that exists to route around a process leading and
// Submitting into the SAME cell (fabric.go's Attach doc), which a test
// process never does to either cell here.
func openCell(t *testing.T, ctx context.Context, node, cellName string) (*fabric.Fabric, bus.Bus) {
	t.Helper()
	dir := t.TempDir()
	b := inproc.New()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: node, Cell: cellName, Bus: b,
		Store: filepath.Join(dir, "fabric.db"), Objects: filepath.Join(dir, "objects"),
		Resources: fabric.Resources{"cpu_milli": 4000}, Log: quietLog(),
	})
	if err != nil {
		t.Fatalf("open %s: %v", cellName, err)
	}
	t.Cleanup(func() { f.Close() })
	return f, b
}

// TestASubmitOnTheParentCellIsServedByTheChildCellsRealWorker is §13.2's whole
// point: a task submitted into the parent, naming a capability only the CHILD
// actually serves, has to reach the child's real handler and the child's
// answer has to come back out through the parent's own Await — not because
// the bridge itself implements echo.child, but because Register wired the
// parent's advert to route there and the relay handler actually forwarded the
// bytes. If the (name, attrs) fold, the RegisterAll wiring, or the
// SubmitRaw/AwaitBytes relay broke, this task would sit NO_WORKER or time out
// instead of coming back with the child's answer.
func TestASubmitOnTheParentCellIsServedByTheChildCellsRealWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	parent, parentBus := openCell(t, ctx, "omen", "parent")
	child, _ := openCell(t, ctx, "leaf", "child")

	if err := fabric.Provide(child, fabric.Capability{
		Name: "echo.child", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
		Risk: fabric.RiskReadOnly, SideEffect: fabric.SideEffectNone,
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: "child-served-" + in.GetId()}, nil
	}); err != nil {
		t.Fatalf("provide on child: %v", err)
	}

	w, err := Register(ctx, Config{
		Parent: "parent", Cell: "child", Node: "bridge",
		Bus: parentBus, Child: child,
		Resources: fabric.Resources{"cpu_milli": 4000}, MaxConcurrency: 4, Log: quietLog(),
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { w.Close() })

	id, err := fabric.Submit(ctx, parent, "echo.child", &fabricv0.Envelope{Id: "req-1"})
	if err != nil {
		t.Fatalf("submit on parent: %v", err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, parent, id)
	if err != nil {
		t.Fatalf("await on parent: %v", err)
	}
	if want := "child-served-req-1"; out.GetId() != want {
		t.Errorf("result id = %q, want %q (proves the child's handler ran, not the parent's)", out.GetId(), want)
	}
}

// TestAGatedChildCapabilityIsNeverAdvertisedToTheParent is D5 + §14's failure
// mode named in the package doc: federating a capability that already needs
// human approval produces a DOUBLE gate, since the parent's task was already
// approved once to reach the bridge and would block a second time inside the
// child for no resolvable reason. If recompute stopped filtering on
// worker.NeedsApproval, this capability would show up in the parent's own
// advert and this test would catch it there, before anyone ever submits
// against it.
func TestAGatedChildCapabilityIsNeverAdvertisedToTheParent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	parent, parentBus := openCell(t, ctx, "omen", "parent2")
	child, _ := openCell(t, ctx, "leaf", "child2")

	if err := fabric.Provide(child, fabric.Capability{
		Name: "device.reboot", Idempotent: false, Requires: fabric.Resources{"cpu_milli": 1000},
		Risk: fabric.RiskDangerous, SideEffect: fabric.SideEffectDestructive,
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	}); err != nil {
		t.Fatalf("provide on child: %v", err)
	}

	w, err := Register(ctx, Config{
		Parent: "parent2", Cell: "child2", Node: "bridge",
		Bus: parentBus, Child: child,
		Resources: fabric.Resources{"cpu_milli": 4000}, MaxConcurrency: 4, Log: quietLog(),
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { w.Close() })

	workers, err := parent.Workers()
	if err != nil {
		t.Fatalf("parent.Workers: %v", err)
	}
	for _, wk := range workers {
		for _, c := range wk.Advert.GetCaps() {
			if c.GetName() == "device.reboot" {
				t.Fatalf("device.reboot is advertised on the parent (attrs=%v); a gated child capability must never surface upward", c.GetAttrs())
			}
		}
	}
}
