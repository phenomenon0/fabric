package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func TestServeValidatesBusAndCanonicalIdentityBeforeSideEffects(t *testing.T) {
	core := inproc.New()
	base := Config{Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot", MaxConcurrency: 1}
	var typedNil *inproc.Bus
	tests := []struct {
		name string
		edit func(*Config)
	}{
		{"nil bus", func(c *Config) { c.Bus = nil }},
		{"typed nil bus", func(c *Config) { c.Bus = typedNil }},
		{"unsafe cell", func(c *Config) { c.Cell = "other *" }},
		{"unsafe node", func(c *Config) { c.Node = "node>"; c.ID = "node>.boot" }},
		{"unsafe boot id", func(c *Config) { c.BootID = "bad boot"; c.ID = "node.bad boot" }},
		{"unsafe worker id", func(c *Config) { c.ID = "node.*" }},
		{"noncanonical worker id", func(c *Config) { c.ID = "node/boot" }},
		{"zero concurrency", func(c *Config) { c.MaxConcurrency = 0 }},
		{"renew batch overflow", func(c *Config) { c.MaxConcurrency = 4097 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.edit(&cfg)
			w := New(cfg)
			if w.cfgErr == nil {
				t.Fatal("New did not retain a configuration error")
			}
			if err := w.Serve(t.Context()); err == nil {
				t.Fatal("Serve accepted invalid configuration")
			}
			w.lifeMu.Lock()
			nsubs, starting, serving := len(w.subs), w.starting, w.serving
			w.lifeMu.Unlock()
			if nsubs != 0 || starting || serving {
				t.Fatalf("invalid Serve changed lifecycle: subs=%d starting=%v serving=%v", nsubs, starting, serving)
			}
		})
	}
}

func TestRegisterRejectsNilHandlersWithoutReplacingLiveCapability(t *testing.T) {
	w := New(Config{Bus: inproc.New(), Cell: "home", Node: "node", BootID: "boot", ID: "node.boot", MaxConcurrency: 1})
	original := &fabricv0.Capability{Name: "test.echo", Attrs: map[string]string{"version": "one"}}
	if err := w.Register(original, noOpHandler); err != nil {
		t.Fatalf("Register original: %v", err)
	}
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, nil); err == nil {
		t.Fatal("Register accepted a nil handler")
	}
	if err := w.RegisterAll("test.echo", []*fabricv0.Capability{{Name: "test.echo"}}, nil); err == nil {
		t.Fatal("RegisterAll accepted a nil handler")
	}
	got := w.Advert().GetCaps()
	if len(got) != 1 || got[0].GetAttrs()["version"] != "one" {
		t.Fatalf("nil-handler registration replaced live capability: %v", got)
	}
}

func TestAssignMatchesExactCurrentInstanceAndCoversItsRequires(t *testing.T) {
	core := inproc.New()
	done := make(chan struct{}, 2)
	placed := make(chan map[string]string, 1)
	w := New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		Total: map[string]int64{"vram_bytes": 64}, MaxConcurrency: 2,
		Log: quietWorkerLog(), OnDone: func(string, error) { done <- struct{}{} },
	})
	small := &fabricv0.Capability{
		Name: "llm.generate", Attrs: map[string]string{"model": "small"},
		Requires: &fabricv0.Resources{Units: map[string]int64{"vram_bytes": 4}},
	}
	big := &fabricv0.Capability{
		Name: "llm.generate", Attrs: map[string]string{"model": "big"},
		Requires: &fabricv0.Resources{Units: map[string]int64{"vram_bytes": 20}},
	}
	// Put the small instance first: the old name-only lookup always selected it
	// even when Assign.cap_attrs named big.
	if err := w.RegisterAll("llm.generate", []*fabricv0.Capability{small, big}, func(ctx context.Context, _ []byte) ([]byte, error) {
		placed <- Placed(ctx)
		return nil, nil
	}); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	installTaskReplies(t, core, w.ID())
	if err := w.Serve(t.Context()); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	under := requestAssign(t, core, w, assignFor("under", "llm.generate", map[string]string{"model": "big"}, map[string]int64{"vram_bytes": 4}))
	if under.GetAccepted() || under.GetError().GetCode() != "SCHEMA_MISMATCH" || !strings.Contains(under.GetReason(), "reserve") {
		t.Fatalf("under-reserved big instance accepted or misclassified: %+v", under)
	}
	select {
	case attrs := <-placed:
		t.Fatalf("under-reserved Assign invoked handler with attrs %v", attrs)
	default:
	}

	ack := requestAssign(t, core, w, assignFor("right", "llm.generate", map[string]string{"model": "big"}, map[string]int64{"vram_bytes": 20}))
	if !ack.GetAccepted() {
		t.Fatalf("exact big instance refused: %v", ack.GetError())
	}
	select {
	case attrs := <-placed:
		if !sameAttrs(attrs, map[string]string{"model": "big"}) {
			t.Fatalf("handler placed attrs = %v, want big", attrs)
		}
	case <-time.After(time.Second):
		t.Fatal("accepted handler did not run")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("accepted handler did not finish")
	}

	// Removing an instance invalidates an Assign made from the previous advert;
	// another same-name instance must not stand in for it.
	if err := w.RegisterAll("llm.generate", []*fabricv0.Capability{big}, noOpHandler); err != nil {
		t.Fatalf("re-register: %v", err)
	}
	stale := requestAssign(t, core, w, assignFor("stale", "llm.generate", map[string]string{"model": "small"}, map[string]int64{"vram_bytes": 20}))
	if stale.GetAccepted() || stale.GetError().GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("removed instance Assign accepted: %+v", stale)
	}

	// The attrs can stay stable while the provider contract changes. An Assign
	// created from the previous advert must be checked against the replacement,
	// not merely accepted because the name and instance attrs still exist.
	changed := proto.Clone(big).(*fabricv0.Capability)
	changed.TimeoutMs = 50
	if err := w.RegisterAll("llm.generate", []*fabricv0.Capability{changed}, noOpHandler); err != nil {
		t.Fatalf("re-register changed contract: %v", err)
	}
	oldContract := requestAssign(t, core, w, assignFor("old-contract", "llm.generate", map[string]string{"model": "big"}, map[string]int64{"vram_bytes": 20}))
	if oldContract.GetAccepted() || oldContract.GetError().GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("old contract Assign accepted after re-registration: %+v", oldContract)
	}
}

func TestAttemptCancellationInterruptsStartAndNeverInvokesHandler(t *testing.T) {
	core := inproc.New()
	startEntered := make(chan struct{})
	if _, err := core.Subscribe(bus.SubjStart("home", "node.boot"), "coordinator", func(bus.Msg) {
		close(startEntered)
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	called := make(chan struct{}, 1)
	w := New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		MaxConcurrency: 1, Log: quietWorkerLog(), OnDone: func(_ string, err error) { done <- err },
	})
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, func(context.Context, []byte) ([]byte, error) {
		called <- struct{}{}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	ack := requestAssign(t, core, w, assignFor("cancel-start", "test.echo", nil, nil))
	if !ack.GetAccepted() {
		t.Fatalf("Assign refused: %v", ack.GetError())
	}
	select {
	case <-startEntered:
	case <-time.After(time.Second):
		t.Fatal("START request did not begin")
	}
	w.abort("cancel-start", 1)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("attempt context did not interrupt START")
	}
	select {
	case <-called:
		t.Fatal("handler ran after authority was cancelled during START")
	default:
	}
}

func TestAuthorityIsRecheckedAfterSuccessfulStart(t *testing.T) {
	core := inproc.New()
	done := make(chan error, 1)
	called := make(chan struct{}, 1)
	w := New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		MaxConcurrency: 1, Log: quietWorkerLog(), OnDone: func(_ string, err error) { done <- err },
	})
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, func(context.Context, []byte) ([]byte, error) {
		called <- struct{}{}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Subscribe(bus.SubjStart("home", w.ID()), "coordinator", func(m bus.Msg) {
		// Withdraw authority but leave the attempt context live, then return a
		// successful START. Only the handler-edge holds check catches this.
		w.drop("lost-after-start", 1)
		m.Reply(nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	ack := requestAssign(t, core, w, assignFor("lost-after-start", "test.echo", nil, nil))
	if !ack.GetAccepted() {
		t.Fatalf("Assign refused: %v", ack.GetError())
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("attempt did not finish after losing authority")
	}
	select {
	case <-called:
		t.Fatal("handler ran after START returned without authority")
	default:
	}
}

func TestOnDoneMayCloseWorkerSynchronously(t *testing.T) {
	core := inproc.New()
	closed := make(chan error, 1)
	var w *Worker
	w = New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		MaxConcurrency: 1, Log: quietWorkerLog(),
		OnDone: func(string, error) { closed <- w.Close() },
	})
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, noOpHandler); err != nil {
		t.Fatal(err)
	}
	installTaskReplies(t, core, w.ID())
	if err := w.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	ack := requestAssign(t, core, w, assignFor("done-close", "test.echo", nil, nil))
	if !ack.GetAccepted() {
		t.Fatalf("Assign refused: %v", ack.GetError())
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("OnDone Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("OnDone -> Close deadlocked")
	}
}

func assignFor(task, capability string, attrs map[string]string, reserve map[string]int64) *fabricv0.Assign {
	return &fabricv0.Assign{
		TaskId: task, Epoch: 1, LeaseMs: uint64(time.Minute / time.Millisecond),
		Task:     &fabricv0.Envelope{Id: task, Kind: fabricv0.Kind_TASK, Capability: capability},
		CapAttrs: attrs, Reserve: &fabricv0.Resources{Units: reserve},
	}
}

func requestAssign(t *testing.T, b bus.Bus, w *Worker, a *fabricv0.Assign) *fabricv0.AssignAck {
	t.Helper()
	body, err := proto.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := b.Request(t.Context(), bus.SubjAssign("home", w.ID()), body, time.Second)
	if err != nil {
		t.Fatalf("Assign request: %v", err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(reply, &ack); err != nil {
		t.Fatal(err)
	}
	return &ack
}

func installTaskReplies(t *testing.T, b bus.Bus, workerID string) {
	t.Helper()
	for _, subject := range []string{bus.SubjStart("home", workerID), bus.SubjComplete("home", workerID)} {
		if _, err := b.Subscribe(subject, "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
			t.Fatal(err)
		}
	}
}

func quietWorkerLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func TestConfigErrorIsStable(t *testing.T) {
	w := New(Config{})
	err1 := w.Serve(t.Context())
	err2 := w.Serve(t.Context())
	if err1 == nil || err2 == nil || !errors.Is(err1, err2) && err1.Error() != err2.Error() {
		t.Fatalf("invalid config errors are not stable: %v / %v", err1, err2)
	}
}
