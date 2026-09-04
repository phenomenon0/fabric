package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// lifecycleBus exposes deterministic subscription failure and pause points.
// Embedding bus.Bus deliberately hides the optional KV interface, keeping
// these tests focused on subscription lifecycle rather than coordinator KV.
type lifecycleBus struct {
	bus.Bus

	mu           sync.Mutex
	failSubject  string
	blockSubject string
	entered      chan struct{}
	release      chan struct{}
	enteredOnce  sync.Once
}

func (b *lifecycleBus) Subscribe(subject, queue string, h func(bus.Msg)) (bus.Sub, error) {
	b.mu.Lock()
	fail := subject == b.failSubject
	block := subject == b.blockSubject
	entered, release := b.entered, b.release
	b.mu.Unlock()
	if fail {
		return nil, errors.New("injected subscribe failure")
	}
	sub, err := b.Bus.Subscribe(subject, queue, h)
	if err != nil {
		return nil, err
	}
	// Pause after the underlying bus has installed the subscription. This is
	// the exact old ghost-subscription window: Close could snapshot before the
	// caller appended the new subscription to Worker.subs.
	if block {
		b.enteredOnce.Do(func() { close(entered) })
		<-release
	}
	return sub, nil
}

func (b *lifecycleBus) setFailure(subject string) {
	b.mu.Lock()
	b.failSubject = subject
	b.mu.Unlock()
}

func (b *lifecycleBus) setBlock(subject string) (<-chan struct{}, chan<- struct{}) {
	b.mu.Lock()
	b.blockSubject = subject
	b.entered = make(chan struct{})
	b.release = make(chan struct{})
	b.enteredOnce = sync.Once{}
	entered, release := b.entered, b.release
	b.mu.Unlock()
	return entered, release
}

func newLifecycleWorker(b bus.Bus) *Worker {
	return New(Config{
		Bus: b, Cell: "home", ID: "node.boot", Node: "node", BootID: "boot",
		Interval: 0, MaxConcurrency: 1,
		Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
			Level: slog.LevelError,
		})),
	})
}

func testCapability(name string) *fabricv0.Capability {
	return &fabricv0.Capability{Name: name}
}

func noOpHandler(context.Context, []byte) ([]byte, error) { return nil, nil }

func TestServeAllowsOnlyOneConcurrentStart(t *testing.T) {
	w := newLifecycleWorker(&lifecycleBus{Bus: inproc.New()})
	t.Cleanup(func() { _ = w.Close() })

	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			results <- w.Serve(t.Context())
		}()
	}
	close(start)

	var successes, duplicates int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			successes++
		case errors.Is(err, ErrAlreadyServing):
			duplicates++
		default:
			t.Fatalf("Serve returned unexpected error: %v", err)
		}
	}
	if successes != 1 || duplicates != 1 {
		t.Fatalf("Serve results: successes=%d duplicates=%d, want 1 and 1", successes, duplicates)
	}
	if err := w.Serve(t.Context()); !errors.Is(err, ErrAlreadyServing) {
		t.Fatalf("Serve after successful Serve = %v, want ErrAlreadyServing", err)
	}
}

func TestServeAfterCloseInstallsNothing(t *testing.T) {
	core := inproc.New()
	w := newLifecycleWorker(&lifecycleBus{Bus: core})
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Serve(t.Context()); !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("Serve after Close = %v, want ErrWorkerClosed", err)
	}
	assertNoResponder(t, core, bus.SubjAssign("home", w.ID()))
}

func TestServeRacingCloseRollsBackStagedSubscriptions(t *testing.T) {
	core := inproc.New()
	b := &lifecycleBus{Bus: core}
	w := newLifecycleWorker(b)
	entered, release := b.setBlock(bus.SubjAssign("home", w.ID()))
	served := make(chan error, 1)
	go func() { served <- w.Serve(t.Context()) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Serve did not reach blocked Subscribe")
	}

	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	waitForClosing(t, w)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before staged Serve rolled back: %v", err)
	default:
	}
	close(release)

	if err := <-served; !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("Serve racing Close = %v, want ErrWorkerClosed", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertNoResponder(t, core, bus.SubjAssign("home", w.ID()))
	assertNoResponder(t, core, bus.SubjCancel("home", w.ID()))
}

func TestFailedServeRollsBackEverySubscriptionAndCanRetry(t *testing.T) {
	core := inproc.New()
	b := &lifecycleBus{Bus: core}
	w := newLifecycleWorker(b)
	if err := w.Register(testCapability("test.lifecycle"), noOpHandler); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Fail the second half of the command pair, after Assign, Cancel and the
	// global command subscription have all been installed.
	b.setFailure(bus.SubjCmdAt("home", "node", "test.lifecycle"))
	if err := w.Serve(t.Context()); err == nil {
		t.Fatal("Serve unexpectedly succeeded")
	}
	assertNoResponder(t, core, bus.SubjAssign("home", w.ID()))
	assertNoResponder(t, core, bus.SubjCancel("home", w.ID()))
	assertNoResponder(t, core, bus.SubjCmd("home", "test.lifecycle"))

	// A failed transaction does not poison the worker; retry can commit a
	// complete subscription set.
	b.setFailure("")
	if err := w.Serve(t.Context()); err != nil {
		t.Fatalf("Serve retry: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRegisterRacingCloseCannotLeaveGhostSubscription(t *testing.T) {
	core := inproc.New()
	b := &lifecycleBus{Bus: core}
	w := newLifecycleWorker(b)
	if err := w.Serve(t.Context()); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	name := "test.late"
	entered, release := b.setBlock(bus.SubjCmd("home", name))
	registered := make(chan error, 1)
	go func() {
		registered <- w.Register(testCapability(name), noOpHandler)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Register did not reach blocked Subscribe")
	}

	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	waitForClosing(t, w)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before the in-progress bind rolled back: %v", err)
	default:
	}
	close(release)

	if err := <-registered; !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("Register racing Close = %v, want ErrWorkerClosed", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertNoResponder(t, core, bus.SubjCmd("home", name))
	assertNoResponder(t, core, bus.SubjCmdAt("home", "node", name))
}

func waitForClosing(t *testing.T, w *Worker) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		w.lifeMu.Lock()
		closing := w.closing
		w.lifeMu.Unlock()
		if closing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not enter the closing state")
		}
		runtime.Gosched()
	}
}

func assertNoResponder(t *testing.T, b bus.Bus, subject string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := b.Request(ctx, subject, nil, 50*time.Millisecond)
	if !errors.Is(err, bus.ErrNoResponders) {
		t.Fatalf("Request(%q) = %v, want ErrNoResponders", subject, err)
	}
}
