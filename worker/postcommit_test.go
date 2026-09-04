package worker

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func TestPostCommitHookRunsOnlyAfterSuccessfulCompleteAck(t *testing.T) {
	core := inproc.New()
	completeEntered := make(chan struct{})
	releaseComplete := make(chan struct{})
	hookRan := make(chan struct{}, 1)
	abortRan := make(chan struct{}, 1)
	done := make(chan error, 1)
	w := New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		MaxConcurrency: 1, Log: quietWorkerLog(), OnDone: func(_ string, err error) { done <- err },
	})
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, func(ctx context.Context, _ []byte) ([]byte, error) {
		if err := RegisterPostCommit(ctx, func() error {
			hookRan <- struct{}{}
			return nil
		}, func() { abortRan <- struct{}{} }); err != nil {
			return nil, err
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Subscribe(bus.SubjStart("home", w.ID()), "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Subscribe(bus.SubjComplete("home", w.ID()), "coordinator", func(m bus.Msg) {
		close(completeEntered)
		<-releaseComplete
		m.Reply(nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	ack := requestAssign(t, core, w, assignFor("post-commit", "test.echo", nil, nil))
	if !ack.GetAccepted() {
		t.Fatalf("Assign refused: %v", ack.GetError())
	}
	select {
	case <-completeEntered:
	case <-time.After(time.Second):
		t.Fatal("Complete did not reach coordinator")
	}
	select {
	case <-hookRan:
		t.Fatal("post-commit hook ran before Complete ACK")
	default:
	}
	close(releaseComplete)
	select {
	case <-hookRan:
	case <-time.After(time.Second):
		t.Fatal("post-commit hook did not run after Complete ACK")
	}
	select {
	case <-abortRan:
		t.Fatal("abort hook ran after successful Complete ACK")
	default:
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("OnDone: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("attempt did not finish")
	}
}

func TestLostAttemptAbortsPostCommitHookWithoutTerminalAction(t *testing.T) {
	core := inproc.New()
	completeEntered := make(chan struct{})
	releaseComplete := make(chan struct{})
	terminalRan := make(chan struct{}, 1)
	abortRan := make(chan struct{}, 1)
	done := make(chan error, 1)
	w := New(Config{
		Bus: core, Cell: "home", Node: "node", BootID: "boot", ID: "node.boot",
		MaxConcurrency: 1, Log: quietWorkerLog(), OnDone: func(_ string, err error) { done <- err },
	})
	if err := w.Register(&fabricv0.Capability{Name: "test.echo"}, func(ctx context.Context, _ []byte) ([]byte, error) {
		if err := RegisterPostCommit(ctx, func() error {
			terminalRan <- struct{}{}
			return nil
		}, func() { abortRan <- struct{}{} }); err != nil {
			return nil, err
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Subscribe(bus.SubjStart("home", w.ID()), "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Subscribe(bus.SubjComplete("home", w.ID()), "coordinator", func(m bus.Msg) {
		close(completeEntered)
		<-releaseComplete
		reply, err := proto.Marshal(&fabricv0.Error{Code: "LEASE_LOST", Retryable: true})
		if err != nil {
			t.Errorf("marshal Complete refusal: %v", err)
			return
		}
		m.Reply(reply)
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	ack := requestAssign(t, core, w, assignFor("lost-complete", "test.echo", nil, nil))
	if !ack.GetAccepted() {
		t.Fatalf("Assign refused: %v", ack.GetError())
	}
	select {
	case <-completeEntered:
	case <-time.After(time.Second):
		t.Fatal("Complete did not reach coordinator")
	}
	// The handler has returned successfully and registered its terminal action,
	// but the coordinator has not accepted Complete. Lose the fence in that
	// exact window, then return its coded refusal.
	w.abort("lost-complete", 1)
	close(releaseComplete)
	select {
	case <-abortRan:
	case <-time.After(time.Second):
		t.Fatal("lost attempt did not run abort cleanup")
	}
	select {
	case <-terminalRan:
		t.Fatal("lost attempt ran terminal post-commit action")
	default:
	}
	select {
	case err := <-done:
		if Code(err) != "LEASE_LOST" {
			t.Fatalf("OnDone error = %v, want LEASE_LOST", err)
		}
	case <-time.After(time.Second):
		t.Fatal("lost attempt did not finish")
	}
}

func TestPostCommitHookRejectsCommandContextWithCodedError(t *testing.T) {
	err := RegisterPostCommit(WithCallID(t.Context(), "command"), func() error { return nil }, nil)
	if Code(err) != "SCHEMA_MISMATCH" {
		t.Fatalf("RegisterPostCommit on Command = %v, want coded SCHEMA_MISMATCH", err)
	}
}
