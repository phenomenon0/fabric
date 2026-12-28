package sched_test

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// Close owns the coordinator goroutine's lifetime. Requiring every embedder to
// remember to cancel Start's parent first turns an ordinary shutdown into an
// unbounded wait and made lease-loss shutdown deadlock inside Fabric.renew.
func TestCoordinatorCloseStopsAnUncancelledStartContext(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	c := sched.New(sched.Config{
		Store: st, Bus: inproc.New(), Cell: "home", Interval: time.Hour,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		c.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Coordinator.Close blocked waiting for a parent context it does not own")
	}
	// Idempotent shutdown matters because Fabric.Close can race the renewal
	// goroutine that also closes a coordinator after fatal lease loss.
	c.Close()
}
