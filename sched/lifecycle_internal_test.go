package sched

import (
	"errors"
	"testing"
	"time"
)

// A callback can hand its closure to the coordinator at the exact moment the
// run loop is cancelled. If shutdown wins before invoking that closure, serial
// must observe stopped instead of waiting forever for a result nobody can
// produce.
func TestSerialReturnsWhenShutdownWinsAfterEnqueue(t *testing.T) {
	c := &Coordinator{
		inbound: make(chan func()),
		stopped: make(chan struct{}),
	}
	received := make(chan struct{})
	go func() {
		<-c.inbound
		close(received)
		close(c.stopped)
	}()

	done := make(chan error, 1)
	go func() { done <- c.serial(func() error { return nil }) }()
	<-received
	select {
	case err := <-done:
		if !errors.Is(err, errStopped) {
			t.Fatalf("serial error = %v, want errStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("serial remained blocked after coordinator shutdown")
	}
}
