package inproc

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
)

// A Request has to end. Running the handler on the caller's goroutine made
// `timeout` a parameter the function never read, so a provider that hung hung
// every caller past its own deadline — and §4's Do, whose ErrTimeout branch
// exists for exactly this, could never reach it.
func TestRequestGivesUpOnAHandlerThatNeverReplies(t *testing.T) {
	b := New()
	stuck := make(chan struct{})
	defer close(stuck)
	if _, err := b.Subscribe("cmd", "g", func(m bus.Msg) { <-stuck }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	start := time.Now()
	_, err := b.Request(context.Background(), "cmd", nil, 50*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("the call took %v; the timeout was 50ms", d)
	}
}

// The caller's own context still wins if it is shorter, and cancelling it is
// CANCELLED rather than a timeout at §4.2's boundary.
func TestRequestHonoursTheCallersContext(t *testing.T) {
	b := New()
	stuck := make(chan struct{})
	defer close(stuck)
	if _, err := b.Subscribe("cmd", "g", func(m bus.Msg) { <-stuck }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	if _, err := b.Request(ctx, "cmd", nil, time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// Three answers a caller has to be able to tell apart (Invariant VIII): nobody
// is there, somebody is there and said nothing, and somebody answered "it
// landed" — which §9.2 spells as zero bytes, so nil is a reply and not the
// absence of one.
func TestNoResponderNoReplyAndAnEmptyReplyAreThreeDifferentAnswers(t *testing.T) {
	b := New()
	if _, err := b.Request(context.Background(), "nobody", nil, time.Second); !errors.Is(err, bus.ErrNoResponders) {
		t.Errorf("err = %v, want ErrNoResponders", err)
	}
	if _, err := b.Subscribe("silent", "g", func(m bus.Msg) {}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if _, err := b.Request(context.Background(), "silent", nil, time.Second); !errors.Is(err, bus.ErrNoReply) {
		t.Errorf("err = %v, want ErrNoReply: a handler that ran and said nothing is a broken "+
			"provider, not a slow one", err)
	}
	if _, err := b.Subscribe("landed", "g", func(m bus.Msg) { m.Reply(nil) }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	got, err := b.Request(context.Background(), "landed", nil, time.Second)
	if err != nil || got != nil {
		t.Errorf("empty reply = %q / %v, want nil / nil: the fenced statements answer "+
			"'it landed' with no bytes", got, err)
	}
}

// §9.2 gives the command lane one subject per capability and a queue group, so
// two providers of the same capability share the load. Always delivering to
// subs[0] made the second one a spare that never ran — and on a fabric whose
// point is using the machines you have, a worker that is never called is a
// worker that is not there.
func TestRequestRotatesAcrossProviders(t *testing.T) {
	b := New()
	var mu sync.Mutex
	calls := map[string]int{}
	for _, name := range []string{"A", "B"} {
		id := name
		if _, err := b.Subscribe("cmd", "cap", func(m bus.Msg) {
			mu.Lock()
			calls[id]++
			mu.Unlock()
			m.Reply([]byte(id))
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, err := b.Request(context.Background(), "cmd", nil, time.Second); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if calls["A"] != 2 || calls["B"] != 2 {
		t.Errorf("four requests went %v, want two each", calls)
	}
}

// Subjects are exact: a subscriber on one must never see another's traffic.
// Routing is the one thing a bus cannot get approximately right.
func TestSubjectsAreExactAndUnsubscribeStops(t *testing.T) {
	b := New()
	got := make(chan string, 4)
	s, err := b.Subscribe("a.b", "", func(m bus.Msg) { got <- string(m.Data) })
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := b.Publish(context.Background(), "a", []byte("prefix")); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), "a.b.c", []byte("suffix")); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), "a.b", []byte("exact")); err != nil {
		t.Fatal(err)
	}
	// Publish is synchronous, so this is a check and not a poll.
	if len(got) != 1 {
		t.Fatalf("%d messages delivered, want only the exact-subject one", len(got))
	}
	if v := <-got; v != "exact" {
		t.Errorf("delivered %q, want %q", v, "exact")
	}
	if err := s.Unsubscribe(); err != nil {
		t.Fatalf("unsubscribe: %v", err)
	}
	if err := b.Publish(context.Background(), "a.b", []byte("after")); err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Error("a message arrived after Unsubscribe")
	}
	if _, err := b.Request(context.Background(), "a.b", nil, time.Second); !errors.Is(err, bus.ErrNoResponders) {
		t.Errorf("err = %v, want ErrNoResponders after the last subscriber left", err)
	}
}
