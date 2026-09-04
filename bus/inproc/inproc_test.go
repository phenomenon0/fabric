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

// NATS queue groups do not turn a subject into one global queue. Every plain
// subscriber receives the request, and one member of each distinct queue group
// receives it; the requester keeps the first reply. The in-process transport
// must preserve that fan-out or adding a plain observer locally steals work
// that it would only observe on the network transport.
func TestRequestFansOutToPlainSubscribersAndOnePerQueueGroup(t *testing.T) {
	b := New()
	called := make(chan string, 8)
	add := func(name, group string) {
		t.Helper()
		if _, err := b.Subscribe("cmd", group, func(m bus.Msg) {
			called <- name
			m.Reply([]byte(name))
		}); err != nil {
			t.Fatal(err)
		}
	}
	add("plain-a", "")
	add("plain-b", "")
	add("red-a", "red")
	add("red-b", "red")
	add("blue-a", "blue")
	add("blue-b", "blue")

	if _, err := b.Request(context.Background(), "cmd", nil, time.Second); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for range 4 { // two plain + one red + one blue
		select {
		case name := <-called:
			got[name] = true
		case <-time.After(time.Second):
			t.Fatalf("only saw %v; want two plain subscribers and one member of each queue group", got)
		}
	}
	if !got["plain-a"] || !got["plain-b"] {
		t.Fatalf("plain subscriber fan-out = %v, want both plain subscribers", got)
	}
	if got["red-a"] == got["red-b"] || got["blue-a"] == got["blue-b"] {
		t.Fatalf("queue-group selection = %v, want exactly one red and one blue", got)
	}
	select {
	case extra := <-called:
		t.Fatalf("extra subscriber %q ran; a queue group received more than one copy", extra)
	case <-time.After(25 * time.Millisecond):
	}
}

// A fast observer that deliberately does not reply must not make Request return
// ErrNoReply while another NATS recipient is still computing a valid answer.
func TestRequestWaitsForEveryRecipientBeforeNoReply(t *testing.T) {
	b := New()
	if _, err := b.Subscribe("cmd", "", func(bus.Msg) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Subscribe("cmd", "providers", func(m bus.Msg) {
		time.Sleep(20 * time.Millisecond)
		m.Reply([]byte("provider"))
	}); err != nil {
		t.Fatal(err)
	}
	got, err := b.Request(context.Background(), "cmd", nil, time.Second)
	if err != nil || string(got) != "provider" {
		t.Fatalf("Request = %q, %v; want the slower provider's reply", got, err)
	}
}

// Queue selection applies to Publish as well as Request in NATS. DurablePublish
// is Publish on this transport, so delivering to every member would duplicate a
// durable event whenever two local consumers used the same durable name.
func TestPublishDeliversOncePerQueueGroup(t *testing.T) {
	b := New()
	hits := make(chan string, 4)
	for _, name := range []string{"a", "b"} {
		name := name
		if _, err := b.Subscribe("events", "workers", func(bus.Msg) { hits <- name }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Subscribe("events", "", func(bus.Msg) { hits <- "observer" }); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), "events", nil); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{<-hits: true, <-hits: true}
	if !got["observer"] || got["a"] == got["b"] {
		t.Fatalf("Publish recipients = %v, want observer plus one worker", got)
	}
	if len(hits) != 0 {
		t.Fatalf("Publish delivered %d extra copies", len(hits))
	}
}

func TestKVValuesDoNotAliasCallersOrWatchers(t *testing.T) {
	b := New()
	key := bus.KeyCell("home", "alias")
	in := []byte("original")
	if err := b.Announce(context.Background(), key, in, time.Minute); err != nil {
		t.Fatal(err)
	}
	in[0] = 'X'
	entry, err := b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if string(entry.Value) != "original" {
		t.Fatalf("mutating Announce input changed stored value to %q", entry.Value)
	}
	entry.Value[0] = 'Y'
	entry, err = b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if string(entry.Value) != "original" {
		t.Fatalf("mutating Get result changed stored value to %q", entry.Value)
	}
	if _, err := b.Watch(bus.KeyCells("home"), func(_ string, val []byte, _ bool) { val[0] = 'Z' }); err != nil {
		t.Fatal(err)
	}
	entry, err = b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if string(entry.Value) != "original" {
		t.Fatalf("mutating Watch value changed stored value to %q", entry.Value)
	}
}

func TestWatchFinishesReplayBeforeDeliveringLiveWrites(t *testing.T) {
	b := New()
	key := bus.KeyCell("home", "ordered")
	if err := b.Announce(context.Background(), key, []byte("replay"), time.Minute); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	seen := make(chan string, 2)
	watchDone := make(chan error, 1)
	go func() {
		_, err := b.Watch(bus.KeyCells("home"), func(_ string, val []byte, _ bool) {
			if string(val) == "replay" {
				close(entered)
				<-release
			}
			seen <- string(val)
		})
		watchDone <- err
	}()
	<-entered
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- b.Announce(context.Background(), key, []byte("live"), time.Minute)
	}()
	select {
	case got := <-seen:
		t.Fatalf("callback %q ran while replay was blocked; live delivery overtook replay", got)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if err := <-watchDone; err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"replay", "live"} {
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("Watch order got %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("Watch never delivered %q", want)
		}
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
