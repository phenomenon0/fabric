// Package inproc is the in-process Bus (BLUEPRINT §9.1, Invariant VII): the
// same API with no network, so a single binary is a whole fabric and phase 1's
// red-team test can run two workers against one coordinator with nothing to
// flake.
package inproc

import (
	"bytes"
	"context"
	"io"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/bus"
)

// Bus routes on exact subject strings.
//
// ponytail: no wildcards. §9.2's subjects are all exact at the point of
// delivery — assign and cancel are per worker id, everything else is a fixed
// name — and the one prefix match the fabric needs (Watch) is spelled with
// strings.HasPrefix below. Add token matching the day a subscriber wants
// `task.ev.>`.
type Bus struct {
	mu   sync.Mutex
	subs map[string][]*sub
	kv   map[string][]byte
	obj  map[string][]byte
	// watchers fire on Announce. §9.2 puts worker adverts in a KV with a TTL
	// and the coordinator watches it; here the delivery is synchronous, which
	// is what makes a test's "worker B heartbeats, then the cycle runs" an
	// ordering and not a race.
	watchers []*watcher
}

type sub struct {
	b       *Bus
	subject string
	group   string
	h       func(bus.Msg)
}

type watcher struct {
	b      *Bus
	prefix string
	h      func(key string, val []byte, gone bool)
}

func New() *Bus {
	return &Bus{subs: map[string][]*sub{}, kv: map[string][]byte{}, obj: map[string][]byte{}}
}

func (s *sub) Unsubscribe() error {
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	cur := s.b.subs[s.subject]
	for i, x := range cur {
		if x == s {
			s.b.subs[s.subject] = append(cur[:i:i], cur[i+1:]...)
			break
		}
	}
	return nil
}

func (w *watcher) Unsubscribe() error {
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	for i, x := range w.b.watchers {
		if x == w {
			w.b.watchers = append(w.b.watchers[:i:i], w.b.watchers[i+1:]...)
			break
		}
	}
	return nil
}

func (b *Bus) Subscribe(subject, queueGroup string, h func(bus.Msg)) (bus.Sub, error) {
	s := &sub{b: b, subject: subject, group: queueGroup, h: h}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[subject] = append(b.subs[subject], s)
	return s, nil
}

func (b *Bus) listeners(subject string) []*sub {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*sub(nil), b.subs[subject]...)
}

// Request delivers to the first subscriber and returns its reply.
//
// The handler runs on the caller's goroutine, not a new one. That is
// deliberate: the coordinator's placement cycle is serial (§8), and running the
// worker's Assign handler inline means the worker's ACK is complete — its
// ledger reservation made — before LEASE runs, with no scheduling window in
// between for the worker's own START to overtake the LEASE it is fenced
// against. A handler must therefore not call back into the same chain
// synchronously; worker/ spawns its run goroutine after replying, which is what
// a real transport forces anyway.
func (b *Bus) Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	ls := b.listeners(subject)
	if len(ls) == 0 {
		return nil, bus.ErrNoResponders
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		mu    sync.Mutex
		reply []byte
		got   bool
	)
	ls[0].h(bus.Msg{Subject: subject, Data: data, Reply: func(r []byte) {
		mu.Lock()
		defer mu.Unlock()
		if !got {
			reply, got = r, true
		}
	}})
	mu.Lock()
	defer mu.Unlock()
	if !got {
		return nil, context.DeadlineExceeded
	}
	return reply, nil
}

// Publish is fire-and-forget to every subscriber, each on its own goroutine so
// a slow handler cannot block the publisher.
func (b *Bus) Publish(ctx context.Context, subject string, data []byte) error {
	for _, s := range b.listeners(subject) {
		go s.h(bus.Msg{Subject: subject, Data: data})
	}
	return nil
}

// DurablePublish and DurableSubscribe are Publish/Subscribe here.
//
// ponytail: no journal, no redelivery. In one process the subscriber cannot
// outlive the publisher, so there is nothing for a durable stream to replay to;
// bus/nats maps these onto JetStream in phase 2.
func (b *Bus) DurablePublish(ctx context.Context, subject string, data []byte) error {
	return b.Publish(ctx, subject, data)
}

func (b *Bus) DurableSubscribe(subject, consumer string, h func(bus.Msg) error) (bus.Sub, error) {
	return b.Subscribe(subject, consumer, func(m bus.Msg) { _ = h(m) })
}

// Announce writes the liveness KV and notifies watchers synchronously.
//
// ponytail: the TTL is accepted and not enforced. Worker liveness is decided by
// the coordinator's own 15 s rule against last_heartbeat_at (§5.3 timings),
// which is the check that has to be right even when the bus is a network that
// dropped the expiry notification; a second expiry here would be a second
// clock to keep in step.
func (b *Bus) Announce(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	b.mu.Lock()
	b.kv[key] = val
	ws := append([]*watcher(nil), b.watchers...)
	b.mu.Unlock()
	for _, w := range ws {
		if len(key) >= len(w.prefix) && key[:len(w.prefix)] == w.prefix {
			w.h(key, val, false)
		}
	}
	return nil
}

// Watch replays the current keys under prefix, then follows Announce.
func (b *Bus) Watch(prefix string, h func(key string, val []byte, gone bool)) (bus.Sub, error) {
	w := &watcher{b: b, prefix: prefix, h: h}
	b.mu.Lock()
	b.watchers = append(b.watchers, w)
	cur := make(map[string][]byte, len(b.kv))
	for k, v := range b.kv {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			cur[k] = v
		}
	}
	b.mu.Unlock()
	for k, v := range cur {
		h(k, v, false)
	}
	return w, nil
}

func (b *Bus) PutObject(ctx context.Context, name string, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.obj[name] = data
	return nil
}

func (b *Bus) GetObject(ctx context.Context, name string) (io.ReadCloser, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.obj[name]
	if !ok {
		return nil, bus.ErrNoResponders
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
