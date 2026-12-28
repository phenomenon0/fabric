// Package inproc is the in-process Bus (BLUEPRINT §9.1, Invariant VII): the
// same API with no network, so a single binary is a whole fabric and phase 1's
// red-team test can run two workers against one coordinator with nothing to
// flake.
package inproc

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/bus"
)

// Bus routes on subject strings, matching NATS-style wildcards: a
// subscription subject may carry '*' (one token) or a trailing '>' (the rest
// of the subject). bus.SubjTaskOp(cell, op, ">") is what the coordinator
// subscribes to hear every worker's lane of one op — §9.4 made the six
// worker-originated ops per-worker subjects, so without token matching the
// in-process bus could not host the coordinator the way bus/nats does
// (Invariant VII). Exact subjects stay the fast path; the only prefix match
// the fabric needs outside subscriptions (Watch) is still spelled with
// strings.HasPrefix below.
type Bus struct {
	mu   sync.Mutex
	subs map[string][]*sub
	// next is the round-robin cursor per subject. Every Request subject in
	// §9.2 that can have more than one subscriber is a queue group — the
	// command lane groups on the capability name — so "one of them" is the
	// semantics, and always picking subs[0] made a two-provider cell a
	// one-provider cell with a spare.
	//
	// ponytail: one cursor per subject, not per group. The only subject here
	// that is ever subscribed by two different groups would need per-group
	// fan-out, and §9.2 has none.
	next map[string]int
	kv   map[string][]byte
	// rev is the CAS revision of each key and nextRev the counter that hands
	// them out (bus.KV, §13's Cell lease).
	rev     map[string]uint64
	nextRev uint64
	obj     map[string][]byte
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

	// Events are enqueued while Bus.mu still orders KV writes, then drained with
	// that lock released. This gives a watcher one serialized replay/live stream
	// without holding the bus lock across arbitrary callback code (callbacks are
	// allowed to write back to the bus).
	mu       sync.Mutex
	queue    []watchEvent
	draining bool
	closed   bool
}

type watchEvent struct {
	key  string
	val  []byte
	gone bool
}

func New() *Bus {
	return &Bus{subs: map[string][]*sub{}, next: map[string]int{},
		kv: map[string][]byte{}, rev: map[string]uint64{}, obj: map[string][]byte{}}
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
	for i, x := range w.b.watchers {
		if x == w {
			w.b.watchers = append(w.b.watchers[:i:i], w.b.watchers[i+1:]...)
			break
		}
	}
	w.b.mu.Unlock()
	w.mu.Lock()
	w.closed = true
	w.queue = nil
	w.mu.Unlock()
	return nil
}

// Subscribe retains queueGroup because NATS delivers one copy to every plain
// subscriber and one copy to one member of each queue group. Keeping that rule
// on the in-process transport is part of Invariant VII: adding an observer must
// not steal requests from a provider locally when it would only observe them on
// the network transport.
func (b *Bus) Subscribe(subject, queueGroup string, h func(bus.Msg)) (bus.Sub, error) {
	s := &sub{b: b, subject: subject, group: queueGroup, h: h}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[subject] = append(b.subs[subject], s)
	return s, nil
}

// isPattern reports whether a subscription subject contains a wildcard token
// and therefore has to be matched per delivery rather than looked up exactly.
func isPattern(subject string) bool {
	return strings.ContainsAny(subject, "*>")
}

// match reports whether subject matches pattern, with NATS semantics: '*'
// matches exactly one token, a trailing '>' matches the rest of the subject
// (one or more tokens). Patterns with '>' anywhere but the end are refused by
// CheckToken on the names that build subjects, so they are not handled here.
func match(pattern, subject string) bool {
	pt := strings.Split(pattern, ".")
	st := strings.Split(subject, ".")
	for i := range pt {
		if i >= len(st) {
			return false
		}
		switch pt[i] {
		case ">":
			return true
		case "*":
			continue
		default:
			if pt[i] != st[i] {
				return false
			}
		}
	}
	return len(pt) == len(st)
}

// listeners returns the subscribers of subject: everyone subscribed to the
// exact subject, plus every wildcard subscription whose pattern matches it.
// The coordinator's per-op subscriptions ("fabric.<cell>.task.<op>.>") are
// the wildcard case; the exact lookups that used to be the whole map stay the
// fast path.
func (b *Bus) listeners(subject string) []*sub {
	b.mu.Lock()
	defer b.mu.Unlock()
	ls := append([]*sub(nil), b.subs[subject]...)
	for pat, subs := range b.subs {
		if pat == subject || !isPattern(pat) {
			continue
		}
		if match(pat, subject) {
			ls = append(ls, subs...)
		}
	}
	return ls
}

// recipients applies NATS queue semantics to all matching subscriptions: every
// no-group subscriber receives the message, while each named queue group gets
// one round-robin member. Selection happens under one lock so concurrent
// publishers cannot consume the same cursor position.
func (b *Bus) recipients(subject string) []*sub {
	b.mu.Lock()
	defer b.mu.Unlock()
	var matching []*sub
	matching = append(matching, b.subs[subject]...)
	for pat, subs := range b.subs {
		if pat != subject && isPattern(pat) && match(pat, subject) {
			matching = append(matching, subs...)
		}
	}
	plain := make([]*sub, 0, len(matching))
	groups := make(map[string][]*sub)
	order := make([]string, 0)
	for _, s := range matching {
		if s.group == "" {
			plain = append(plain, s)
			continue
		}
		if _, ok := groups[s.group]; !ok {
			order = append(order, s.group)
		}
		groups[s.group] = append(groups[s.group], s)
	}
	for _, group := range order {
		members := groups[group]
		key := subject + "\x00" + group
		i := b.next[key] % len(members)
		b.next[key] = i + 1
		plain = append(plain, members[i])
	}
	return plain
}

// Request fans out exactly as NATS does and returns the first reply: all plain
// subscribers plus one member of every queue group receive it. It reports
// ErrNoReply only after every selected handler returned without answering; one
// fast silent observer must not mask a slower provider's valid response.
//
// The handler runs on its own goroutine and this waits on the reply, ctx, or
// timeout — whichever comes first. Running it inline was cheaper and made
// `timeout` a parameter the function never read: a handler that blocks (which
// every §4 Command handler may) hung the caller past its own deadline with no
// way out, and Do's ErrTimeout branch was unreachable.
//
// The ordering that inline delivery bought is not lost with it. The coordinator
// places serially and every worker-originated write goes through its cycle
// goroutine (sched.serial), so a worker's START cannot be applied until the
// placement cycle that leased the task has returned — that ordering lives in
// the coordinator, which is where a real transport leaves it too.
func (b *Bus) Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	ls := b.recipients(subject)
	if len(ls) == 0 {
		return nil, bus.ErrNoResponders
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Buffered, and only the first reply is kept: a handler that answers twice
	// (or answers after this call gave up) must not block on a send nobody is
	// receiving. Invariant V — no unbounded buffers, and no leaked goroutines.
	//
	// The reply is wrapped rather than sent as bytes because nil IS a reply
	// here: §9.2's fenced writes answer "it landed" with zero bytes, so the
	// channel has to carry "answered" separately from what was answered.
	done := make(chan reply, 1)
	returned := make(chan struct{}, len(ls))
	for _, s := range ls {
		h := s.h
		go func() {
			defer func() { returned <- struct{}{} }()
			h(bus.Msg{Subject: subject, Data: clone(data), Reply: func(r []byte) {
				select {
				case done <- reply{clone(r)}:
				default:
				}
			}})
		}()
	}

	var late <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		late = t.C
	}
	for finished := 0; finished < len(ls); {
		select {
		case r := <-done:
			return r.data, nil
		case <-returned:
			finished++
			if finished == len(ls) {
				// A reply can have been queued just before the last handler returned.
				select {
				case r := <-done:
					return r.data, nil
				default:
					return nil, bus.ErrNoReply
				}
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-late:
			return nil, context.DeadlineExceeded
		}
	}
	return nil, bus.ErrNoReply
}

// reply exists so a nil answer and no answer are two different values.
type reply struct{ data []byte }

// Publish delivers to every subscriber synchronously, before it returns.
//
// A goroutine per subscriber was one line shorter and made every Publish
// unobservable: fabric.Cancel publishes a Cancel and returns, and the only way
// a caller — or a test — could tell whether the worker had been told was to
// sleep and hope. Delivery here is a handler that decodes and hands off (§9.2's
// cancel lane sets a flag and cancels a context), so "synchronous" costs
// microseconds and buys an ordering.
//
// ponytail: a subscriber that blocks in its handler blocks the publisher. The
// two publish handlers in this fabric do not; the day one does, it is a
// goroutine plus a WaitGroup here, not a redesign.
func (b *Bus) Publish(ctx context.Context, subject string, data []byte) error {
	for _, s := range b.recipients(subject) {
		s.h(bus.Msg{Subject: subject, Data: clone(data)})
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

// A handler that refuses a frame is logged and the frame is gone. There is
// nothing to redeliver it from here, which is the ceiling above; bus/nats naks
// and then gives up after five attempts, and logs the same way. Said out loud
// on both because a frame that vanishes with no line anywhere is the failure
// that looks like a fabric bug for a day.
func (b *Bus) DurableSubscribe(subject, consumer string, h func(bus.Msg) error) (bus.Sub, error) {
	return b.Subscribe(subject, consumer, func(m bus.Msg) {
		if err := h(m); err != nil {
			slog.Default().Warn("fabric/bus/inproc: durable handler", "subject", subject, "err", err)
		}
	})
}

// StreamReaders is bus.Readers: here a stream's readers are just its
// subscribers. A Publish with none is dropped on this transport for the same
// reason an interest-retained JetStream lane drops one, so a producer that
// waits for a reader has to be able to ask on both (Invariant VII).
func (b *Bus) StreamReaders(ctx context.Context, subject string) (int, error) {
	return len(b.listeners(subject)), nil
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
	_, starters := b.put(key, val)
	b.mu.Unlock()
	drainWatchers(starters)
	return nil
}

// Watch replays the current keys under prefix, then follows every write.
func (b *Bus) Watch(prefix string, h func(key string, val []byte, gone bool)) (bus.Sub, error) {
	w := &watcher{b: b, prefix: prefix, h: h}
	b.mu.Lock()
	for k, v := range b.kv {
		if strings.HasPrefix(k, prefix) {
			w.queue = append(w.queue, watchEvent{key: k, val: clone(v)})
		}
	}
	// Claim the drainer before publishing the watcher. A concurrent write can
	// then only append behind the replay; it cannot start a second callback loop.
	w.draining = true
	b.watchers = append(b.watchers, w)
	b.mu.Unlock()
	w.drain()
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
		// ErrKeyNotFound, the same sentinel bus/nats returns for a missing
		// blob: a Get for an object nobody stored is a name that is not there,
		// not a subject nobody is subscribed to, and the two transports must
		// agree on which (§9.1).
		return nil, bus.ErrKeyNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// ---- CAS (bus.KV) --------------------------------------------------------
//
// The in-process bus implements §13's compare-and-swap so a Cell — and the
// coordinator's own epoch lease (§13.1) — works with no network, which is
// Invariant VII. Revisions are a single counter over the whole map rather than
// per key: CAS only ever compares a revision it read from the same key, and a
// shared counter cannot collide where a per-key one could be reused after a
// delete.
func (b *Bus) Get(ctx context.Context, key string) (bus.Entry, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.kv[key]
	if !ok {
		return bus.Entry{}, bus.ErrKeyNotFound
	}
	return bus.Entry{Value: clone(v), Revision: b.rev[key]}, nil
}

func (b *Bus) Create(ctx context.Context, key string, val []byte) (uint64, error) {
	b.mu.Lock()
	if _, ok := b.kv[key]; ok {
		b.mu.Unlock()
		return 0, bus.ErrConflict
	}
	rev, starters := b.put(key, val)
	b.mu.Unlock()
	drainWatchers(starters)
	return rev, nil
}

func (b *Bus) Update(ctx context.Context, key string, val []byte, rev uint64) (uint64, error) {
	b.mu.Lock()
	if _, ok := b.kv[key]; !ok {
		b.mu.Unlock()
		// A key that vanished under the writer is a lost CAS, not a missing
		// key: the revision it held is gone, which is what ErrConflict means
		// everywhere else. bus/nats reports the same case as a wrong
		// last-sequence conflict, and cell.Lease.Renew only translates
		// ErrConflict into LEASE_LOST — a second sentinel here would make a
		// purged lease terminal on one transport and a raw error on the other.
		return 0, bus.ErrConflict
	}
	if b.rev[key] != rev {
		b.mu.Unlock()
		return 0, bus.ErrConflict
	}
	got, starters := b.put(key, val)
	b.mu.Unlock()
	drainWatchers(starters)
	return got, nil
}

// put writes under b.mu, hands out the next revision, and returns the watchers
// the caller has to notify once it has let the lock go.
//
// Every write path goes through it, the CAS pair included. A Watch that only
// followed Announce would be a different interface from bus/nats's KeyWatcher,
// which reports every Put in the bucket however it was written: §13.1's
// coord.<cell> is only ever written by Create and Update, so a worker watching
// FABRIC_CELLS for the coordinator's epoch would hear nothing at all.
func (b *Bus) put(key string, val []byte) (uint64, []*watcher) {
	b.nextRev++
	b.kv[key], b.rev[key] = clone(val), b.nextRev
	var starters []*watcher
	for _, w := range b.watchers {
		if strings.HasPrefix(key, w.prefix) && w.enqueue(watchEvent{key: key, val: clone(val)}) {
			starters = append(starters, w)
		}
	}
	return b.nextRev, starters
}

// enqueue is called while Bus.mu orders writes. It never invokes the handler.
func (w *watcher) enqueue(e watchEvent) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	w.queue = append(w.queue, e)
	if w.draining {
		return false
	}
	w.draining = true
	return true
}

func (w *watcher) drain() {
	for {
		w.mu.Lock()
		if w.closed || len(w.queue) == 0 {
			w.draining = false
			w.mu.Unlock()
			return
		}
		e := w.queue[0]
		w.queue = w.queue[1:]
		w.mu.Unlock()
		w.h(e.key, e.val, e.gone)
	}
}

func drainWatchers(ws []*watcher) {
	for _, w := range ws {
		w.drain()
	}
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
