package nats_test

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
)

// open starts an embedded server on a free port with its JetStream state under
// t.TempDir(), so two tests in the same package never share a store and none of
// them collides with a real fabricd on 4222.
func open(t *testing.T) *natsbus.Bus {
	t.Helper()
	b, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// dial is a second connection to the same server: the phase-2 shape is a
// coordinator and workers in separate processes, and a bus that only works when
// publisher and subscriber share a *Conn would pass every single-node test and
// fail the moment it left the box.
func dial(t *testing.T, url string) *natsbus.Bus {
	t.Helper()
	b, err := natsbus.Open(t.Context(), natsbus.Config{Cell: "home", URL: url})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func TestEmbeddedListenerDefaultsClosedToLoopback(t *testing.T) {
	b, err := natsbus.Open(t.Context(), natsbus.Config{Cell: "home", Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatalf("blank embedded host: %v", err)
	}
	t.Cleanup(func() { b.Close() })
	u, err := url.Parse(b.URL())
	if err != nil {
		t.Fatal(err)
	}
	if host := u.Hostname(); host != "127.0.0.1" && host != "::1" {
		t.Fatalf("blank embedded host bound %q, want loopback", host)
	}

	if _, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "0.0.0.0", Port: -1, StoreDir: t.TempDir(),
	}); err == nil {
		t.Fatal("unauthenticated non-loopback embedded listener started without explicit opt-in")
	}

	// The opt-in is intentionally visible in Config rather than an accidental
	// consequence of a blank/default host.
	public, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "0.0.0.0", Port: -1, StoreDir: t.TempDir(), AllowNonLoopback: true,
	})
	if err != nil {
		t.Fatalf("explicit unauthenticated non-loopback opt-in: %v", err)
	}
	public.Close()
}

func TestConnectErrorRedactsURLUserinfo(t *testing.T) {
	const user, password = "fabric-secret-user", "fabric-secret-password"
	_, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", URL: "nats://" + user + ":" + password + "@127.0.0.1:1",
	})
	if err == nil {
		t.Fatal("dial to closed port unexpectedly succeeded")
	}
	if text := err.Error(); strings.Contains(text, user) || strings.Contains(text, password) {
		t.Fatalf("connect error leaked URL userinfo: %v", err)
	}
}

// TestRequestReply is §9.2's assign lane: the coordinator must get the worker's
// ack back, and must be able to tell "nobody is listening" from "still waiting".
// Placement turns the first into NO_WORKER on the spot and the second into a
// 2 s timeout, so conflating them either strands a task or reassigns a live one.
func TestRequestReply(t *testing.T) {
	srv := open(t)
	w := dial(t, srv.URL())

	subj := bus.SubjAssign("home", "w1")
	if _, err := w.Subscribe(subj, "", func(m bus.Msg) { m.Reply(append(m.Data, '!')) }); err != nil {
		t.Fatal(err)
	}
	got, err := srv.Request(t.Context(), subj, []byte("ping"), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "ping!" {
		t.Fatalf("reply = %q, want %q", got, "ping!")
	}

	// No subscriber at all is its own answer. ErrNoResponders can only come
	// from the server saying so immediately; the 2 s deadline surfaces as
	// DeadlineExceeded instead (TestRequestTimeout), so this assertion is the
	// whole "one round trip, not a stall" intent with no wall-clock bound to
	// misfire on a loaded machine.
	if _, err = srv.Request(t.Context(), bus.SubjAssign("home", "gone"), nil, 2*time.Second); !errors.Is(err, bus.ErrNoResponders) {
		t.Fatalf("err = %v, want ErrNoResponders", err)
	}
}

// TestRequestTimeout: a handler that never answers must surface as a deadline,
// because that is what placement retries against. It is also the one case
// bus.ErrNoReply cannot be distinguished from over NATS (see the ceiling note
// in nats.go), which is exactly why this asserts a timeout and not ErrNoReply.
func TestRequestTimeout(t *testing.T) {
	srv := open(t)
	subj := bus.SubjAssign("home", "mute")
	if _, err := srv.Subscribe(subj, "", func(bus.Msg) {}); err != nil {
		t.Fatal(err)
	}
	_, err := srv.Request(t.Context(), subj, nil, 150*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
}

// TestQueueGroup pins §9.2's command lane: two providers of one capability are
// two hands, not two copies. If both ran, an idempotent-only capability would
// be executed twice per call and Invariant IV would be decided by luck.
func TestQueueGroup(t *testing.T) {
	srv := open(t)
	subj := bus.SubjCmd("home", "llm.generate")

	var mu sync.Mutex
	hits := map[string]int{}
	for _, id := range []string{"a", "b"} {
		if _, err := srv.Subscribe(subj, "cap", func(m bus.Msg) {
			mu.Lock()
			hits[id]++
			mu.Unlock()
			m.Reply(nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	const n = 20
	for range n {
		if _, err := srv.Request(t.Context(), subj, nil, 2*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["a"]+hits["b"] != n {
		t.Fatalf("handled %d of %d requests, want each request handled exactly once", hits["a"]+hits["b"], n)
	}
}

// TestAnnounceWatch is §6's registration: a coordinator that starts after a
// worker still has to learn about it, so Watch replays what is already there
// and only then follows. Without the replay a coordinator restart would see an
// empty fleet until every worker's next heartbeat and place nothing for 5 s.
func TestAnnounceWatch(t *testing.T) {
	srv := open(t)
	w := dial(t, srv.URL())

	early := bus.KeyWorker("home", "w1")
	if err := w.Announce(t.Context(), early, []byte("advert-1"), natsbus.WorkerTTL); err != nil {
		t.Fatal(err)
	}

	seen, gone := make(chan string, 8), make(chan string, 8)
	sub, err := srv.Watch(bus.KeyWorkers("home"), func(key string, val []byte, isGone bool) {
		if isGone {
			gone <- key
			return
		}
		seen <- key + "=" + string(val)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	if got := recv(t, seen); got != early+"=advert-1" {
		t.Fatalf("replay = %q, want the advert written before the watch started", got)
	}

	late := bus.KeyWorker("home", "w2")
	if err := w.Announce(t.Context(), late, []byte("advert-2"), natsbus.WorkerTTL); err != nil {
		t.Fatal(err)
	}
	if got := recv(t, seen); got != late+"=advert-2" {
		t.Fatalf("follow = %q, want the advert written after the watch started", got)
	}

	// A dead worker's advert has to be observable as gone, not merely stale:
	// §6 says a worker that stops heartbeating leaves placement in ≤15 s, and
	// sched drops its row on this flag. An inverted or dropped `gone` would
	// leave a departed worker eligible for placement forever.
	kv, err := jetstream.New(natsbus.TestingConn(srv))
	if err != nil {
		t.Fatal(err)
	}
	workers, err := kv.KeyValue(t.Context(), "FABRIC_WORKERS")
	if err != nil {
		t.Fatal(err)
	}
	if err := workers.Delete(t.Context(), late); err != nil {
		t.Fatal(err)
	}
	if got := recv(t, gone); got != late {
		t.Fatalf("delete reported key %q, want %q with gone=true", got, late)
	}
}

// TestBucketConfig asserts the two §9.2 buckets are configured the way
// Invariant XV needs, because neither choice can be caught behaviourally
// inside a test: FABRIC_WORKERS expiring takes 15 s of real time, and
// FABRIC_CELLS *not* expiring is the absence of an event.
//
// FABRIC_CELLS carries the monotonic cell epoch. If the key expired, the next
// holder would claim it fresh at epoch 1 while a partitioned worker still
// remembered 7, and every message from the new coordinator would be refused as
// STALE_COORDINATOR — the exact split-brain the fence exists to catch. A TTL
// "tidied" onto that bucket must fail here.
func TestBucketConfig(t *testing.T) {
	srv := open(t)
	js, err := jetstream.New(natsbus.TestingConn(srv))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		bucket string
		want   time.Duration
		why    string
	}{
		{"FABRIC_WORKERS", natsbus.WorkerTTL, "§9.2's 15 s advert TTL; the coordinator filters last_heartbeat_at on the same number"},
		{"FABRIC_CELLS", 0, "Invariant XV: expiring the key would reset the monotonic cell epoch the fence rests on"},
	} {
		kv, err := js.KeyValue(t.Context(), tc.bucket)
		if err != nil {
			t.Fatal(err)
		}
		st, err := kv.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if st.TTL() != tc.want {
			t.Errorf("%s TTL = %v, want %v — %s", tc.bucket, st.TTL(), tc.want, tc.why)
		}
	}
}

// TestCAS is §13.1's coordinator election and §13's cell lease in one: two
// processes racing for the same key, and exactly one winning. The loser must be
// told it lost (ErrConflict) rather than silently overwriting, because the
// whole coord_epoch fence rests on the assumption that only the CAS winner
// bumps the epoch.
func TestCAS(t *testing.T) {
	srv := open(t)
	other := dial(t, srv.URL())
	key := bus.KeyCoord("home")

	rev, err := srv.Create(t.Context(), key, []byte("epoch-1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Create(t.Context(), key, []byte("epoch-1")); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("second Create err = %v, want ErrConflict", err)
	}

	// The holder renews against the revision it read.
	rev2, err := srv.Update(t.Context(), key, []byte("epoch-1-renewed"), rev)
	if err != nil {
		t.Fatal(err)
	}
	// A challenger holding the stale revision must lose, or two coordinators
	// would both believe they held the lease.
	if _, err := other.Update(t.Context(), key, []byte("epoch-2"), rev); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("stale Update err = %v, want ErrConflict", err)
	}
	// Reading first is what makes a takeover legal.
	e, err := other.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if e.Revision != rev2 || string(e.Value) != "epoch-1-renewed" {
		t.Fatalf("Get = %q@%d, want %q@%d", e.Value, e.Revision, "epoch-1-renewed", rev2)
	}
	if _, err := other.Update(t.Context(), key, []byte("epoch-2"), e.Revision); err != nil {
		t.Fatal(err)
	}

	if _, err := srv.Get(t.Context(), bus.KeyCell("home", "nothing")); !errors.Is(err, bus.ErrKeyNotFound) {
		t.Fatalf("missing key err = %v, want ErrKeyNotFound", err)
	}
}

// TestDurableReplay is the difference that makes DurableSubscribe worth having:
// a subscriber that was not running when the event was published still gets it.
// §12's watch lane is what this is for — a UI attaching mid-task must not miss
// the progress already emitted.
func TestDurableReplay(t *testing.T) {
	srv := open(t)
	subj := bus.SubjProgress("home", "w1")

	if err := srv.DurablePublish(t.Context(), subj, []byte("before")); err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 4)
	seqs := make(chan uint64, 4)
	sub, err := srv.DurableSubscribe(subj, "ui", func(m bus.Msg) error {
		got <- string(m.Data)
		seqs <- m.Seq
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if v := recv(t, got); v != "before" {
		t.Fatalf("replay = %q, want the event published before subscribing", v)
	}
	if err := srv.DurablePublish(t.Context(), subj, []byte("after")); err != nil {
		t.Fatal(err)
	}
	if v := recv(t, got); v != "after" {
		t.Fatalf("live = %q, want %q", v, "after")
	}
	// The position has to come with the message. A durable lane redelivers
	// anything the subscriber has not acked, and a receiver whose backpressure
	// is a handler that blocks (fabric's Reliable streams) will provoke exactly
	// that; without the position it cannot tell the second copy of a token from
	// a second token.
	for want := uint64(1); want <= 2; want++ {
		select {
		case got := <-seqs:
			if got != want {
				t.Fatalf("message %d arrived at position %d; a redelivery is only recognisable "+
					"if the position is the transport's, not a count", want, got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no position reported")
		}
	}
}

// A stream's bound is §12's Buffer, and both ends of a flow declare it. Whoever
// declares second must be refused rather than silently rewriting the other
// end's depth: a bound that depends on which goroutine opened last is not a
// bound, and Invariant V is the one thing a Reliable stream promises.
//
// RemoveStream is the other half: a per-call stream must not outlive its call,
// or a fabricd accumulates one file-backed stream per streaming task it has
// ever run until the disk decides it is done.
func TestAStreamBoundBelongsToTheFlow(t *testing.T) {
	srv := open(t)
	subj := bus.SubjStream("home", "transcript.01J")

	if err := srv.LimitStream(t.Context(), subj, 8); err != nil {
		t.Fatal(err)
	}
	if err := srv.LimitStream(t.Context(), subj, 8); err != nil {
		t.Fatalf("the other end declaring the same bound: %v", err)
	}
	if err := srv.LimitStream(t.Context(), subj, 64); !errors.Is(err, bus.ErrStreamBound) {
		t.Fatalf("a second, different bound = %v, want ErrStreamBound", err)
	}

	if err := srv.RemoveStream(t.Context(), subj); err != nil {
		t.Fatalf("removing a finished stream: %v", err)
	}
	// Idempotent: teardown races the process that already tore it down, and a
	// missing stream is the state the caller wanted.
	if err := srv.RemoveStream(t.Context(), subj); err != nil {
		t.Fatalf("removing a stream that is already gone: %v", err)
	}
	// And the name is free again: a new call reusing a subject is a new flow,
	// with its own bound.
	if err := srv.LimitStream(t.Context(), subj, 64); err != nil {
		t.Fatalf("re-declaring a removed stream: %v", err)
	}
}

// A fresh process has an empty stream-handle cache. Looking up an existing
// bounded lane from that process must bind without rewriting the stream: the
// old CreateOrUpdate path reset MaxMsgs, retention and discard on every restart.
func TestStreamCacheMissPreservesExistingBoundedConfig(t *testing.T) {
	producer := open(t)
	subj := bus.SubjStream("home", "preserve-bound")
	if err := producer.LimitStream(t.Context(), subj, 8); err != nil {
		t.Fatal(err)
	}

	fresh := dial(t, producer.URL())
	if _, err := fresh.StreamReaders(t.Context(), subj); err != nil {
		t.Fatalf("fresh process binding existing stream: %v", err)
	}
	js, err := jetstream.New(natsbus.TestingConn(producer))
	if err != nil {
		t.Fatal(err)
	}
	name, err := js.StreamNameBySubject(t.Context(), subj)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	info, err := stream.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cfg := info.Config
	if cfg.MaxMsgs != 8 || cfg.Retention != jetstream.InterestPolicy || cfg.Discard != jetstream.DiscardNew ||
		len(cfg.Subjects) != 1 || cfg.Subjects[0] != subj {
		t.Fatalf("stream config after cache-miss bind = max=%d retention=%v discard=%v subjects=%v; want original bounded Reliable lane",
			cfg.MaxMsgs, cfg.Retention, cfg.Discard, cfg.Subjects)
	}
}

// TestObjects is §9.2's FABRIC_OBJECTS: payloads too big for a message go by
// reference, so a missing blob has to be reportable rather than a nil read.
func TestObjects(t *testing.T) {
	srv := open(t)
	if err := srv.PutObject(t.Context(), "blob", strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	rc, err := srv.GetObject(t.Context(), "blob")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hello" {
		t.Fatalf("object = %q, want %q", data, "hello")
	}
	if _, err := srv.GetObject(t.Context(), "absent"); !errors.Is(err, bus.ErrKeyNotFound) {
		t.Fatalf("missing object err = %v, want ErrKeyNotFound", err)
	}
}

// TestUnknownBucket: §9.2 has exactly two KV namespaces and the key says which.
// A typo'd prefix must fail loudly instead of landing in whichever bucket a
// default picked — a worker advert written into FABRIC_CELLS would be invisible
// to placement and would never expire.
func TestUnknownBucket(t *testing.T) {
	srv := open(t)
	if err := srv.Announce(t.Context(), "fabric.other.worker.w1", nil, time.Second); err == nil {
		t.Fatal("Announce to a key outside this cell's buckets should fail")
	}
}

func recv(t *testing.T, ch chan string) string {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a bus delivery")
		return ""
	}
}

// TestDeletedCellKeyIsNotAnUnwrittenOne: a tombstoned FABRIC_CELLS key must not
// read as "nothing ever wrote this". cell.Claim creates epoch 1 on an
// ErrKeyNotFound and returns any other error, so conflating the two would let a
// coordinator start again at 1 on a key whose epoch history was purged — while
// a worker that saw 7 refuses everything below it (Invariant XV) and the fabric
// goes silently idle.
func TestDeletedCellKeyIsNotAnUnwrittenOne(t *testing.T) {
	srv := open(t)
	key := bus.KeyCell("home", "fleet")
	if _, err := srv.Create(t.Context(), key, []byte(`{"owner":"a","epoch":7}`)); err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(natsbus.TestingConn(srv))
	if err != nil {
		t.Fatal(err)
	}
	cells, err := js.KeyValue(t.Context(), "FABRIC_CELLS")
	if err != nil {
		t.Fatal(err)
	}
	if err := cells.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Get(t.Context(), key); !errors.Is(err, bus.ErrKeyDeleted) {
		t.Fatalf("Get on a deleted cell key = %v, want ErrKeyDeleted", err)
	}
	if _, err := srv.Get(t.Context(), bus.KeyCell("home", "never-written")); !errors.Is(err, bus.ErrKeyNotFound) {
		t.Fatalf("Get on a key nothing wrote = %v, want ErrKeyNotFound", err)
	}
	// The consequence the sentinel exists for: Claim refuses the deleted key
	// rather than writing epoch 1 over a history that reached 7. Restoring the
	// lease after a purge is an operator's explicit act, not a side effect of
	// the next coordinator starting.
	if _, err := cell.Claim(t.Context(), srv, key, "b", time.Minute, time.Now); !errors.Is(err, bus.ErrKeyDeleted) {
		t.Fatalf("Claim on a deleted cell key = %v, want ErrKeyDeleted; it must not restart the epoch", err)
	}
}
