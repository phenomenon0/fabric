package fabric

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// transports is the §12 mapping's real subject: the table maps a policy onto
// core NATS and onto JetStream, and Invariant VII says the in-process bus has
// to mean the same thing. Both are run for every stream test because a
// backpressure rule that only holds on one of them is a rule callers cannot
// use — the same code has to be correct on a laptop with no network and on the
// embedded server.
var transports = []struct {
	name string
	open func(*testing.T) bus.Bus
}{
	{"inproc", func(*testing.T) bus.Bus { return inproc.New() }},
	{"nats", func(t *testing.T) bus.Bus {
		b, err := natsbus.Open(t.Context(), natsbus.Config{
			Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return b
	}},
}

func openStreamer(t *testing.T, b bus.Bus, store bool) *Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	cfg := Config{
		Node: "omen", Bus: b, Objects: filepath.Join(dir, "objects"),
		Resources: Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	}
	if store {
		cfg.Store = filepath.Join(dir, "fabric.db")
	}
	f, err := Open(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	return f
}

func frame(i int) *fabricv0.Envelope { return &fabricv0.Envelope{Id: strconv.Itoa(i)} }

func seq(t *testing.T, e *fabricv0.Envelope) int {
	t.Helper()
	n, err := strconv.Atoi(e.GetId())
	if err != nil {
		t.Fatalf("frame id %q is not a sequence number", e.GetId())
	}
	return n
}

// TestAReliableStreamBlocksTheProducer is Invariant V and §17 row 3's second
// half. The failure it exists to prevent is not "frames arrive late" — it is
// the transcript stream from a long llm.generate filling memory because the
// consumer went to sleep and nothing told the producer to stop. A stream that
// buffers instead of blocking passes every functional test and then kills the
// process on the one long run that matters.
//
// Nothing is dropped either: Reliable means the frames the producer got to send
// are all there, in order, once the consumer comes back.
func TestAReliableStreamBlocksTheProducer(t *testing.T) {
	const total = 200
	const buffer = 8
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: buffer}

			rx, err := Stream[*fabricv0.Envelope](ctx, f, "transcript", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			tx, err := Broadcast[*fabricv0.Envelope](f, "transcript", pol)
			if err != nil {
				t.Fatal(err)
			}

			var sent atomic.Int64
			done := make(chan error, 1)
			go func() {
				for i := range total {
					if err := tx.Send(ctx, frame(i)); err != nil {
						done <- err
						return
					}
					sent.Add(1)
				}
				done <- tx.Close()
			}()

			// The consumer is asleep: nothing calls Recv. Wait for the
			// producer to stop making progress, which is what "blocked" looks
			// like from outside.
			var stable int64
			for range 40 {
				time.Sleep(50 * time.Millisecond)
				n := sent.Load()
				if n == stable {
					break
				}
				stable = n
			}
			if stable >= total {
				t.Fatalf("the producer sent all %d frames into a consumer that never read one; "+
					"the buffer grew instead of pushing back", total)
			}
			// A durable lane holds frames in two places — the receiver's buffer
			// and the transport's queue — so the bound is two buffers and not
			// one (inproc stalls at 8, JetStream at 16). What matters is that it
			// is a function of Buffer and not of how much the producer wanted
			// to send.
			if max := 2*buffer + 8; stable > int64(max) {
				t.Errorf("%d frames in flight with Buffer=%d; want at most %d", stable, buffer, max)
			}

			// The consumer wakes up. Every frame has to arrive, in order.
			for i := range total {
				v, err := rx.Recv(ctx)
				if err != nil {
					t.Fatalf("recv %d: %v (a Reliable stream lost frames)", i, err)
				}
				if got := seq(t, v); got != i {
					t.Fatalf("frame %d is %d; a Reliable stream is ordered", i, got)
				}
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("producer: %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the producer never unblocked after the consumer drained")
			}
		})
	}
}

// TestKeepLatestDeliversOnlyTheNewestFrame is §12's first row: a pad showing a
// camera does not want the frame from four seconds ago that a queue would have
// kept for it. The point is that a stalled consumer costs latency and not
// memory, so the assertion is both — the newest frame, and almost nothing
// behind it.
func TestKeepLatestDeliversOnlyTheNewestFrame(t *testing.T) {
	const total = 50
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: BestEffort, Backpressure: KeepLatest}

			rx, err := Stream[*fabricv0.Envelope](ctx, f, "cast", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			tx, err := Broadcast[*fabricv0.Envelope](f, "cast", pol)
			if err != nil {
				t.Fatal(err)
			}
			for i := range total {
				if err := tx.Send(ctx, frame(i)); err != nil {
					t.Fatalf("send %d: %v (BestEffort never blocks)", i, err)
				}
			}
			// Core NATS is fire-and-forget by definition, so "all of them have
			// been delivered" is not something the sender can be asked. This
			// settles the wire; it is not a timing dependency of the fabric.
			time.Sleep(200 * time.Millisecond)

			var reads, last int
			for {
				rctx, c := context.WithTimeout(ctx, 250*time.Millisecond)
				v, err := rx.Recv(rctx)
				c()
				if err != nil {
					break
				}
				reads++
				last = seq(t, v)
			}
			if last != total-1 {
				t.Errorf("newest frame delivered was %d, want %d", last, total-1)
			}
			// One slot means one frame survives a stall. A handful is slack for
			// frames that landed between reads; fifty would mean KeepLatest
			// became a queue.
			if reads > 3 {
				t.Errorf("a 1-slot stream yielded %d frames after a stall of %d sends", reads, total)
			}
		})
	}
}

// TestProvideStreamReachesTheCaller is the parakeet shape from §12: a task
// whose result is a stream. The caller has to be able to name the stream from
// what Submit gave it, because there is no second round trip in which to be
// told the name — that is what StreamOf(cap, id) is for.
func TestProvideStreamReachesTheCaller(t *testing.T) {
	const segments = 5
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), true)

			// The handler waits for the caller to subscribe. Without the gate
			// this test would be racing the worker on the in-process bus, where
			// a durable publish has nothing to retain it — and the race, not the
			// API, would be what the test measured.
			ready := make(chan struct{})
			err := ProvideStream(f, Capability{
				Name: "test.transcribe", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
			}, func(ctx context.Context, in *fabricv0.Envelope, out Sender[*fabricv0.Envelope]) error {
				<-ready
				for i := range segments {
					if err := out.Send(ctx, frame(i)); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			id, err := Submit(ctx, f, "test.transcribe", &fabricv0.Envelope{Id: "audio"})
			if err != nil {
				t.Fatalf("submit: %v", err)
			}
			rx, err := Stream[*fabricv0.Envelope](ctx, f, StreamOf("test.transcribe", string(id)),
				StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 16})
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			close(ready)

			for i := range segments {
				v, err := rx.Recv(ctx)
				if err != nil {
					t.Fatalf("segment %d: %v", i, err)
				}
				if got := seq(t, v); got != i {
					t.Fatalf("segment %d is %d", i, got)
				}
			}
			// The task still completes: the stream is the result, and Await is
			// how a caller learns the producer finished rather than died.
			if _, err := Await[*fabricv0.Envelope](ctx, f, id); err != nil {
				t.Fatalf("await: %v", err)
			}
		})
	}
}

// A stream is typed by its name, and nothing on the bus enforces that two
// processes agree about what a name carries. proto.Unmarshal of the wrong
// message usually succeeds and produces a plausible-looking value, so without
// the fingerprint check on every frame the type argument to Stream[T] would be
// a hope: a receiver would hand its caller silent nonsense instead of an error.
func TestAStreamRefusesFramesOfAnotherType(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
	pol := StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: 4}

	rx, err := Stream[*fabricv0.Envelope](ctx, f, "mixed", pol)
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	wrong, err := Broadcast[*fabricv0.Assign](f, "mixed", pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := wrong.Send(ctx, &fabricv0.Assign{TaskId: "T"}); err != nil {
		t.Fatal(err)
	}
	right, err := Broadcast[*fabricv0.Envelope](f, "mixed", pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := right.Send(ctx, frame(7)); err != nil {
		t.Fatal(err)
	}
	v, err := rx.Recv(ctx)
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	if got := seq(t, v); got != 7 {
		t.Fatalf("first frame is %d; the Assign was decoded as an Envelope instead of refused", got)
	}
}
