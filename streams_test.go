package fabric

import (
	"bytes"
	"context"
	"errors"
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
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
	"google.golang.org/protobuf/proto"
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
	return openStreamerAs(t, "omen", b, store)
}

// openStreamerAs names the node, because on a durable lane the node is the
// cursor's identity (consumerName): two receivers on one node share a position,
// two nodes each get their own copy of every frame.
func openStreamerAs(t *testing.T, node string, b bus.Bus, store bool) *Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	cfg := Config{
		Node: node, Bus: b, Objects: filepath.Join(dir, "objects"),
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
	const buffer int64 = 8
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: int(buffer)}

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
				// n > 0 matters: the first tick can land before the producer
				// goroutine has sent anything, and "0 frames, twice" is not a
				// blocked producer — it is a test that measured nothing and
				// then asserted every bound below was satisfied.
				if n > 0 && n == stable {
					break
				}
				stable = n
			}
			if stable == 0 {
				t.Fatal("the producer never got a frame away; nothing here is measuring backpressure")
			}
			// The bound is two buffers, so a producer that is genuinely
			// blocked got at least one buffer's worth in. Less than that is a
			// stream that stopped for some reason other than a full consumer.
			if stable < buffer {
				t.Errorf("the producer stalled after %d frames with Buffer=%d; that is not backpressure", stable, buffer)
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
			if max := 2*buffer + 8; stable > max {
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

			// And the consumer learns that it was the last frame. A caller
			// reading a transcript does not know the segment count in advance;
			// without the producer's close on the wire its only way to find
			// out is to wait out its own deadline and call that success.
			if _, err := rx.Recv(ctx); !errors.Is(err, io.EOF) {
				t.Fatalf("after the producer closed, Recv = %v, want io.EOF", err)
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
			// The memory claim, asserted where it lives: one slot, whatever
			// the wire did. Everything below is about latency.
			if got := cap(rx.(*receiver[*fabricv0.Envelope]).ch); got != 1 {
				t.Fatalf("a KeepLatest stream buffers %d frames; §12 keeps one", got)
			}

			// Core NATS is fire-and-forget by definition, so "all of them have
			// been delivered" is not something the sender can be asked. Poll
			// for the newest id instead of sleeping a fixed 200 ms: the sleep
			// was a guess that fails on a loaded machine and wastes 200 ms on
			// every other one.
			var reads, last int
			for deadline := time.Now().Add(10 * time.Second); last != total-1 && time.Now().Before(deadline); {
				rctx, c := context.WithTimeout(ctx, 100*time.Millisecond)
				v, err := rx.Recv(rctx)
				c()
				if err != nil {
					continue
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
				// The frames are fenced by the attempt that produced them, and
				// the attempt comes from the lease the worker is holding. An
				// epoch of zero would mean every retry writes into the flow as
				// an equal of the attempt it replaced.
				if worker.CallEpoch(ctx) == 0 {
					return errors.New("the handler has no lease epoch to fence its frames with")
				}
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
			// The same policy the producer uses: the bound belongs to the
			// flow, so a caller that names a different Buffer is refused
			// rather than silently rewriting the producer's.
			rx, err := Stream[*fabricv0.Envelope](ctx, f, StreamOf("test.transcribe", string(id)),
				StreamPolicy{Reliability: Reliable, Backpressure: Block})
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
			// io.EOF, not a timeout: the handler returning is the end of the
			// stream, and the caller has to be able to see that.
			if _, err := rx.Recv(ctx); !errors.Is(err, io.EOF) {
				t.Fatalf("after the handler returned, Recv = %v, want io.EOF", err)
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
	// And a frame that names no schema at all. A publisher that cannot say
	// what it is sending is not speaking this protocol, and accepting it would
	// leave the type argument to Stream[T] unchecked for exactly the peer most
	// likely to be wrong about it.
	nameless, err := proto.Marshal(&fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: "mixed", Payload: []byte("\x0a\x02no"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.bus.Publish(ctx, bus.SubjStream(f.cfg.Cell, "mixed"), nameless); err != nil {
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

// A named flow has one publisher and any number of receivers (§4, bus.SubjStream).
// That has to mean the same thing on both transports: on JetStream a work-queue
// stream refuses the second consumer outright, so the API would be fan-out on a
// laptop and one-reader-only the moment it crossed a network — Invariant VII
// with the two halves disagreeing, and nothing in a single-receiver test can
// see it. The two nodes are the point: a cursor belongs to a node, so two
// nodes are two independent readers of the same transcript.
func TestTwoNodesEachReadEveryFrame(t *testing.T) {
	const total = 5
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			b := tp.open(t)
			one := openStreamerAs(t, "omen", b, false)
			two := openStreamerAs(t, "depths-mac", b, false)
			pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8}

			rx1, err := Stream[*fabricv0.Envelope](ctx, one, "transcript", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx1.Close()
			rx2, err := Stream[*fabricv0.Envelope](ctx, two, "transcript", pol)
			if err != nil {
				t.Fatalf("a second receiver on a named flow: %v", err)
			}
			defer rx2.Close()

			tx, err := Broadcast[*fabricv0.Envelope](one, "transcript", pol)
			if err != nil {
				t.Fatal(err)
			}
			for i := range total {
				if err := tx.Send(ctx, frame(i)); err != nil {
					t.Fatalf("send %d: %v", i, err)
				}
			}
			if err := tx.Close(); err != nil {
				t.Fatal(err)
			}
			for name, rx := range map[string]Receiver[*fabricv0.Envelope]{"omen": rx1, "depths-mac": rx2} {
				for i := range total {
					v, err := rx.Recv(ctx)
					if err != nil {
						t.Fatalf("%s frame %d: %v (a flow with two readers dropped one)", name, i, err)
					}
					if got := seq(t, v); got != i {
						t.Fatalf("%s frame %d is %d", name, i, got)
					}
				}
			}
		})
	}
}

// A retry keeps the task id, so the second attempt of a streaming task
// publishes into the flow the first one already wrote — and a frame is the one
// worker-originated write with no fenced statement behind it (§13.1 item 2 one
// level down). Without the epoch on the frame the caller reads the two attempts
// concatenated and cannot tell: a transcript that is silently part of one run
// and part of another is worse than a failed one.
func TestARetriedAttemptSupersedesTheFramesItReplaced(t *testing.T) {
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8}

			rx, err := Stream[*fabricv0.Envelope](ctx, f, "transcript", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()

			// Attempt 1 emits two segments and then loses its lease: it never
			// closes the stream, because a failed attempt's frames are void.
			lost, err := broadcast[*fabricv0.Envelope](f, "transcript", pol, 1)
			if err != nil {
				t.Fatal(err)
			}
			for i := range 2 {
				if err := lost.Send(ctx, frame(i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := lost.discard(); err != nil {
				t.Fatal(err)
			}
			// Attempt 2 runs the same task from the top.
			won, err := broadcast[*fabricv0.Envelope](f, "transcript", pol, 2)
			if err != nil {
				t.Fatal(err)
			}
			if err := won.Send(ctx, frame(100)); err != nil {
				t.Fatal(err)
			}
			if err := won.Close(); err != nil {
				t.Fatal(err)
			}

			// Wait for the winner's end-of-stream to be processed: everything
			// attempt 1 published is behind it on the same ordered lane, so
			// this is the point at which the fence has had its chance to act.
			r := rx.(*receiver[*fabricv0.Envelope])
			select {
			case <-r.done:
			case <-ctx.Done():
				t.Fatal("the winning attempt's close never arrived")
			}
			var got []int
			for {
				v, err := rx.Recv(ctx)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, seq(t, v))
			}
			if len(got) != 1 || got[0] != 100 {
				t.Fatalf("the caller read %v; want only the winning attempt's [100] — "+
					"a superseded attempt's frames reached the caller", got)
			}
		})
	}
}

// Reliable backpressure is a delivery callback that does not return until the
// application has a slot, which is exactly what makes JetStream re-offer the
// frame once the stall passes AckWait. Redelivery is the transport keeping its
// promise; handing it to the caller twice is this layer breaking one, and for a
// token stream it means the model appears to repeat itself.
//
// Driven through deliver rather than by stalling a real consumer past a 30 s
// AckWait: the redelivery is the transport's behaviour, already the server's
// business, and the thing that has to be right here is what this receiver does
// with a position it has already accepted.
func TestARedeliveredFrameIsNotDeliveredTwice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8}

	rx, err := Stream[*fabricv0.Envelope](ctx, f, "transcript", pol)
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	r := rx.(*receiver[*fabricv0.Envelope])

	wire := func(i int) []byte {
		body, err := proto.Marshal(frame(i))
		if err != nil {
			t.Fatal(err)
		}
		b, err := proto.Marshal(&fabricv0.Envelope{
			Kind: fabricv0.Kind_STREAM, Capability: "transcript", SchemaFp: r.fp, Payload: body,
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, m := range []bus.Msg{
		{Data: wire(0), Seq: 1},
		{Data: wire(1), Seq: 2},
		{Data: wire(1), Seq: 2}, // the server re-offering an un-acked frame
		{Data: wire(2), Seq: 3},
	} {
		if err := r.deliver(m); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []int{0, 1, 2} {
		v, err := rx.Recv(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := seq(t, v); got != want {
			t.Fatalf("frame %d, want %d: a redelivery was handed to the caller as a new frame", got, want)
		}
	}
	rctx, c := context.WithTimeout(ctx, 100*time.Millisecond)
	defer c()
	if v, err := rx.Recv(rctx); err == nil {
		t.Fatalf("a fourth frame (%d) arrived from three distinct positions", seq(t, v))
	}
}

// §12's BestEffort rows are the cast: droppable by policy, at frame rate. A
// spill there would turn every oversized access unit into a permanent CAS file
// plus an object-store entry that nothing evicts — durable artefacts produced
// by the one stream whose frames are worthless a moment later. The frames
// themselves still have to arrive whole.
func TestABestEffortFrameIsNeverWrittenToTheCAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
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
	au := bytes.Repeat([]byte("f"), object.MaxInline+1)
	if err := tx.Send(ctx, &fabricv0.Envelope{Id: "0", Payload: au}); err != nil {
		t.Fatal(err)
	}
	v, err := rx.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v.GetPayload(), au) {
		t.Fatalf("frame carried %d bytes, want %d", len(v.GetPayload()), len(au))
	}
	names, err := f.obj.Hashes()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Errorf("a cast wrote %d objects into the CAS; nothing evicts them", len(names))
	}
}

// Invariant VIII with the branch intact: §4.2 gives CANCELLED and TIMEOUT
// different codes and different Retryable defaults, and a caller that gave up
// on purpose must not be told to try again.
func TestRecvTellsACancelledCallerFromALateOne(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
	rx, err := Stream[*fabricv0.Envelope](ctx, f, "quiet",
		StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()

	cctx, stop := context.WithCancel(ctx)
	stop()
	var fe *Error
	if _, err := rx.Recv(cctx); !errors.As(err, &fe) || fe.Code != ErrCancelled.Code {
		t.Fatalf("a cancelled Recv = %v, want %s", err, ErrCancelled.Code)
	}
	dctx, done := context.WithTimeout(ctx, time.Millisecond)
	defer done()
	if _, err := rx.Recv(dctx); !errors.As(err, &fe) || fe.Code != ErrTimeout.Code || !fe.Retryable {
		t.Fatalf("a Recv that ran out of time = %v, want a retryable %s", err, ErrTimeout.Code)
	}
}
