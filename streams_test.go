package fabric

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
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

// openStreamerAs names the node, because the node is half of every subject and
// of every worker id. It is deliberately not the identity of a durable cursor:
// see consumerName.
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

// gatedStreamBus makes the send/close ordering deterministic without relying on
// scheduler timing. It blocks exactly the first durable publication, which lets
// the test start Close while Send is still in flight.
type gatedStreamBus struct {
	bus.Bus
	entered  chan struct{}
	release  chan struct{}
	blockOne atomic.Bool
	failEOS  atomic.Bool
	mu       sync.Mutex
}

func (b *gatedStreamBus) DurablePublish(ctx context.Context, subject string, data []byte) error {
	var env fabricv0.Envelope
	_ = proto.Unmarshal(data, &env)
	if b.blockOne.CompareAndSwap(true, false) {
		close(b.entered)
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if env.GetStreamEnd() && b.failEOS.Load() {
		return errors.New("injected terminal publication failure")
	}
	return b.Bus.DurablePublish(ctx, subject, data)
}

// A successful Send and a concurrent Close are one critical section. Close may
// not publish EOS ahead of the frame whose Send had already entered, and the
// sender must still be usable when an EOS publication fails transiently.
func TestStreamSendAndCloseAreSerialized(t *testing.T) {
	b := &gatedStreamBus{Bus: inproc.New(), entered: make(chan struct{}), release: make(chan struct{})}
	b.blockOne.Store(true)
	f := openStreamer(t, b, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 4}
	rx, err := Stream[*fabricv0.Envelope](ctx, f, "serialized", pol)
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	tx, err := Broadcast[*fabricv0.Envelope](f, "serialized", pol)
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- tx.Send(ctx, frame(1)) }()
	select {
	case <-b.entered:
	case <-ctx.Done():
		t.Fatal("Send never entered the transport")
	}
	closed := make(chan error, 1)
	go func() { closed <- tx.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while Send was still publishing", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(b.release)
	if err := <-sent; err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	v, err := rx.Recv(ctx)
	if err != nil || seq(t, v) != 1 {
		t.Fatalf("first receive = %v, %v; EOS overtook an in-flight Send", v, err)
	}
	if _, err := rx.Recv(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("after serialized Send/Close Recv = %v, want io.EOF", err)
	}
}

func TestStreamCloseFailureIsRetryable(t *testing.T) {
	b := &gatedStreamBus{Bus: inproc.New(), entered: make(chan struct{}), release: make(chan struct{})}
	f := openStreamer(t, b, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 4}
	rx, err := Stream[*fabricv0.Envelope](ctx, f, "retry-close", pol)
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	tx, err := Broadcast[*fabricv0.Envelope](f, "retry-close", pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Send(ctx, frame(7)); err != nil {
		t.Fatal(err)
	}
	b.failEOS.Store(true)
	if err := tx.Close(); err == nil {
		t.Fatal("Close succeeded despite an injected terminal publication failure")
	}
	// The failed Close did not mark the sender terminal. Clear the transport
	// fault and retry the same operation; a sender marked closed before publish
	// would make this return nil while leaving the receiver waiting forever.
	b.failEOS.Store(false)
	if err := tx.Close(); err != nil {
		t.Fatalf("retry Close: %v", err)
	}
	if _, err := rx.Recv(ctx); err != nil {
		t.Fatalf("frame after retryable Close: %v", err)
	}
	if _, err := rx.Recv(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("after retryable Close Recv = %v, want io.EOF", err)
	}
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
			var last int
			for deadline := time.Now().Add(10 * time.Second); last != total-1 && time.Now().Before(deadline); {
				rctx, c := context.WithTimeout(ctx, 100*time.Millisecond)
				v, err := rx.Recv(rctx)
				c()
				if err != nil {
					continue
				}
				last = seq(t, v)
			}
			if last != total-1 {
				t.Errorf("newest frame delivered was %d, want %d", last, total-1)
			}
			// Those two are the whole of §12's row: one slot, and the frame in
			// it is the newest. A one-slot buffer that kept the *older* frame
			// would still deliver 50 frames in order and end on 49 only if it
			// never had to drop one — with the reader asleep for all 50 sends
			// it drops 49 of them, so last == 49 is exactly the claim that the
			// arriving frame evicts the waiting one.
			//
			// There used to be a third assertion, a cap on how many frames the
			// poll loop saw in total. It measured the runtime, not the policy:
			// core NATS hands all 50 frames to the client's pending queue at
			// once and the delivery goroutine drains them into the channel
			// *while* the loop reads, so the count was decided by preemption
			// and the test failed on a loaded box with nothing changed under it.
		})
	}
}

// TestProvideStreamReachesTheCaller is the parakeet shape from §12: a task
// whose result is a stream. The caller has to be able to name the stream from
// what Submit gave it, because there is no second round trip in which to be
// told the name — that is what StreamOf(cap, id) is for.
//
// The caller subscribes *after* Submit, with a real delay in between, because
// that is the only order §4 gives it: Submit returns before the task is even
// placed. A Reliable lane is interest-retained on both transports, so a frame
// published before the read end exists is gone — and the handler has to wait
// for its caller rather than race it. This test used to close a channel from
// the caller's goroutine to hold the handler back, which meant the ordering the
// API actually has was the one thing it did not exercise.
func TestProvideStreamReachesTheCaller(t *testing.T) {
	const segments = 5
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), true)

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
			// Long enough for the worker to have been assigned and entered the
			// handler. Nothing here coordinates with it: the point is that a
			// caller which is slow to subscribe still gets the whole
			// transcript.
			time.Sleep(200 * time.Millisecond)
			// A buffer of the caller's own, deliberately different from the 64
			// ProvideStream declares. §4.1 gives every caller a Buffer field
			// and the read end's is a local channel — a receiver that had to
			// agree with the producer about a number would fail here with
			// ErrStreamBound on NATS and succeed on inproc, which is Invariant
			// VII broken in the direction hardest to debug.
			rx, err := Stream[*fabricv0.Envelope](ctx, f, StreamOf("test.transcribe", string(id)),
				StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()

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

// completeGateStreamBus observes terminal frames and pauses the task Complete
// request. That makes the handler-return/commit-ACK window deterministic: EOS
// must not cross the bus while Complete is still undecided.
type completeGateStreamBus struct {
	*inproc.Bus
	completeEntered chan struct{}
	releaseComplete chan struct{}
	rejectComplete  bool
	completeOnce    sync.Once
	eos             atomic.Int32
}

func (b *completeGateStreamBus) Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	if !strings.Contains(subject, ".task.complete.") {
		return b.Bus.Request(ctx, subject, data, timeout)
	}
	b.completeOnce.Do(func() { close(b.completeEntered) })
	select {
	case <-b.releaseComplete:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if b.rejectComplete {
		return proto.Marshal(&fabricv0.Error{Code: ErrLeaseLost.Code, Retryable: true})
	}
	// On the happy path the real coordinator applies and ACKs the fenced
	// Complete; this wrapper delays it but does not synthesize success.
	return b.Bus.Request(ctx, subject, data, timeout)
}

func (b *completeGateStreamBus) DurablePublish(ctx context.Context, subject string, data []byte) error {
	var env fabricv0.Envelope
	if proto.Unmarshal(data, &env) == nil && env.GetStreamEnd() {
		b.eos.Add(1)
	}
	return b.Bus.DurablePublish(ctx, subject, data)
}

func TestProvideStreamPublishesEOSOnlyAfterSuccessfulCompleteAck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reject bool
	}{
		{"happy commit", false},
		{"lost before commit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			b := &completeGateStreamBus{
				Bus:             inproc.New(),
				completeEntered: make(chan struct{}),
				releaseComplete: make(chan struct{}),
				rejectComplete:  tc.reject,
			}
			f := openStreamer(t, b, true)
			if err := ProvideStream(f, Capability{
				Name: "test.commit-stream", Idempotent: true,
			}, func(ctx context.Context, _ *fabricv0.Envelope, out Sender[*fabricv0.Envelope]) error {
				return out.Send(ctx, frame(1))
			}); err != nil {
				t.Fatal(err)
			}
			id, err := Submit(ctx, f, "test.commit-stream", &fabricv0.Envelope{Id: "input"})
			if err != nil {
				t.Fatal(err)
			}
			rx, err := Stream[*fabricv0.Envelope](ctx, f, StreamOf("test.commit-stream", string(id)),
				StreamPolicy{Reliability: Reliable, Backpressure: Block})
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			if _, err := rx.Recv(ctx); err != nil {
				t.Fatalf("stream frame: %v", err)
			}
			select {
			case <-b.completeEntered:
			case <-ctx.Done():
				t.Fatal("Complete did not reach gate")
			}
			if got := b.eos.Load(); got != 0 {
				t.Fatalf("EOS publications before Complete ACK = %d, want 0", got)
			}
			close(b.releaseComplete)

			deadline := time.Now().Add(time.Second)
			for f.w.Ledger().Held() != 0 && time.Now().Before(deadline) {
				runtime.Gosched()
			}
			if held := f.w.Ledger().Held(); held != 0 {
				t.Fatalf("attempt still held after Complete decision: %d", held)
			}
			if tc.reject {
				if got := b.eos.Load(); got != 0 {
					t.Fatalf("lost attempt published %d EOS frames, want 0", got)
				}
				return
			}
			deadline = time.Now().Add(time.Second)
			for b.eos.Load() == 0 && time.Now().Before(deadline) {
				runtime.Gosched()
			}
			if got := b.eos.Load(); got != 1 {
				t.Fatalf("EOS publications after successful Complete ACK = %d, want 1", got)
			}
		})
	}
}

func TestProvideStreamRefusesCommandLaneWithCodedError(t *testing.T) {
	f := openStreamer(t, inproc.New(), false)
	if err := ProvideStream(f, Capability{Name: "test.command-stream"},
		func(context.Context, *fabricv0.Envelope, Sender[*fabricv0.Envelope]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, err := Do[*fabricv0.Envelope](t.Context(), f, "test.command-stream", &fabricv0.Envelope{})
	var coded *Error
	if !errors.As(err, &coded) || coded.Code != ErrSchemaMismatch.Code {
		t.Fatalf("streaming Command = %v, want coded %s", err, ErrSchemaMismatch.Code)
	}
}

// A stream is typed by its name, and nothing on the bus enforces that two
// processes agree about what a name carries. proto.Unmarshal of the wrong
// message usually succeeds and produces a plausible-looking value, so without
// the fingerprint check on every frame the type argument to Stream[T] would be
// a hope: a receiver would hand its caller silent nonsense instead of an error.
//
// And the refusal has to reach the caller. A frame this receiver will not
// decode was previously refused to the *transport* and nowhere else — NATS
// naked it five times and dropped it, inproc logged it — so the caller read a
// hole in a Reliable transcript with no error at all. The disagreement is
// permanent (a publisher's type does not change on redelivery), so it ends the
// stream rather than being retried.
func TestAStreamRefusesFramesOfAnotherType(t *testing.T) {
	pol := StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: 4}
	for _, tc := range []struct {
		name    string
		publish func(t *testing.T, ctx context.Context, f *Fabric, stream string)
	}{
		{"another message type", func(t *testing.T, ctx context.Context, f *Fabric, stream string) {
			wrong, err := Broadcast[*fabricv0.Assign](f, stream, pol)
			if err != nil {
				t.Fatal(err)
			}
			if err := wrong.Send(ctx, &fabricv0.Assign{TaskId: "T"}); err != nil {
				t.Fatal(err)
			}
		}},
		// A publisher that cannot say what it is sending is not speaking this
		// protocol, and accepting it would leave the type argument to Stream[T]
		// unchecked for exactly the peer most likely to be wrong about it.
		{"no schema at all", func(t *testing.T, ctx context.Context, f *Fabric, stream string) {
			nameless, err := proto.Marshal(&fabricv0.Envelope{
				Kind: fabricv0.Kind_STREAM, Capability: stream, Payload: []byte("\x0a\x02no"),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := f.bus.Publish(ctx, bus.SubjStream(f.cfg.Cell, stream), nameless); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			f := openStreamer(t, inproc.New(), false)

			rx, err := Stream[*fabricv0.Envelope](ctx, f, "mixed", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			tc.publish(t, ctx, f, "mixed")

			v, err := rx.Recv(ctx)
			if err == nil {
				t.Fatalf("the receiver decoded the frame as an Envelope (%v) instead of refusing it", v)
			}
			var fe *Error
			if !errors.As(err, &fe) || fe.Code != ErrSchemaMismatch.Code {
				t.Fatalf("Recv = %v, want %s: a frame this receiver will not decode is a hole in the "+
					"transcript, and the caller has to be told about it", err, ErrSchemaMismatch.Code)
			}
			if fe.Retryable {
				t.Error("a schema disagreement is permanent; a retryable code makes the caller re-open forever")
			}
		})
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
	// The second receiver is on another node in the first case and on this one
	// in the second. The same-node case is the ordinary one — two goroutines of
	// a single fabricd reading one named flow — and it was the broken one: the
	// durable cursor was keyed on (node, stream), so both receivers bound to
	// one consumer and JetStream gave each of them about half the frames, with
	// no error on either side, while bus/inproc gave both of them everything.
	for _, node := range []string{"depths-mac", "omen"} {
		t.Run(node, func(t *testing.T) {
			twoReceiversEachReadEveryFrame(t, node, total)
		})
	}
}

func twoReceiversEachReadEveryFrame(t *testing.T, node string, total int) {
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			b := tp.open(t)
			one := openStreamerAs(t, "omen", b, false)
			two := openStreamerAs(t, node, b, false)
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
			for name, rx := range map[string]Receiver[*fabricv0.Envelope]{"first": rx1, "second": rx2} {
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
//
// The three cases are the three positions a consumer can be in when the fence
// fires, and they need different answers: nothing read yet (drop the loser's
// frames quietly), something already read (there is nothing to drop, so say so
// out loud), and the loser still publishing after the winner (drop again).
func TestARetriedAttemptSupersedesTheFramesItReplaced(t *testing.T) {
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8}

			// A consumer that had not read yet reads the winner's transcript
			// and only that: the loser's frames were still in the buffer when
			// the fence fired, so they can be thrown away silently.
			t.Run("a consumer behind the fence", func(t *testing.T) {
				rx, err := Stream[*fabricv0.Envelope](ctx, f, "behind", pol)
				if err != nil {
					t.Fatal(err)
				}
				defer rx.Close()

				// Attempt 1 emits two segments and then loses its lease: it
				// never closes the stream, because a failed attempt's frames
				// are void.
				lost, err := broadcast[*fabricv0.Envelope](f, "behind", pol, 1)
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
				won, err := broadcast[*fabricv0.Envelope](f, "behind", pol, 2)
				if err != nil {
					t.Fatal(err)
				}
				if err := won.Send(ctx, frame(100)); err != nil {
					t.Fatal(err)
				}
				if err := won.Close(); err != nil {
					t.Fatal(err)
				}

				// Wait for the winner's end-of-stream to be processed:
				// everything attempt 1 published is behind it on the same
				// ordered lane, so this is the point at which the fence has had
				// its chance to act.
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

			// The case the drain cannot cover, and the one a token stream is
			// always in: the consumer keeps up, so by the time the fence fires
			// the buffer is empty and there is nothing left to void. Dropping
			// the loser's frames then leaves the caller holding a prefix of a
			// dead attempt followed by a whole live one — the two attempts
			// concatenated, which is the exact corruption the epoch is on the
			// frame to prevent. So it is said out loud: the prefix is void and
			// this stream is over.
			t.Run("a consumer that kept up", func(t *testing.T) {
				rx, err := Stream[*fabricv0.Envelope](ctx, f, "keepup", pol)
				if err != nil {
					t.Fatal(err)
				}
				defer rx.Close()
				lost, err := broadcast[*fabricv0.Envelope](f, "keepup", pol, 1)
				if err != nil {
					t.Fatal(err)
				}
				for i := range 2 {
					if err := lost.Send(ctx, frame(i)); err != nil {
						t.Fatal(err)
					}
				}
				for i := range 2 {
					v, err := rx.Recv(ctx)
					if err != nil {
						t.Fatalf("segment %d: %v", i, err)
					}
					if got := seq(t, v); got != i {
						t.Fatalf("segment %d is %d", i, got)
					}
				}
				if err := lost.discard(); err != nil {
					t.Fatal(err)
				}

				won, err := broadcast[*fabricv0.Envelope](f, "keepup", pol, 2)
				if err != nil {
					t.Fatal(err)
				}
				if err := won.Send(ctx, frame(100)); err != nil {
					t.Fatal(err)
				}
				v, err := rx.Recv(ctx)
				if err == nil {
					t.Fatalf("the caller read frame %d straight after a superseded prefix; "+
						"the two attempts were concatenated with nothing said", seq(t, v))
				}
				var fe *Error
				if !errors.As(err, &fe) || fe.Code != ErrLeaseLost.Code {
					t.Fatalf("Recv after the fence = %v, want %s", err, ErrLeaseLost.Code)
				}
				if !fe.Retryable {
					t.Error("a superseded stream is retryable: the winning attempt is running and its transcript can be re-read")
				}
			})

			// And the live half of the fence: the loser is still publishing
			// after the winner's first frame has been read. Nothing is buffered
			// to drain here — the frame arrives at a receiver already past it —
			// so only the epoch comparison keeps it out of the transcript.
			t.Run("a loser still publishing", func(t *testing.T) {
				rx, err := Stream[*fabricv0.Envelope](ctx, f, "straggler", pol)
				if err != nil {
					t.Fatal(err)
				}
				defer rx.Close()
				won, err := broadcast[*fabricv0.Envelope](f, "straggler", pol, 2)
				if err != nil {
					t.Fatal(err)
				}
				if err := won.Send(ctx, frame(100)); err != nil {
					t.Fatal(err)
				}
				v, err := rx.Recv(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if got := seq(t, v); got != 100 {
					t.Fatalf("first frame is %d, want the winner's 100", got)
				}
				// The abandoned attempt has not noticed yet: it emits again
				// and then finishes, which publishes an end-of-stream. That
				// terminator is the dangerous one — a receiver that honoured
				// it would hand the caller io.EOF for a transcript that is
				// still being written, and io.EOF cannot be taken back. It
				// carries the loser's epoch for exactly that reason.
				lost, err := broadcast[*fabricv0.Envelope](f, "straggler", pol, 1)
				if err != nil {
					t.Fatal(err)
				}
				if err := lost.Send(ctx, frame(500)); err != nil {
					t.Fatal(err)
				}
				if err := lost.Close(); err != nil {
					t.Fatal(err)
				}
				if err := won.Send(ctx, frame(101)); err != nil {
					t.Fatal(err)
				}
				if err := won.Close(); err != nil {
					t.Fatal(err)
				}
				// The lane is ordered, so the straggler and its terminator are
				// both ahead of the winner's next frame: if either were going
				// to reach the caller it would reach it before 101 does.
				v, err = rx.Recv(ctx)
				if err != nil {
					t.Fatalf("Recv = %v; the loser's end-of-stream closed a live transcript", err)
				}
				if got := seq(t, v); got != 101 {
					t.Fatalf("second frame is %d, want the winner's 101 — a superseded attempt appended to a live transcript", got)
				}
				if _, err := rx.Recv(ctx); !errors.Is(err, io.EOF) {
					t.Fatalf("after the winner closed, Recv = %v, want io.EOF", err)
				}
			})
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

// §12's BestEffort lane does not spill (the test above), so a frame bigger than
// the transport's own maximum payload is simply refused — and what the refusal
// says decides what a cast does with it. Every unclassified transport failure
// used to become a retryable TIMEOUT, so halgw would re-offer one oversized
// access unit forever instead of dropping it and sending the next: the one
// stream whose frames are worthless a moment later, wedged on the worst of
// them. §4.2's Retryable is what a caller loops on, so a permanent refusal has
// to be permanent here.
func TestAFrameTheWireCannotCarryIsRefusedPermanently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	f := openStreamer(t, b, false)

	tx, err := Broadcast[*fabricv0.Envelope](f, "cast", StreamPolicy{
		Reliability: BestEffort, Backpressure: KeepLatest,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Over the server's 1 MiB default max_payload, and nothing in a BestEffort
	// frame's path will turn it into a reference.
	err = tx.Send(ctx, &fabricv0.Envelope{Id: "0", Payload: bytes.Repeat([]byte("f"), 2<<20)})
	if err == nil {
		t.Fatal("a frame over the transport's maximum payload was accepted")
	}
	var fe *Error
	if !errors.As(err, &fe) {
		t.Fatalf("Send = %v, want a coded *Error (Invariant VIII)", err)
	}
	if fe.Retryable {
		t.Errorf("%s is retryable; re-sending cannot make a frame smaller, and a cast that "+
			"loops on it stops delivering the frames that would have fit", fe.Code)
	}
}

// A frame the receiver could not fetch or decode ends the stream. Naking it
// instead loses the Reliable lane's two promises at once: r.seq only moves on
// success, so by the time the transport re-offered this frame the frames behind
// it would have been accepted and it would be discarded as a duplicate — a
// frame lost *and* the rest delivered out of order, silently, on the lane whose
// whole point is that neither happens.
func TestAFrameThatCannotBeFetchedEndsTheStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)

	rx, err := Stream[*fabricv0.Envelope](ctx, f, "transcript",
		StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	r := rx.(*receiver[*fabricv0.Envelope])

	// A well-formed frame that names an object no CAS on this node holds: the
	// shape a spilled frame has when its object never arrived.
	missing := object.Address([]byte("never stored"))
	env, err := proto.Marshal(&fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: "transcript", SchemaFp: r.fp, PayloadRef: missing,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.deliver(bus.Msg{Data: env, Seq: 1}); err != nil {
		t.Fatalf("deliver returned %v; naking a frame that will never resolve stalls the lane", err)
	}
	if _, err := rx.Recv(ctx); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Recv = %v; a frame the receiver dropped was reported as a clean end of stream", err)
	}
}

// limitedBus is the in-process bus with §12's durable-lane admin bolted on: it
// answers bus.Limits so the fabric takes the same code path it takes on
// JetStream, and records what it was asked to delete. The declarations
// themselves are no-ops because inproc has no queue to bound — a DurablePublish
// there is handed straight to the subscriber.
type limitedBus struct {
	*inproc.Bus
	removed     chan string
	failLimits  atomic.Int32
	failRemoves atomic.Int32
	removeCalls atomic.Int32
}

func (b *limitedBus) LimitStream(context.Context, string, int) error {
	if b.failLimits.Add(-1) >= 0 {
		return errors.New("transient limit failure")
	}
	b.failLimits.Store(0)
	return nil
}
func (b *limitedBus) BindStream(context.Context, string) error { return nil }
func (b *limitedBus) RemoveStream(_ context.Context, subject string) error {
	b.removeCalls.Add(1)
	if b.failRemoves.Add(-1) >= 0 {
		return errors.New("transient remove failure")
	}
	b.failRemoves.Store(0)
	select {
	case b.removed <- subject:
	default:
	}
	return nil
}

func TestFailedStreamSetupDoesNotInvalidatePredecessorCleanup(t *testing.T) {
	restore := streamRetention
	streamRetention = 10 * time.Millisecond
	t.Cleanup(func() { streamRetention = restore })
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 2)}
	f := openStreamer(t, b, false)
	name := "failed-retry-setup"
	old, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 1)
	if err != nil {
		t.Fatal(err)
	}
	b.failLimits.Store(1)
	if _, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 2); err == nil {
		t.Fatal("retry setup unexpectedly succeeded")
	}
	f.removeStreamLater(name, true, old.generation)
	select {
	case <-b.removed:
	case <-time.After(5 * time.Second):
		t.Fatal("failed retry setup invalidated the predecessor's cleanup generation")
	}
}

func TestFirstGenerationSetupFailureDoesNotLeakRegistryEntry(t *testing.T) {
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 1)}
	f := openStreamer(t, b, false)
	name := "first-setup-failure"
	b.failLimits.Store(1)
	if _, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 1); err == nil {
		t.Fatal("first setup unexpectedly succeeded")
	}
	if _, ok := streamGenerations.Load(streamGenerationKey{f: f, name: name}); ok {
		t.Fatal("failed first stream setup remained in the generation registry")
	}
}

func TestStreamCleanupRetriesATransientTransportFailure(t *testing.T) {
	restore := streamRetention
	streamRetention = 10 * time.Millisecond
	t.Cleanup(func() { streamRetention = restore })
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 2)}
	f := openStreamer(t, b, false)
	name := "cleanup-retry"
	out, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 1)
	if err != nil {
		t.Fatal(err)
	}
	b.failRemoves.Store(1)
	f.removeStreamLater(name, true, out.generation)
	select {
	case <-b.removed:
	case <-time.After(5 * time.Second):
		t.Fatal("stream cleanup did not retry a transient RemoveStream failure")
	}
	if got := b.removeCalls.Load(); got < 2 {
		t.Fatalf("RemoveStream calls = %d, want at least 2", got)
	}
	if _, ok := streamGenerations.Load(streamGenerationKey{f: f, name: name}); ok {
		t.Fatal("successfully removed stream remained in the generation registry")
	}
}

// A per-call stream is named after the task, so a fabric that never deletes one
// accumulates a durable lane and a durable consumer for every streaming task it
// has ever run — the server's disk decides when it stops accepting work, and
// nothing in a functional test of the stream can see it. The teardown is what
// keeps §12's Reliable row usable for more than one call.
func TestAFinishedStreamIsDeletedFromTheTransport(t *testing.T) {
	restore := streamTeardown
	streamTeardown = 20 * time.Millisecond
	t.Cleanup(func() { streamTeardown = restore })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 4)}
	f := openStreamer(t, b, true)

	if err := ProvideStream(f, Capability{
		Name: "test.transcribe", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope, out Sender[*fabricv0.Envelope]) error {
		return out.Send(ctx, frame(0))
	}); err != nil {
		t.Fatal(err)
	}
	id, err := Submit(ctx, f, "test.transcribe", &fabricv0.Envelope{Id: "audio"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	name := StreamOf("test.transcribe", string(id))
	rx, err := Stream[*fabricv0.Envelope](ctx, f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	if _, err := rx.Recv(ctx); err != nil {
		t.Fatalf("segment: %v", err)
	}

	want := bus.SubjStream(f.cfg.Cell, name)
	select {
	case got := <-b.removed:
		if got != want {
			t.Fatalf("the fabric deleted %q; the finished call's stream is %q", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the finished call's stream was never deleted; a streaming fabric leaks one lane per task")
	}
}

func TestAFailedStreamIsEventuallyDeletedFromTheTransport(t *testing.T) {
	restore := streamRetention
	streamRetention = 20 * time.Millisecond
	t.Cleanup(func() { streamRetention = restore })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 4)}
	f := openStreamer(t, b, true)
	if err := ProvideStream(f, Capability{
		Name: "test.transcribe", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(context.Context, *fabricv0.Envelope, Sender[*fabricv0.Envelope]) error {
		return errors.New("producer failed before terminal frame")
	}); err != nil {
		t.Fatal(err)
	}
	id, err := Submit(ctx, f, "test.transcribe", &fabricv0.Envelope{Id: "audio"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	name := StreamOf("test.transcribe", string(id))
	rx, err := Stream[*fabricv0.Envelope](ctx, f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	if _, err := Await[*fabricv0.Envelope](ctx, f, id); err == nil {
		t.Fatal("failed streaming task unexpectedly succeeded")
	}
	want := bus.SubjStream(f.cfg.Cell, name)
	select {
	case got := <-b.removed:
		if got != want {
			t.Fatalf("the fabric deleted %q; the failed call's stream is %q", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the failed call's stream was never deleted")
	}
}

func TestAnOldAttemptCannotDeleteARetryStreamWhenCleanupStartsLate(t *testing.T) {
	restore := streamRetention
	streamRetention = 10 * time.Millisecond
	t.Cleanup(func() { streamRetention = restore })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 4)}
	f := openStreamer(t, b, false)
	name := "retry-generation"
	old, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 1)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := broadcast[*fabricv0.Envelope](f, name,
		StreamPolicy{Reliability: Reliable, Backpressure: Block}, 2)
	if err != nil {
		t.Fatal(err)
	}
	// The predecessor only returns after the retry opened. Cleanup must use the
	// generation captured by its sender, not sample the retry's current one.
	f.removeStreamLater(name, true, old.generation)
	select {
	case got := <-b.removed:
		t.Fatalf("old attempt deleted retry lane %q", got)
	case <-time.After(5 * streamRetention):
	}

	f.removeStreamLater(name, true, retry.generation)
	select {
	case <-b.removed:
	case <-ctx.Done():
		t.Fatalf("current generation was never removed: %v", ctx.Err())
	}
	if _, ok := streamGenerations.Load(streamGenerationKey{f: f, name: name}); ok {
		t.Fatal("finished stream generation remained in the registry")
	}
}

// Open with a Store starts a coordinator, and §13.1 gives a cell exactly one.
// It used to take the role by starting: no lease, so coord_epoch 0 on every
// Assign, which is allowed only on the premise that "Open is one process with
// one coordinator by construction". That stops being true the moment Config.Bus
// is a shared transport — two coordinators place onto one cell and Invariant XV
// fences neither, because a worker refuses only an epoch *below* its high-water
// mark, and 0 is below nothing.
//
// So Open claims the same lease cmd/fabricd claims, on the same key, and
// leadership is decided by the KV's CAS rather than by which process started
// first.
func TestOpenLeadsACellOnlyByHoldingItsLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Not *inproc.Bus: a private in-process bus has no other coordinator on it
	// by construction, and that is the case Open is allowed to assume.
	b := &limitedBus{Bus: inproc.New(), removed: make(chan string, 1)}
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))

	now := time.Now()
	rec, err := json.Marshal(bus.CellRecord{Owner: "fabricd", Epoch: 7, Until: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(ctx, bus.KeyCoord("home"), rec); err != nil {
		t.Fatal(err)
	}
	open := func(t *testing.T) error {
		dir := t.TempDir()
		f, err := Open(ctx, Config{
			Node: "omen", Bus: b, Store: filepath.Join(dir, "fabric.db"),
			Objects: filepath.Join(dir, "objects"), Log: quiet,
			Now: func() time.Time { return now },
		})
		if f != nil {
			t.Cleanup(func() { f.Close() })
		}
		return err
	}
	err = open(t)
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != ErrStaleCoordinator.Code {
		t.Fatalf("Open onto a cell fabricd already leads = %v, want %s", err, ErrStaleCoordinator.Code)
	}

	// And the other half, so the refusal cannot be "Open never works on a
	// shared bus": a lease whose holder is gone is not a coordinator.
	dead, err := json.Marshal(bus.CellRecord{Owner: "fabricd", Epoch: 7, Until: now.Add(-time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	e, err := b.Get(ctx, bus.KeyCoord("home"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Update(ctx, bus.KeyCoord("home"), dead, e.Revision); err != nil {
		t.Fatal(err)
	}
	if err := open(t); err != nil {
		t.Fatalf("Open onto a cell whose coordinator's lease expired = %v, want success", err)
	}

	// And that Open took the lease rather than merely finding it free. Two
	// Opens racing an empty key is the case refusing alone never covered: both
	// find nothing, both lead, and both stamp coord_epoch 0, which no worker
	// can tell apart (Invariant XV fences only a *lower* epoch).
	e, err = b.Get(ctx, bus.KeyCoord("home"))
	if err != nil {
		t.Fatal(err)
	}
	var held bus.CellRecord
	if err := json.Unmarshal(e.Value, &held); err != nil {
		t.Fatal(err)
	}
	if held.Epoch <= 7 {
		t.Errorf("coord epoch after a takeover = %d, want above the 7 the dead holder had", held.Epoch)
	}
	if !strings.HasPrefix(held.Owner, "omen/") {
		t.Errorf("coord owner = %q, want this node's; the lease was not claimed", held.Owner)
	}
	if !now.Before(held.Until) {
		t.Errorf("the claimed lease is already expired at %v", held.Until)
	}
	// Which the next Open now loses to, without anybody having written the key
	// by hand.
	err = open(t)
	if !errors.As(err, &fe) || fe.Code != ErrStaleCoordinator.Code {
		t.Fatalf("a second Open against the coordinator the first one became = %v, want %s",
			err, ErrStaleCoordinator.Code)
	}
}

// A receiver that closed itself must not report io.EOF. End-of-stream is the
// *producer* saying the transcript is whole — that is what stream_end was added
// to the wire for — and a reader that gave up on its own deadline would
// otherwise record a truncated transcript as a complete one, which is the
// failure the Reliable lane exists to rule out.
func TestClosingAReceiverIsNotEndOfStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
	rx, err := Stream[*fabricv0.Envelope](ctx, f, "quiet",
		StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := rx.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = rx.Recv(ctx)
	if errors.Is(err, io.EOF) {
		t.Fatal("Recv after the reader's own Close = io.EOF; a caller cannot tell its own teardown " +
			"from the producer finishing")
	}
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != ErrCancelled.Code {
		t.Fatalf("Recv = %v, want %s", err, ErrCancelled.Code)
	}
}

// A durable cursor's identity is the receiver, and NATS allows no '.', '*', '>'
// or '/' in a durable name. Punching those through a character filter is not
// injective: node "a_b" + stream "c" and node "a" + stream "b_c" both became
// "s_a_b_c", which is two receivers silently sharing one cursor and each seeing
// half the frames — the exact fan-out failure TestTwoNodesEachReadEveryFrame
// exists to prevent, reappearing only for names no test happens to use.
//
// The last two rows are the same node and stream twice: two receivers opened
// with identical names are still two readers, which is what the uniquifier is
// for.
func TestTwoStreamsNeverShareADurableCursor(t *testing.T) {
	seen := map[string][3]string{}
	for _, p := range [][3]string{
		{"a_b", "c", "1"}, {"a", "b_c", "1"}, {"a", "b.c", "1"}, {"a.b", "c", "1"}, {"", "a_b_c", "1"},
		{"omen", "transcript", "1"}, {"omen", "transcript", "2"},
	} {
		n := consumerName(p[0], p[1], p[2])
		if strings.ContainsAny(n, ".*>/ ") {
			t.Fatalf("consumer name %q for %v is not a legal durable name", n, p)
		}
		if prev, dup := seen[n]; dup {
			t.Fatalf("%v and %v share the cursor %q; one of the two receivers reads half the stream", prev, p, n)
		}
		seen[n] = p
	}
}

// §12 gives BestEffort two backpressure rows and they are not the same rule at
// a different depth: KeepLatest keeps one frame, DropOldest keeps Buffer of
// them. The row had no test that could fail — TestKeepLatestDeliversOnlyTheNewestFrame
// pins depth 1, and every other DropOldest stream in this file has a reader
// that keeps up, so a DropOldest that silently blocked, or that dropped the
// arriving frame instead of the waiting one, passed everything.
//
// This half is the producer's: BestEffort never blocks. A stalled reader and a
// buffer of 8 means 42 of the 50 sends have nowhere to put their frame, and
// each one still has to return.
func TestDropOldestNeverBlocksTheProducer(t *testing.T) {
	const total, buffer = 50, 8
	for _, tp := range transports {
		t.Run(tp.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f := openStreamer(t, tp.open(t), false)
			pol := StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: buffer}

			rx, err := Stream[*fabricv0.Envelope](ctx, f, "cast", pol)
			if err != nil {
				t.Fatal(err)
			}
			defer rx.Close()
			tx, err := Broadcast[*fabricv0.Envelope](f, "cast", pol)
			if err != nil {
				t.Fatal(err)
			}
			if got := cap(rx.(*receiver[*fabricv0.Envelope]).ch); got != buffer {
				t.Fatalf("a DropOldest stream with Buffer %d buffers %d frames", buffer, got)
			}
			for i := range total {
				// Per send, not for the whole loop: a Block policy on this lane
				// would stop on the ninth frame and this deadline is what tells
				// that apart from a slow machine.
				sctx, c := context.WithTimeout(ctx, 5*time.Second)
				err := tx.Send(sctx, frame(i))
				c()
				if err != nil {
					t.Fatalf("send %d of %d: %v (BestEffort never blocks on a full buffer)", i, total, err)
				}
			}
			// And the newest frame is still there to be read, in order: a lane
			// that dropped the arriving frame instead of the oldest one would
			// have stopped at 7.
			var last int
			for deadline := time.Now().Add(10 * time.Second); last != total-1 && time.Now().Before(deadline); {
				rctx, c := context.WithTimeout(ctx, 100*time.Millisecond)
				v, err := rx.Recv(rctx)
				c()
				if err != nil {
					continue
				}
				if n := seq(t, v); n < last {
					t.Fatalf("frame %d arrived after %d; dropping must not reorder", n, last)
				} else {
					last = n
				}
			}
			if last != total-1 {
				t.Errorf("newest frame delivered was %d, want %d", last, total-1)
			}
		})
	}
}

// The other half, which frames are dropped, asserted without a transport in the
// way. Over core NATS the delivery goroutine drains into the buffer while the
// reader reads, so "how many frames survived a stall" is a fact about the
// scheduler; the rule itself — an arriving frame evicts the oldest waiting one,
// never itself, never one out of the middle — is a property of the receiver, so
// it is asserted on the receiver.
func TestDropOldestDiscardsTheOldestFrame(t *testing.T) {
	const total, buffer = 50, 8
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := openStreamer(t, inproc.New(), false)
	rx, err := Stream[*fabricv0.Envelope](ctx, f, "cast",
		StreamPolicy{Reliability: BestEffort, Backpressure: DropOldest, Buffer: buffer})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	r := rx.(*receiver[*fabricv0.Envelope])
	// No producer on this subject, so the buffer holds exactly what is pushed.
	for i := range total {
		if err := r.push(frame(i)); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	var got []int
	for range buffer {
		v, err := rx.Recv(ctx)
		if err != nil {
			t.Fatalf("recv after %v: %v", got, err)
		}
		got = append(got, seq(t, v))
	}
	for i, n := range got {
		if want := total - buffer + i; n != want {
			t.Fatalf("a full DropOldest buffer held %v, want the newest %d frames %d..%d",
				got, buffer, total-buffer, total-1)
		}
	}
}

// A Reliable lane is InterestPolicy + DiscardNew at the producer's Buffer, so
// every durable consumer bound to it holds every frame until it acks. A
// receiver that closed and left its consumer behind therefore holds the lane
// for everyone: it fills to MaxMsgs, the server refuses the next frame, and a
// producer that has never met that reader blocks until its context ends. One
// abandoned reader wedges the flow permanently — the receiver is gone, so
// nothing will ever ack — and this is the shape it takes in a program: a task
// finishes, its caller's stream closes, and the next task on the same
// capability cannot send.
//
// nats only: the wedge is JetStream's retention, and bus/inproc has no durable
// queue to wedge.
func TestAClosedReaderDoesNotWedgeTheLane(t *testing.T) {
	const buffer = 4
	const total = 5 * buffer
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := openStreamer(t, transports[1].open(t), false)
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: buffer}

	gone, err := Stream[*fabricv0.Envelope](ctx, f, "transcript", pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := gone.Close(); err != nil {
		t.Fatal(err)
	}

	rx, err := Stream[*fabricv0.Envelope](ctx, f, "transcript", pol)
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	tx, err := Broadcast[*fabricv0.Envelope](f, "transcript", pol)
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan int, total)
	go func() {
		for {
			v, err := rx.Recv(ctx)
			if err != nil {
				return
			}
			read <- seq(t, v)
		}
	}()
	for i := range total {
		// Comfortably longer than a live consumer needs and far shorter than
		// the test's own deadline: with the cursor left behind, the fifth send
		// is the one that never lands.
		sctx, c := context.WithTimeout(ctx, 10*time.Second)
		err := tx.Send(sctx, frame(i))
		c()
		if err != nil {
			t.Fatalf("send %d of %d: %v (a closed reader still holds the lane at its %d-frame bound)",
				i, total, err, buffer)
		}
	}
	for i := range total {
		select {
		case n := <-read:
			if n != i {
				t.Fatalf("frame %d arrived where %d was expected", n, i)
			}
		case <-ctx.Done():
			t.Fatalf("only %d of %d frames arrived", i, total)
		}
	}
}

// Two flows whose names differ only in a character JetStream will not take in a
// stream name. They are different streams, and mapping both onto one name meant
// the second flow bound to the first one's stream — a subject filter it does
// not match, so its reader waits forever while its producer's frames land in a
// stream nobody is reading. Closing either flow then deleted the shared stream
// out from under the other.
func TestTwoFlowsWithSimilarNamesDoNotShareAStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := openStreamer(t, transports[1].open(t), false)
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Buffer: 8}

	names := []string{"cam.left", "cam_left"}
	rx := make([]Receiver[*fabricv0.Envelope], len(names))
	tx := make([]Sender[*fabricv0.Envelope], len(names))
	for i, n := range names {
		var err error
		if rx[i], err = Stream[*fabricv0.Envelope](ctx, f, n, pol); err != nil {
			t.Fatalf("read end of %q: %v", n, err)
		}
		defer rx[i].Close()
		if tx[i], err = Broadcast[*fabricv0.Envelope](f, n, pol); err != nil {
			t.Fatalf("write end of %q: %v", n, err)
		}
	}
	// Frame i on flow i, so a receiver reading the wrong stream reads the wrong
	// number rather than merely reading nothing.
	for i := range names {
		if err := tx[i].Send(ctx, frame(i)); err != nil {
			t.Fatalf("send on %q: %v", names[i], err)
		}
	}
	for i, n := range names {
		rctx, c := context.WithTimeout(ctx, 20*time.Second)
		v, err := rx[i].Recv(rctx)
		c()
		if err != nil {
			t.Fatalf("recv on %q: %v", n, err)
		}
		if got := seq(t, v); got != i {
			t.Fatalf("%q delivered frame %d, which was sent on %q", n, got, names[got])
		}
	}
}
