package fabric

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
)

// Sender is the write end of a named flow (BLUEPRINT §4). Send respects the
// policy the stream was opened with: on a Reliable stream it blocks when the
// consumer is behind, which is Invariant V — the alternative is a queue that
// grows until the process dies.
//
// Close is the end of the flow and says so on the wire: a receiver drains and
// then returns io.EOF. Without that a consumer that cannot know the frame count
// in advance — a token stream is the whole point of §12's Reliable row — has
// nothing to wait for but its own deadline.
type Sender[T proto.Message] interface {
	Send(ctx context.Context, v T) error
	Close() error
}

// Receiver is the read end. Recv returns io.EOF once the producer closed the
// stream (or this receiver did) and the buffer is drained: end-of-stream is not
// a fabric error, so it is not one of §4.2's thirteen codes.
type Receiver[T proto.Message] interface {
	Recv(ctx context.Context) (T, error)
	Close() error
}

// DefaultStreamBuffer is the depth of a stream whose policy named none. §12
// requires every stream to be bounded; it does not require every caller to
// have an opinion about the number.
const DefaultStreamBuffer = 64

// depth is §12's buffer column. KeepLatest is one slot by definition — "the
// newest frame" is a buffer of one — so the policy's Buffer is ignored there
// rather than being a second way to say the same thing.
func (p StreamPolicy) depth() int {
	if p.Backpressure == KeepLatest {
		return 1
	}
	if p.Buffer > 0 {
		return p.Buffer
	}
	return DefaultStreamBuffer
}

// StreamOf names the stream one call of a streaming capability writes to. The
// caller knows the id — Submit returns it — so both ends can name the subject
// without a round trip to ask.
func StreamOf(cap, id string) string { return cap + "." + id }

// streamErr puts a transport failure into §4.2's vocabulary. Invariant VIII is
// that every remote failure is a coded *Error, and the stream lane had been
// returning raw NATS errors — including the one a second receiver used to get,
// which is a refusal a caller has to be able to branch on.
func streamErr(name string, err error) error {
	if err == nil {
		return nil
	}
	var fe *Error
	if errors.As(err, &fe) {
		return fe
	}
	if errors.Is(err, bus.ErrStreamBound) {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + name + ": " + err.Error(),
			Hint:    "both ends of a stream must name the same StreamPolicy.Buffer; the bound belongs to the flow"}
	}
	return &Error{Code: ErrTimeout.Code, Retryable: true,
		Message: "fabric: stream " + name + ": " + err.Error()}
}

// ---- broadcast (sender) ---------------------------------------------------

// Broadcast opens the write end of a named stream. A Reliable stream declares
// its bound on the transport here, before the first Send, so the producer is
// refused rather than buffered from the very first frame that outruns the
// consumer.
func Broadcast[T proto.Message](f *Fabric, name string, pol StreamPolicy) (Sender[T], error) {
	// Epoch 0: a Broadcast opened by hand is not an attempt at anything, so
	// there is no superseded writer for a receiver to fence out. ProvideStream
	// is the lane where there is one.
	return broadcast[T](f, name, pol, 0)
}

func broadcast[T proto.Message](f *Fabric, name string, pol StreamPolicy, epoch uint64) (*sender[T], error) {
	var zt T
	s := &sender[T]{
		f: f, name: name, subject: bus.SubjStream(f.cfg.Cell, name), pol: pol, epoch: epoch,
		fp:       fp.FingerprintOf(zt),
		typeName: string(zt.ProtoReflect().Descriptor().FullName()),
	}
	if err := limit(f.ctx, f.bus, s.subject, pol); err != nil {
		return nil, streamErr(name, err)
	}
	return s, nil
}

// limit declares a Reliable subject's bound on transports that have a durable
// queue of their own. bus/inproc has none — a DurablePublish there is handed
// straight to the subscriber — so its bound is the receiver's buffer and there
// is nothing to declare (bus.Limits).
//
// Both ends call it, because a receiver that bound a durable consumer to an
// undeclared subject would get an unbounded stream instead. The bound itself is
// declared once and then only compared: the transport answers ErrStreamBound
// rather than letting whichever end opened last silently rewrite the other's
// depth, which would make Invariant V's bound a property of goroutine ordering.
func limit(ctx context.Context, b bus.Bus, subject string, pol StreamPolicy) error {
	if pol.Reliability != Reliable {
		return nil
	}
	l, ok := b.(bus.Limits)
	if !ok {
		return nil
	}
	return l.LimitStream(ctx, subject, pol.depth())
}

type sender[T proto.Message] struct {
	f        *Fabric
	name     string
	subject  string
	pol      StreamPolicy
	epoch    uint64
	fp       []byte
	typeName string

	mu     sync.Mutex
	closed bool
}

// fullRetry is how long a blocked producer waits before re-offering a frame the
// transport refused. It is a poll rather than a signal because §9.1's Bus has
// no "there is room now" event and inventing one would put a second control
// plane in the interface every future transport has to implement.
//
// ponytail: 2 ms, so a consumer that drains adds at most 2 ms of latency to the
// next frame. A real credit window belongs in the bus, not here, the day a
// stream is hot enough for the poll to show up in a profile.
const fullRetry = 2 * time.Millisecond

func (s *sender[T]) Send(ctx context.Context, v T) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return &Error{Code: ErrCancelled.Code, Message: "fabric: send on a closed stream " + s.name}
	}
	b, err := proto.Marshal(v)
	if err != nil {
		return &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
	}
	payload, ref := b, ""
	if s.pol.Reliability == Reliable {
		// §11's spill rule applies to a Reliable frame like any other payload:
		// the lane already promises store-and-forward, so a reference into the
		// CAS is the same promise for a frame that does not fit inline.
		//
		// It deliberately does not apply to a BestEffort frame. That lane is
		// §12's cast: droppable by policy, at frame rate, and spilling would
		// turn every oversized H.264 access unit into a permanent CAS file
		// plus an object-store entry that nothing evicts — durable artefacts
		// produced by the one stream whose frames are worthless a moment
		// later. A frame the transport cannot carry is a frame to drop, and
		// the transport says so with a coded error.
		payload, ref, err = s.f.spill(ctx, b)
		if err != nil {
			return err
		}
	}
	return s.publish(ctx, &fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: s.name, TypeName: s.typeName,
		SchemaFp: s.fp, Payload: payload, PayloadRef: ref, Caller: s.f.w.ID(),
		StreamEpoch: s.epoch,
	})
}

func (s *sender[T]) publish(ctx context.Context, env *fabricv0.Envelope) error {
	eb, err := proto.Marshal(env)
	if err != nil {
		return &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
	}
	if s.pol.Reliability != Reliable {
		return streamErr(s.name, s.f.bus.Publish(ctx, s.subject, eb))
	}
	// Reliable/Block: keep offering the frame until the lane takes it. This is
	// the producer blocking — the frame is held in the caller's own stack, so
	// nothing queues anywhere while it waits.
	for {
		err := s.f.bus.DurablePublish(ctx, s.subject, eb)
		if !errors.Is(err, bus.ErrFull) {
			return streamErr(s.name, err)
		}
		select {
		case <-ctx.Done():
			return &Error{Code: ErrTimeout.Code, Retryable: true,
				Message: "fabric: stream " + s.name + " is full and the send context ended",
				Hint:    "the consumer is not keeping up; raise StreamPolicy.Buffer or read faster"}
		case <-time.After(fullRetry):
		}
	}
}

// Close ends the flow: it publishes the end-of-stream frame every receiver
// turns into io.EOF, then refuses further sends.
func (s *sender[T]) Close() error { return s.finish(true) }

// discard closes the write end *without* the end-of-stream frame. It is what a
// failed attempt does: the frames it published are void, and telling the
// receiver "the producer finished" would hand the caller a truncated transcript
// as though it were the whole one.
func (s *sender[T]) discard() error { return s.finish(false) }

func (s *sender[T]) finish(final bool) error {
	s.mu.Lock()
	already := s.closed
	s.closed = true
	s.mu.Unlock()
	if already || !final {
		return nil
	}
	ctx, cancel := context.WithTimeout(s.f.ctx, DefaultCallTimeout)
	defer cancel()
	// The terminator carries this sender's fingerprint so the receiver's type
	// check accepts it, and its epoch so a superseded attempt's close cannot
	// end a live stream.
	return s.publish(ctx, &fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: s.name, TypeName: s.typeName,
		SchemaFp: s.fp, Caller: s.f.w.ID(), StreamEpoch: s.epoch, StreamEnd: true,
	})
}

// ---- stream (receiver) ----------------------------------------------------

// Stream opens the read end of a named flow. The buffer is allocated here and
// never grows: every backpressure policy in §12 is a rule about what happens
// when it is full, not about making it bigger.
func Stream[T proto.Message](ctx context.Context, f *Fabric, name string, pol StreamPolicy) (Receiver[T], error) {
	var zt T
	subject := bus.SubjStream(f.cfg.Cell, name)
	r := &receiver[T]{
		f: f, name: name, pol: pol, fp: fp.FingerprintOf(zt),
		ch: make(chan T, pol.depth()), done: make(chan struct{}),
	}
	// The fetch context is the receiver's own, so Close stops a spilled frame
	// that is being pulled out of the CAS. It was context.Background(), which
	// nothing could interrupt.
	r.ctx, r.cancel = context.WithCancel(f.ctx)
	if err := limit(ctx, f.bus, subject, pol); err != nil {
		r.cancel()
		return nil, streamErr(name, err)
	}
	var sub bus.Sub
	var err error
	if pol.Reliability == Reliable {
		sub, err = f.bus.DurableSubscribe(subject, consumerName(f.cfg.Node, name), r.deliver)
	} else {
		sub, err = f.bus.Subscribe(subject, "", func(m bus.Msg) {
			if err := r.deliver(m); err != nil {
				f.cfg.Log.Warn("fabric: stream frame dropped", "stream", name, "err", err)
			}
		})
	}
	if err != nil {
		r.cancel()
		return nil, streamErr(name, err)
	}
	r.sub = sub
	return r, nil
}

// consumerName is the durable cursor's identity. It is per node and per stream
// because that is what owns the position: two processes on one node reading the
// same Reliable stream share a cursor, while a second *node* gets its own copy
// of every frame (bus/nats declares the lane with interest retention, not as a
// work queue, so a named flow has any number of receivers — §4).
//
// ponytail: NATS allows no '.', '*', '>' or '/' in a durable name, and every
// other character in a node or stream name here is already legal.
func consumerName(node, stream string) string {
	r := strings.NewReplacer(".", "_", "*", "_", ">", "_", "/", "_", " ", "_")
	return "s_" + r.Replace(node) + "_" + r.Replace(stream)
}

type receiver[T proto.Message] struct {
	f    *Fabric
	name string
	pol  StreamPolicy
	fp   []byte
	ch   chan T
	sub  bus.Sub

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once

	// dmu serialises deliver: bus/inproc runs a handler on the publisher's own
	// goroutine, so two producers deliver concurrently there, and epoch and seq
	// below are the state that decides what a frame means.
	dmu sync.Mutex
	// epoch is the highest attempt seen. §13.1 item 2 one level down: a retry
	// keeps the task id, so the second attempt of a streaming task publishes
	// into the flow the first one already wrote. Frames below this are dropped
	// and the buffer is emptied when it rises, so the caller reads the winning
	// attempt's stream and not the two interleaved.
	epoch uint64
	// seq is the highest transport position accepted. A Reliable stream's
	// backpressure is a handler that does not return until the application
	// reads, which is exactly what makes JetStream re-offer the frame past
	// AckWait; without this the consumer that slept longest sees tokens twice.
	seq uint64
}

// deliver decodes one frame and offers it to the buffer. Returning an error
// keeps the frame on a Reliable lane (the durable consumer naks it), which is
// what makes "reliable" mean something when the receiver is shutting down.
func (r *receiver[T]) deliver(m bus.Msg) error {
	r.dmu.Lock()
	defer r.dmu.Unlock()
	if m.Seq > 0 && m.Seq <= r.seq {
		return nil // a redelivery of a frame this receiver already took
	}
	var env fabricv0.Envelope
	if err := proto.Unmarshal(m.Data, &env); err != nil {
		return err
	}
	// A frame whose schema is not the one this receiver was opened with is not
	// decoded. proto.Unmarshal of the wrong message type usually succeeds and
	// yields nonsense, so without this the type argument on Stream[T] would be
	// a hope rather than a check (§10). A frame that names no schema at all is
	// refused for the same reason §10 refuses a codeless error: a publisher
	// that cannot say what it is sending is not speaking this protocol.
	if !bytes.Equal(env.GetSchemaFp(), r.fp) {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + r.name + " carries " + env.GetTypeName()}
	}
	switch e := env.GetStreamEpoch(); {
	case e < r.epoch:
		r.seq = m.Seq
		return nil // a superseded attempt's frame
	case e > r.epoch:
		// A newer attempt of the same call. Everything still buffered belongs
		// to the attempt that lost its lease and is void.
		r.drain()
		r.epoch = e
	}
	if env.GetStreamEnd() {
		r.seq = m.Seq
		r.once.Do(func() { close(r.done) })
		return nil
	}
	// Fetched on the callback, deliberately: pulling a spilled frame is part
	// of that frame's cost, and doing it on a goroutine per frame would need
	// an unbounded queue of in-flight fetches — the exact thing Invariant V
	// forbids — and would let frames land out of order. It is r.ctx and not
	// the background, so Close stops a fetch that is in progress.
	b, err := r.f.unspill(r.ctx, env.GetPayload(), env.GetPayloadRef())
	if err != nil {
		return err
	}
	var zt T
	v := zt.ProtoReflect().New().Interface().(T)
	if err := proto.Unmarshal(b, v); err != nil {
		return err
	}
	if err := r.push(v); err != nil {
		return err
	}
	r.seq = m.Seq
	return nil
}

func (r *receiver[T]) drain() {
	for {
		select {
		case <-r.ch:
		default:
			return
		}
	}
}

// push is §12's backpressure column.
//
// ponytail: Block on a BestEffort stream blocks the transport's delivery
// callback, which is core NATS's dispatcher. §12's table pairs BestEffort with
// DropOldest or KeepLatest and never with Block, so the combination is legal
// but unused; it is not rejected because the receiver is not the place to
// refuse a policy the sender is already using.
func (r *receiver[T]) push(v T) error {
	if r.pol.Backpressure == Block {
		select {
		case r.ch <- v:
			return nil
		case <-r.done:
			return errors.New("fabric: receiver closed")
		}
	}
	for {
		select {
		case r.ch <- v:
			return nil
		case <-r.done:
			return errors.New("fabric: receiver closed")
		default:
		}
		// Full: make room by discarding the oldest frame. KeepLatest is this
		// with a buffer of one, which is why there is one code path — "keep
		// only the newest" and "drop the oldest" are the same rule at depth 1.
		select {
		case <-r.ch:
		default:
		}
	}
}

func (r *receiver[T]) Recv(ctx context.Context) (T, error) {
	var zero T
	select {
	case v := <-r.ch:
		return v, nil
	default:
	}
	select {
	case v := <-r.ch:
		return v, nil
	case <-ctx.Done():
		// A caller that cancelled its own context is not a stream that timed
		// out, and §4.2 gives the two different codes and different Retryable.
		if errors.Is(ctx.Err(), context.Canceled) {
			return zero, &Error{Code: ErrCancelled.Code, Message: ctx.Err().Error()}
		}
		return zero, &Error{Code: ErrTimeout.Code, Retryable: true, Message: ctx.Err().Error()}
	case <-r.done:
		// Drained first above, so this is genuinely the end.
		return zero, io.EOF
	}
}

func (r *receiver[T]) Close() error {
	r.once.Do(func() { close(r.done) })
	r.cancel()
	if r.sub != nil {
		return r.sub.Unsubscribe()
	}
	return nil
}

// ---- provide a stream -----------------------------------------------------

// streamTeardown is how long a per-call stream outlives the handler that wrote
// it. Nothing else deletes one, and a streaming fabric would otherwise hold a
// file-backed JetStream stream and a durable consumer per task it has ever run
// — the server's disk decides when it stops accepting streaming work.
//
// ponytail: two ceilings. A consumer more than 30 s behind the producer's last
// frame loses the tail — a reader-driven teardown needs the receiver to say it
// is done, which is a second protocol on this lane. And only a handler that
// *finished* tears its stream down: a failed attempt leaves the stream standing
// because the retry publishes into it, and a task whose attempts all fail
// leaves it behind. That sweep is by task state, not by timer, and belongs with
// the §5.2 events retention prune the same way.
const streamTeardown = 30 * time.Second

// removeStreamLater deletes a per-call stream once its grace has passed.
func (f *Fabric) removeStreamLater(name string) {
	l, ok := f.bus.(bus.Limits)
	if !ok {
		return
	}
	subject := bus.SubjStream(f.cfg.Cell, name)
	go func() {
		t := time.NewTimer(streamTeardown)
		defer t.Stop()
		select {
		case <-t.C:
		case <-f.ctx.Done():
		}
		// Not on f.ctx: the fabric closing is precisely when the streams it
		// created are certainly finished, and a cancelled context would leave
		// every one of them behind.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), DefaultCallTimeout)
		defer cancel()
		if err := l.RemoveStream(ctx, subject); err != nil {
			f.cfg.Log.Warn("fabric: removing a finished stream", "stream", name, "err", err)
		}
	}()
}

// ProvideStream registers a capability whose reply is a stream (§4): parakeet
// takes an ObjectRef and emits transcript segments, llama emits tokens. The
// handler is given the write end; the caller opens the read end with
// Stream[O] on StreamOf(cap, id), where id is the TaskID Submit returned, and
// with the same policy — Reliable/Block and the default buffer, because the
// bound belongs to the flow and not to the end that declared it.
//
// The stream is Reliable/Block, which is §12's row for exactly these two
// examples. A BestEffort capability stream is a Broadcast and not a
// ProvideStream — §12's KeepLatest row is the :7476 cast, which halgw exposes
// as a Broadcast directly because the pad's wire is already the buffer.
func ProvideStream[I, O proto.Message](f *Fabric, cap Capability, h func(ctx context.Context, in I, out Sender[O]) error) error {
	var zi I
	var zo O
	pol := StreamPolicy{Reliability: Reliable, Backpressure: Block, Priority: Data}
	if err := f.w.Register(capProto(cap, zi, zo), func(ctx context.Context, req []byte) ([]byte, error) {
		in := zi.ProtoReflect().New().Interface().(I)
		if err := proto.Unmarshal(req, in); err != nil {
			return nil, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
		}
		// The id names the stream. A handler with no id has no subject to
		// publish on, and emitting on the bare capability name would mix two
		// callers' frames into one flow.
		id := worker.CallID(ctx)
		if id == "" {
			return nil, &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: " + cap.Name + " is a streaming capability and this call carries no id"}
		}
		// The epoch rides on every frame. A retry keeps the task id (store.Fail
		// puts the same row back to pending), so attempt 2 publishes into the
		// flow attempt 1 already wrote — and this is the one worker-originated
		// write with no fenced statement behind it. Without the epoch a
		// retried transcript is the two attempts concatenated, which is silent
		// data corruption rather than a lost result.
		name := StreamOf(cap.Name, id)
		out, err := broadcast[O](f, name, pol, worker.CallEpoch(ctx))
		if err != nil {
			return nil, err
		}
		if err := h(ctx, in, out); err != nil {
			// No end-of-stream: this attempt's frames are void, and a
			// terminator would tell the caller a failed transcript was whole.
			_ = out.discard()
			return nil, err
		}
		if err := out.Close(); err != nil {
			return nil, err
		}
		f.removeStreamLater(name)
		// The result is the stream; the Complete carries nothing but the fact
		// that the producer finished, which is what Await returns.
		return nil, nil
	}); err != nil {
		return err
	}
	return f.advertise(cap)
}
