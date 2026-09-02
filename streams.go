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
// policy the stream was opened with: on a Reliable stream it blocks while the
// consumer is behind, which is Invariant V — the alternative is a queue that
// grows until the process dies.
type Sender[T proto.Message] interface {
	Send(ctx context.Context, v T) error
	Close() error
}

// Receiver is the read end. Recv returns io.EOF once the receiver is closed
// and drained: end-of-stream is not a fabric error, so it is not one of §4.2's
// thirteen codes.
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

// ---- broadcast (sender) ---------------------------------------------------

// Broadcast opens the write end of a named stream. A Reliable stream declares
// its bound on the transport here, before the first Send, so the producer is
// refused rather than buffered from the very first frame that outruns the
// consumer.
func Broadcast[T proto.Message](f *Fabric, name string, pol StreamPolicy) (Sender[T], error) {
	var zt T
	s := &sender[T]{
		f: f, name: name, subject: bus.SubjStream(f.cfg.Cell, name), pol: pol,
		fp:       fp.FingerprintOf(zt),
		typeName: string(zt.ProtoReflect().Descriptor().FullName()),
	}
	if err := limit(f.ctx, f.bus, s.subject, pol); err != nil {
		return nil, err
	}
	return s, nil
}

// limit declares a Reliable subject's bound on transports that have a durable
// queue of their own. bus/inproc has none — a DurablePublish there is handed
// straight to the subscriber — so its bound is the receiver's buffer and there
// is nothing to declare (bus.Limits).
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
	// §11's spill rule applies to a frame like any other payload: a 4 K video
	// frame is over NATS's 1 MiB max_payload before it is over anything else.
	payload, ref, err := s.f.spill(ctx, b)
	if err != nil {
		return err
	}
	eb, err := proto.Marshal(&fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: s.name, TypeName: s.typeName,
		SchemaFp: s.fp, Payload: payload, PayloadRef: ref, Caller: s.f.w.ID(),
	})
	if err != nil {
		return err
	}
	if s.pol.Reliability != Reliable {
		return s.f.bus.Publish(ctx, s.subject, eb)
	}
	// Reliable/Block: keep offering the frame until the lane takes it. This is
	// the producer blocking — the frame is held in the caller's own stack, so
	// nothing queues anywhere while it waits.
	for {
		err := s.f.bus.DurablePublish(ctx, s.subject, eb)
		if !errors.Is(err, bus.ErrFull) {
			return err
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

func (s *sender[T]) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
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
	if err := limit(ctx, f.bus, subject, pol); err != nil {
		return nil, err
	}
	var sub bus.Sub
	var err error
	if pol.Reliability == Reliable {
		sub, err = f.bus.DurableSubscribe(subject, consumerName(f.cfg.Node, name), func(m bus.Msg) error {
			return r.deliver(m.Data)
		})
	} else {
		sub, err = f.bus.Subscribe(subject, "", func(m bus.Msg) {
			if err := r.deliver(m.Data); err != nil {
				f.cfg.Log.Warn("fabric: stream frame dropped", "stream", name, "err", err)
			}
		})
	}
	if err != nil {
		return nil, err
	}
	r.sub = sub
	return r, nil
}

// consumerName is the durable cursor's identity. It is per node and per stream
// because that is what owns the position: two processes on one node reading the
// same Reliable stream are one consumer sharing the work, which is what a
// JetStream work queue is for.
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

	done chan struct{}
	once sync.Once
}

// deliver decodes one frame and offers it to the buffer. Returning an error
// keeps the frame on a Reliable lane (the durable consumer naks it), which is
// what makes "reliable" mean something when the receiver is shutting down.
func (r *receiver[T]) deliver(data []byte) error {
	var env fabricv0.Envelope
	if err := proto.Unmarshal(data, &env); err != nil {
		return err
	}
	// A frame whose schema is not the one this receiver was opened with is not
	// decoded. proto.Unmarshal of the wrong message type usually succeeds and
	// yields nonsense, so without this the type argument on Stream[T] would be
	// a hope rather than a check (§10).
	if sfp := env.GetSchemaFp(); len(sfp) > 0 && !bytes.Equal(sfp, r.fp) {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + r.name + " carries " + env.GetTypeName()}
	}
	b, err := r.f.unspill(context.Background(), env.GetPayload(), env.GetPayloadRef())
	if err != nil {
		return err
	}
	var zt T
	v := zt.ProtoReflect().New().Interface().(T)
	if err := proto.Unmarshal(b, v); err != nil {
		return err
	}
	return r.push(v)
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
		return zero, &Error{Code: ErrTimeout.Code, Retryable: true, Message: ctx.Err().Error()}
	case <-r.done:
		// Drained first above, so this is genuinely the end.
		return zero, io.EOF
	}
}

func (r *receiver[T]) Close() error {
	r.once.Do(func() { close(r.done) })
	if r.sub != nil {
		return r.sub.Unsubscribe()
	}
	return nil
}

// ---- provide a stream -----------------------------------------------------

// ProvideStream registers a capability whose reply is a stream (§4): parakeet
// takes an ObjectRef and emits transcript segments, llama emits tokens. The
// handler is given the write end; the caller opens the read end with
// Stream[O] on StreamOf(cap, id), where id is the TaskID Submit returned.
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
		out, err := Broadcast[O](f, StreamOf(cap.Name, id), pol)
		if err != nil {
			return nil, err
		}
		defer out.Close()
		if err := h(ctx, in, out); err != nil {
			return nil, err
		}
		// The result is the stream; the Complete carries nothing but the fact
		// that the producer finished, which is what Await returns.
		return nil, nil
	}); err != nil {
		return err
	}
	return f.advertise(cap)
}
