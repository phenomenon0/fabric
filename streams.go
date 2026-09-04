package fabric

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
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
			Hint:    "two producers on one flow named different StreamPolicy.Buffer values; the bound belongs to the flow"}
	}
	// A payload the wire cannot carry is permanent, and §4.2's Retryable is
	// what a caller loops on: reported as a retryable timeout, a halgw cast
	// would re-offer one oversized access unit forever instead of dropping it,
	// which is what §12's BestEffort rows are for.
	if errors.Is(err, bus.ErrTooLarge) {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + name + ": " + err.Error(),
			Hint:    "the frame is over the transport's maximum payload; a BestEffort frame is not spilled to the CAS (§12)"}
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
	// A retried streaming attempt reuses the task's stream name. Any sweeper
	// belonging to the previous attempt must stand down so it cannot delete the
	// lane under the retry.
	generation := uint64(0)
	var zt T
	s := &sender[T]{
		f: f, name: name, subject: bus.SubjStream(f.cfg.Cell, name), pol: pol, epoch: epoch,
		generation: generation,
		fp:         fp.FingerprintOf(zt),
		typeName:   string(zt.ProtoReflect().Descriptor().FullName()),
	}
	var err error
	if epoch == 0 {
		err = limit(f.ctx, f.bus, s.subject, pol)
	} else {
		generation, err = streamBeginGeneration(f, name, func() error {
			return limit(f.ctx, f.bus, s.subject, pol)
		})
		s.generation = generation
	}
	if err != nil {
		return nil, streamErr(name, err)
	}
	return s, nil
}

// limit declares a Reliable subject's bound on transports that have a durable
// queue of their own. bus/inproc has none — a DurablePublish there is handed
// straight to the subscriber — so its bound is the receiver's buffer and there
// is nothing to declare (bus.Limits).
//
// It is the *producer's* call. Invariant V's bound is how far ahead of its
// consumer the producer may run, and only the producer can be blocked by it; a
// second producer that names a different depth is ErrStreamBound. The read end
// calls bind instead.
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

// bind is the read end's half: the durable lane has to exist before a consumer
// is bound to it, but the receiver claims no depth.
//
// It used to call limit, which made a caller's StreamPolicy.Buffer a
// declaration about somebody else's flow: ProvideStream hard-codes the default
// 64, so a caller that opened the read end with Buffer: 8 — a field §4.1 gives
// it — got ErrStreamBound, the handler's Broadcast failed and the task died
// with zero frames delivered. On bus/inproc the same program worked, because
// there is nothing to declare there. That is Invariant VII broken in the
// direction that is hardest to debug: the receiver's buffer is a local channel
// and needs no agreement with a server.
func bind(ctx context.Context, b bus.Bus, subject string, pol StreamPolicy) error {
	if pol.Reliability != Reliable {
		return nil
	}
	l, ok := b.(bus.Limits)
	if !ok {
		return nil
	}
	return l.BindStream(ctx, subject)
}

type sender[T proto.Message] struct {
	f          *Fabric
	name       string
	subject    string
	pol        StreamPolicy
	epoch      uint64
	generation uint64
	fp         []byte
	typeName   string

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
	defer s.mu.Unlock()
	if s.closed {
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
		//
		// ponytail: a spilled Reliable frame is a permanent CAS file too — the
		// difference is that it is worth keeping until its task is finished,
		// not that it is bounded. Nothing evicts it either (object/cas.go has
		// no Delete), and removeStreamLater deletes the lane and not the
		// objects its frames pointed at. The sweep is by task state and belongs
		// with the §5.2 retention prune, which is where the BestEffort case
		// above is already recorded.
		payload, ref, err = s.f.spill(ctx, b)
		if err != nil {
			// Coded like every other branch of this function: a CAS write that
			// failed reaches the handler as one of §4.2's thirteen, not as a
			// bare filesystem error on a lane where streamErr codes the rest.
			return objectError("", err)
		}
	}
	// ponytail: bus/inproc has no maximum payload, so an oversized BestEffort
	// frame is delivered there and refused over NATS (a non-retryable
	// SCHEMA_MISMATCH from streamErr). Stated rather than equalised: the
	// ceiling is the transport's, the frame is droppable by policy, and giving
	// the in-process bus an invented limit would make every laptop run refuse
	// frames that its own wire can carry.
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
	defer s.mu.Unlock()
	already := s.closed
	if already {
		return nil
	}
	// A failed attempt is deliberately terminal without publishing an EOS. There
	// is no publication to retry in this case, and keeping the sender open would
	// permit a caller to append frames after it had explicitly discarded it.
	if !final {
		s.closed = true
		return nil
	}
	ctx, cancel := context.WithTimeout(s.f.ctx, DefaultCallTimeout)
	defer cancel()
	// The terminator carries this sender's fingerprint so the receiver's type
	// check accepts it, and its epoch so a superseded attempt's close cannot
	// end a live stream.
	if err := s.publish(ctx, &fabricv0.Envelope{
		Kind: fabricv0.Kind_STREAM, Capability: s.name, TypeName: s.typeName,
		SchemaFp: s.fp, Caller: s.f.w.ID(), StreamEpoch: s.epoch, StreamEnd: true,
	}); err != nil {
		// The close publication is the terminal transition. A transient transport
		// failure therefore leaves the sender open so the caller can retry Close;
		// marking it closed before publishing races Send with an EOS and made a
		// failed Close permanently strand the stream.
		return err
	}
	s.closed = true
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
	// The fetch context is the receiver's own, so Close stops a spilled frame
	// that is being pulled out of the CAS. It was context.Background(), which
	// nothing could interrupt.
	r.ctx, r.cancel = context.WithCancel(f.ctx)
	if err := bind(ctx, f.bus, subject, pol); err != nil {
		r.cancel()
		return nil, streamErr(name, err)
	}
	var sub bus.Sub
	var err error
	if pol.Reliability == Reliable {
		sub, err = f.bus.DurableSubscribe(subject, consumerName(f.cfg.Node, name, store.NewID(f.cfg.Now())), r.deliver)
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
	r.subMu.Lock()
	r.sub = sub
	// The Stream constructor's context owns the receiver for its whole life,
	// not only the initial BindStream call. Cancellation tears down the durable
	// consumer so it no longer retains frames or counts as a live reader.
	r.stopOwner = context.AfterFunc(ctx, func() { _ = r.Close() })
	r.subMu.Unlock()
	return r, nil
}

// consumerName is the durable cursor's identity. It is per *receiver*: the
// position belongs to the Stream[T] that reads it, so the uniquifier is what
// makes two receivers two readers.
//
// It was (node, stream), which made every receiver in one process share one
// cursor and split the frames between them — two goroutines of one fabricd
// each reading half a transcript, with no error on either side, while the same
// program on bus/inproc gave both of them everything (Invariant VII). §12 asks
// for interest retention and explicit ack on this lane and for no
// resume-after-restart property, which is the only thing the shared name
// bought; a receiver that closes deletes its cursor (bus/nats
// consumeSub.Unsubscribe), so the extra cursors are not left behind either.
//
// A hash rather than the names punched through a character filter: NATS allows
// no '.', '*', '>' or '/' in a durable name, and replacing each with '_' is not
// injective — node "a_b" + stream "c" and node "a" + stream "b_c" both became
// "s_a_b_c", which is two receivers silently sharing one cursor for names no
// test happened to use.
func consumerName(node, stream, uniq string) string {
	sum := blake3.Sum256([]byte(node + "\x00" + stream + "\x00" + uniq))
	return "s_" + hex.EncodeToString(sum[:16])
}

type receiver[T proto.Message] struct {
	f         *Fabric
	name      string
	pol       StreamPolicy
	fp        []byte
	ch        chan T
	subMu     sync.RWMutex
	sub       bus.Sub
	stopOwner func() bool

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
	// terminalAck is the reader-side acknowledgement of a producer terminal
	// frame. A durable consumer must stay subscribed while its delivery callback
	// is blocked on a slow reader; once StreamEnd has made it into the local
	// bounded buffer, every preceding frame is local and the durable cursor can
	// be released even if the caller has not drained that buffer yet.
	terminalAck sync.Once

	// gone counts frames pushed into the buffer that this receiver has not
	// taken back out of it, so once drain has emptied the buffer what is left
	// is exactly the frames the caller holds or is inside Recv taking. That is
	// what makes an epoch bump unrecoverable: a drained buffer can be silently
	// replaced, a frame the caller already read cannot.
	//
	// A count kept by the delivery side rather than a flag Recv sets, because
	// Recv takes the frame off the channel and *then* would set the flag: an
	// epoch bump in that window drained an empty buffer, read the flag as
	// false and let the caller keep a superseded frame and read the winning
	// attempt's frames straight after it — the two attempts concatenated,
	// which is exactly what the epoch is on the frame to prevent. push and
	// drain both run under dmu, and every frame that left the channel any
	// other way is a frame the caller has.
	gone int64

	// emu guards err, and is deliberately not dmu: deliver holds dmu while it
	// blocks in push, and Close has to be able to end the stream from under it.
	emu sync.Mutex
	// err is the receiver's terminal failure, or nil when the producer simply
	// finished. Recv has three outcomes — a value, its own ctx, io.EOF — so
	// without this every frame the receiver refused (a schema mismatch, an
	// unfetchable payload_ref) went to the transport and nowhere else: NATS
	// naked it five times and dropped it, inproc discarded it, and the caller
	// read a hole in a Reliable transcript with no error at all.
	err      error
	terminal bool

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
	if r.isTerminal() {
		// A queued delivery may outlive the terminal frame while the durable
		// consumer is being removed. Ack it without letting it replace the first
		// terminal outcome (including a clean EOF).
		r.seq = m.Seq
		return nil
	}
	if m.Seq > 0 && m.Seq <= r.seq {
		return nil // a redelivery of a frame this receiver already took
	}
	var env fabricv0.Envelope
	if err := proto.Unmarshal(m.Data, &env); err != nil {
		r.fail(&Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + r.name + " carries a malformed envelope: " + err.Error()})
		r.seq = m.Seq
		return nil
	}
	// A frame whose schema is not the one this receiver was opened with is not
	// decoded. proto.Unmarshal of the wrong message type usually succeeds and
	// yields nonsense, so without this the type argument on Stream[T] would be
	// a hope rather than a check (§10). A frame that names no schema at all is
	// refused for the same reason §10 refuses a codeless error: a publisher
	// that cannot say what it is sending is not speaking this protocol.
	if !bytes.Equal(env.GetSchemaFp(), r.fp) {
		// Latched and acked, not naked: the publisher's type is not going to
		// change on a redelivery, so naking makes a permanent disagreement into
		// ~15 s of backoff and then a silent drop. The caller learns about it
		// from the next Recv, which is what §10 makes the type argument on
		// Stream[T] a check rather than a hope for.
		r.fail(&Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: stream " + r.name + " carries " + env.GetTypeName(),
			Hint:    "the publisher and this receiver disagree about what this stream carries"})
		r.seq = m.Seq
		return nil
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
		// Draining the buffer cannot un-deliver a frame Recv already returned,
		// so for a consumer that keeps up — which is what a token stream *is* —
		// the fence has nothing left to act on and the caller would read the
		// two attempts concatenated. That is the silent data corruption the
		// epoch is on the frame to prevent, so it is said out loud instead: the
		// prefix already read is void and the caller has to start again.
		if r.gone > 0 {
			r.fail(&Error{Code: ErrLeaseLost.Code, Retryable: true,
				Message: "fabric: stream " + r.name + " restarted at a new attempt",
				Hint:    "the frames already read belong to an attempt that lost its lease; discard them and re-open the stream"})
			r.seq = m.Seq
			return nil
		}
	}
	if env.GetStreamEnd() {
		r.seq = m.Seq
		r.fail(nil) // nil: the producer finished, which is io.EOF and not a failure
		r.ackTerminal()
		return nil
	}
	// Fetched on the callback, deliberately: pulling a spilled frame is part
	// of that frame's cost, and doing it on a goroutine per frame would need
	// an unbounded queue of in-flight fetches — the exact thing Invariant V
	// forbids — and would let frames land out of order. It is r.ctx and not
	// the background, so Close stops a fetch that is in progress.
	b, err := r.f.unspill(r.ctx, env.GetPayload(), env.GetPayloadRef())
	if err == nil {
		var zt T
		v := zt.ProtoReflect().New().Interface().(T)
		if err = proto.Unmarshal(b, v); err == nil {
			if err := r.push(v); err != nil {
				// The receiver is closing. This is the one error worth naking:
				// the frame was never taken, and on a Reliable lane the
				// transport holding on to it is the promise being kept.
				return err
			}
			r.seq = m.Seq
			return nil
		}
	}
	// A frame that could not be fetched or decoded ends the stream rather than
	// being naked. Ordering cannot survive a per-frame retry: r.seq only moves
	// on success, so by the time a redelivery of this frame arrived the frames
	// behind it would have been accepted and it would be discarded as a
	// duplicate — the Reliable lane losing a frame *and* delivering out of
	// order, which is the pair of promises the seq machinery exists to keep.
	r.fail(err)
	r.seq = m.Seq
	return nil
}

// ackTerminal releases the durable reader after the terminal marker has been
// accepted into r.ch. It is intentionally asynchronous: NATS Stop/Delete can
// perform a round trip, and holding the delivery callback while doing that
// would make a producer's final DurablePublish wait on its own cleanup.
func (r *receiver[T]) ackTerminal() {
	r.terminalAck.Do(func() {
		go func() {
			r.subMu.RLock()
			sub := r.sub
			r.subMu.RUnlock()
			if sub != nil {
				if err := sub.Unsubscribe(); err != nil {
					r.f.cfg.Log.Warn("fabric: acknowledging terminal stream reader", "stream", r.name, "err", err)
				}
			}
		}()
	})
}

// fail is the receiver's terminal state: the first error wins, and a nil error
// means the producer's own end-of-stream. Ending the stream is the same channel
// close either way, because a receiver that has failed has nothing more to say.
func (r *receiver[T]) fail(err error) {
	r.emu.Lock()
	if r.terminal {
		r.emu.Unlock()
		return
	}
	r.terminal = true
	r.err = err
	r.emu.Unlock()
	r.once.Do(func() { close(r.done) })
}

func (r *receiver[T]) isTerminal() bool {
	r.emu.Lock()
	defer r.emu.Unlock()
	return r.terminal
}

// failure is what Recv reports once the buffer is drained and done is closed.
func (r *receiver[T]) failure() error {
	r.emu.Lock()
	defer r.emu.Unlock()
	if r.err != nil {
		return r.err
	}
	return io.EOF
}

// drain empties the buffer. Every frame it takes back is one the caller never
// saw, so it is not counted against gone.
func (r *receiver[T]) drain() {
	for {
		select {
		case <-r.ch:
			r.gone--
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
			r.gone++
			return nil
		case <-r.done:
			return errors.New("fabric: receiver closed")
		}
	}
	for {
		select {
		case r.ch <- v:
			r.gone++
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
			r.gone--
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
		// The buffer is checked once more here, and not only above. A frame can
		// land between the two selects, and then both cases are ready and the
		// runtime picks either — so "drained first, so this is the end" is only
		// true if this goroutine is never preempted at that line. It is a
		// narrow window and a truncated transcript is the one failure the
		// Reliable lane exists to rule out.
		select {
		case v := <-r.ch:
			return v, nil
		default:
		}
		return zero, r.failure()
	}
}

// Close tears down the read end. A caller that closed its own receiver gets
// CANCELLED and not io.EOF: end-of-stream is the *producer* saying the
// transcript is whole, which is the distinction stream_end was added to the
// wire for, and a reader that gave up must not be able to mistake its own
// teardown for a complete answer.
func (r *receiver[T]) Close() error {
	select {
	case <-r.done: // the producer already ended it, or an earlier Close did
	default:
		r.fail(&Error{Code: ErrCancelled.Code,
			Message: "fabric: stream " + r.name + " was closed by its reader"})
	}
	r.cancel()
	r.subMu.Lock()
	sub := r.sub
	stopOwner := r.stopOwner
	r.stopOwner = nil
	r.subMu.Unlock()
	if stopOwner != nil {
		stopOwner()
	}
	if sub != nil {
		return sub.Unsubscribe()
	}
	return nil
}

// ---- provide a stream -----------------------------------------------------

// streamTeardown is the short grace after a reader acknowledges a producer's
// terminal frame. Nothing else deletes one, and a streaming fabric would
// otherwise hold a file-backed JetStream stream and a durable consumer per task
// it has ever run — the server's disk decides when it stops accepting work.
//
// A terminal frame is an acknowledgement boundary: deliver accepts it only
// after every preceding frame has entered the receiver's bounded local buffer,
// then releases the durable consumer. Thus a slow reader keeps the transport
// alive while its callback is blocked and cannot lose its tail merely because
// the producer finished 30 seconds ago. The receiver's explicit Close remains
// the fallback acknowledgement for callers that stop before EOF.
//
// A var rather than a const only so a test can drive it: the alternative is a
// test that really sleeps 30 s, which is the class of test nobody runs. Nothing
// outside a test writes to it, and it is not on Config because §4's Config is
// not the place for a number no caller has an opinion about.
var streamTeardown = 30 * time.Second

// streamRetention is a bounded backstop for a stream whose producer failed and
// therefore cannot publish a terminal marker. Such a flow cannot safely wait
// for reader acknowledgement forever: a final-failed task used to leave its
// durable stream and consumer behind permanently. It is deliberately separate
// from streamTeardown so making post-EOF cleanup quick in tests does not make a
// legitimate slow reader lose its tail.
var streamRetention = 5 * time.Minute

type streamGenerationKey struct {
	f    *Fabric
	name string
}

type streamGenerationState struct {
	mu      sync.Mutex
	gen     uint64
	retired bool
}

// streamGenerations is intentionally local to the streams package. The public
// API has no task-finalisation callback that could cancel a failed attempt's
// cleanup, so a tiny generation registry is the narrow coordination point: a
// retry invalidates the old bounded sweeper before it can remove the shared
// subject.
var streamGenerations sync.Map // map[streamGenerationKey]*streamGenerationState

func streamBeginGeneration(f *Fabric, name string, setup func() error) (uint64, error) {
	key := streamGenerationKey{f: f, name: name}
	for {
		v, _ := streamGenerations.LoadOrStore(key, &streamGenerationState{})
		s := v.(*streamGenerationState)
		s.mu.Lock()
		if s.retired {
			s.mu.Unlock()
			streamGenerations.CompareAndDelete(key, s)
			continue
		}
		// Declare the transport lane while holding the same per-flow lock the old
		// sweeper takes around RemoveStream. Advancing the generation before setup
		// meant a failed LimitStream invalidated the predecessor's cleanup and left
		// both its lane and the new registry entry behind; doing setup without this
		// lock leaves a gap where that predecessor can delete the lane we just
		// declared.
		if err := setup(); err != nil {
			// A first-generation setup has no predecessor and no sender that can
			// schedule cleanup. Retire this empty entry now; otherwise every failed
			// open on a unique name leaves one permanent sync.Map entry. When gen is
			// non-zero, preserve the predecessor so its already-scheduled cleanup
			// remains authoritative.
			if s.gen == 0 {
				s.retired = true
				streamGenerations.CompareAndDelete(key, s)
			}
			s.mu.Unlock()
			return 0, err
		}
		s.gen++
		gen := s.gen
		s.mu.Unlock()
		return gen, nil
	}
}

func streamGeneration(f *Fabric, name string) uint64 {
	key := streamGenerationKey{f: f, name: name}
	v, ok := streamGenerations.Load(key)
	if !ok {
		return 0
	}
	s := v.(*streamGenerationState)
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return 0
	}
	gen := s.gen
	s.mu.Unlock()
	return gen
}

// streamReaderWait is how long a streaming handler waits for its caller to open
// the read end before giving up on it.
//
// It is bounded and not the lease: a caller that never subscribes must not pin
// a worker slot for the whole attempt. Its failure is retryable because the
// stream's name is a function of the task id and survives the retry, so the
// second attempt meets a caller that has since subscribed.
var streamReaderWait = 30 * time.Second

// readerPoll is how often the wait above asks. On JetStream each ask is an API
// round trip, so this is not the 2 ms of fullRetry.
const readerPoll = 20 * time.Millisecond

// waitForReader blocks until somebody has the read end of name open, or until
// streamReaderWait passes. A transport that cannot be asked (bus.Readers) is
// not waited on: the question has no answer there, and a fixed sleep would be a
// guess rather than a fact.
func (f *Fabric) waitForReader(ctx context.Context, name string) error {
	rd, ok := f.bus.(bus.Readers)
	if !ok {
		return nil
	}
	subject := bus.SubjStream(f.cfg.Cell, name)
	// One clock for both halves. It was cfg.Now for the deadline and real time
	// for the poll, which is two clocks that only agree by accident: a fabric
	// opened with a frozen fake clock spun on real 20 ms ticks until the
	// attempt died, and one fast-forwarded past the deadline gave up on the
	// first poll before any reader could possibly have subscribed. This wait is
	// a real-time bound on a real transport's API round trips, so it is real
	// time on both sides.
	wctx, cancel := context.WithTimeout(ctx, streamReaderWait)
	defer cancel()
	for {
		n, err := rd.StreamReaders(wctx, subject)
		switch {
		case err == nil && n > 0:
			return nil
		case ctx.Err() != nil:
			// The attempt's own context: cancelled or out of lease. Returned
			// bare so worker.WireErr names it CANCELLED or TIMEOUT, which is
			// what it is — not a stream failure.
			return ctx.Err()
		case wctx.Err() != nil:
			return &Error{Code: ErrTimeout.Code, Retryable: true,
				Message: "fabric: nobody opened the read end of stream " + name,
				Hint:    "the caller reads a streaming capability with Stream[O](StreamOf(cap, id)); a Reliable flow retains frames only for the consumers that exist when they are published"}
		case err != nil:
			return streamErr(name, err)
		}
		select {
		case <-wctx.Done():
		case <-time.After(readerPoll):
		}
	}
}

// removeStreamLater deletes a per-call stream after the reader has acknowledged
// completion, or after the bounded failure retention if no terminal marker can
// exist. A failed attempt may be retried using the same stream name; the next
// broadcast increments the generation and makes this old sweeper a no-op.
func (f *Fabric) removeStreamLater(name string, failed bool, generation uint64) {
	l, ok := f.bus.(bus.Limits)
	if !ok || generation == 0 {
		return
	}
	subject := bus.SubjStream(f.cfg.Cell, name)
	// Tests shorten these package policy values. Capture them before starting
	// the sweeper so cleanup cannot restore a value while this goroutine is
	// still reading it after RemoveStream has already signalled completion.
	teardown, failureRetention := streamTeardown, streamRetention
	go func() {
		retention := failureRetention
		// A failed attempt has no valid tail, but its retry may be delayed by
		// attempt^4 backoff. Keep the lane for the full failure retention so an
		// already-open receiver remains attached when the next generation starts;
		// streamTeardown alone is shorter than ordinary later-attempt backoff.
		deadline := time.NewTimer(retention)
		defer deadline.Stop()
		tick := time.NewTicker(readerPoll)
		defer tick.Stop()
		for {
			if streamGeneration(f, name) != generation {
				return
			}
			if !failed {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), DefaultCallTimeout)
				n, err := readerCount(ctx, f.bus, subject)
				cancel()
				if err == nil && n == 0 {
					// Give the consumer deletion a small, testable grace. This
					// avoids racing the final Ack/Delete round trip on JetStream,
					// then verify that a reader did not reappear during the grace.
					grace := time.NewTimer(teardown)
					select {
					case <-grace.C:
					case <-deadline.C:
						goto remove
					case <-f.ctx.Done():
						goto remove
					}
					ctx, cancel = context.WithTimeout(context.WithoutCancel(f.ctx), DefaultCallTimeout)
					n, err = readerCount(ctx, f.bus, subject)
					cancel()
					if err == nil && n == 0 {
						goto remove
					}
				}
			}
			select {
			case <-deadline.C:
				// A failed stream has no valid tail to preserve. A successful
				// stream reaching this branch means its reader disappeared
				// without acknowledging; retention is the bounded safety valve.
				goto remove
			case <-f.ctx.Done():
				goto remove
			case <-tick.C:
			}
		}
	remove:
		// Not on f.ctx: the fabric closing is precisely when the streams it
		// created are certainly finished, and a cancelled context would leave
		// every one of them behind.
		const attempts = 3
		var err error
		for attempt := 0; attempt < attempts; attempt++ {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), DefaultCallTimeout)
			err = removeStreamGeneration(ctx, l, f, name, subject, generation)
			cancel()
			if err == nil {
				return
			}
			if attempt+1 < attempts {
				time.Sleep(readerPoll * time.Duration(1<<attempt))
			}
		}
		// A permanent admin failure cannot be repaired locally. Retire the
		// generation after bounded retries so the registry itself stays bounded;
		// the transport lane remains visible for its own operator/retention policy.
		retireStreamGeneration(f, name, generation)
		if err != nil {
			f.cfg.Log.Warn("fabric: removing a finished stream after retries", "stream", name, "attempts", attempts, "err", err)
		}
	}()
}

// removeStreamGeneration serializes the destructive transport call with a new
// generation beginning on the same stream. A check followed by RemoveStream
// without this lock has a gap in which a retry can create its lane and then
// have the predecessor delete it.
func removeStreamGeneration(ctx context.Context, l bus.Limits, f *Fabric, name, subject string, generation uint64) error {
	key := streamGenerationKey{f: f, name: name}
	v, ok := streamGenerations.Load(key)
	if !ok {
		return nil
	}
	s := v.(*streamGenerationState)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired || s.gen != generation {
		return nil
	}
	err := l.RemoveStream(ctx, subject)
	if err != nil {
		return err
	}
	// The transport accepted deletion. Retiring and removing the registry entry
	// bounds it; a concurrent starter that loaded this state waits on mu,
	// observes retired, and retries against a fresh entry rather than incrementing
	// a detached one.
	s.retired = true
	streamGenerations.CompareAndDelete(key, s)
	return nil
}

func retireStreamGeneration(f *Fabric, name string, generation uint64) {
	key := streamGenerationKey{f: f, name: name}
	v, ok := streamGenerations.Load(key)
	if !ok {
		return
	}
	s := v.(*streamGenerationState)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired || s.gen != generation {
		return
	}
	s.retired = true
	streamGenerations.CompareAndDelete(key, s)
}

func readerCount(ctx context.Context, b bus.Bus, subject string) (int, error) {
	readers, ok := b.(bus.Readers)
	if !ok {
		// A transport without reader introspection cannot provide the terminal
		// acknowledgement protocol. Treat it as acknowledged; the bounded
		// retention timer still protects failed streams.
		return 0, nil
	}
	return readers.StreamReaders(ctx, subject)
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
		epoch := worker.CallEpoch(ctx)
		if epoch == 0 {
			// A Command has no coordinator-owned task row and therefore no fenced
			// successful Complete ACK after the handler returns. Publishing EOS on
			// that lane cannot use the post-commit handshake below.
			return nil, &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: streaming capability " + cap.Name + " is unsupported on the Command lane"}
		}
		// The epoch rides on every frame. A retry keeps the task id (store.Fail
		// puts the same row back to pending), so attempt 2 publishes into the
		// flow attempt 1 already wrote — and this is the one worker-originated
		// write with no fenced statement behind it. Without the epoch a
		// retried transcript is the two attempts concatenated, which is silent
		// data corruption rather than a lost result.
		name := StreamOf(cap.Name, id)
		out, err := broadcast[O](f, name, pol, epoch)
		if err != nil {
			return nil, err
		}
		// Wait for the caller before the first frame. §12's Reliable lane is
		// interest-retained on both transports, so a frame published while
		// nothing is subscribed is gone — and the sequence §4 gives a caller is
		// Submit then Stream[O](StreamOf(cap, id)), with Submit returning
		// before the worker is even assigned. Without this the handler races
		// its own caller with no primitive for either to win with, and the
		// loser is the whole transcript: the caller sees an empty stream and
		// its own deadline, not an error.
		if err := f.waitForReader(ctx, name); err != nil {
			_ = out.discard()
			f.removeStreamLater(name, true, out.generation)
			return nil, err
		}
		if err := h(ctx, in, out); err != nil {
			// No end-of-stream: this attempt's frames are void, and a
			// terminator would tell the caller a failed transcript was whole.
			_ = out.discard()
			f.removeStreamLater(name, true, out.generation)
			return nil, err
		}
		// EOS is irreversible to a receiver, so returning successfully only
		// registers it. The worker invokes this closure after the coordinator
		// ACKs the fenced successful Complete; every other attempt exit takes the
		// discard branch and publishes no terminal frame.
		if err := worker.RegisterPostCommit(ctx, func() error {
			if err := out.Close(); err != nil {
				_ = out.discard()
				f.removeStreamLater(name, true, out.generation)
				return err
			}
			f.removeStreamLater(name, false, out.generation)
			return nil
		}, func() {
			_ = out.discard()
			f.removeStreamLater(name, true, out.generation)
		}); err != nil {
			_ = out.discard()
			f.removeStreamLater(name, true, out.generation)
			return nil, err
		}
		// The result is the stream; the Complete carries nothing but the fact
		// that the producer finished, which is what Await returns.
		return nil, nil
	}); err != nil {
		return err
	}
	return f.advertise()
}
