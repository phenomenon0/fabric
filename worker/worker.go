// Package worker is the other half of §8's handshake: it holds the reservation
// ledger that decides whether an Assign can be accepted, renews the leases it
// holds, and aborts a handler the moment a renew is refused.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// RenewEvery is a third of the coordinator's 30 s lease, so two renewals can be
// lost before the reaper acts (§16).
const (
	RenewEvery  = 10 * time.Second
	callTimeout = 5 * time.Second
)

// Handler runs one task. ctx is cancelled when the lease is lost, which is the
// only way the fabric can stop work that is about to be rejected anyway.
type Handler func(ctx context.Context, req []byte) ([]byte, error)

// RemoteError is a §4.2 error that came back from the coordinator. The root
// package converts it into a *fabric.Error; here it stays in wire form because
// worker cannot import the package that imports it.
type RemoteError struct{ E *fabricv0.Error }

func (e *RemoteError) Error() string {
	if e.E.GetMessage() == "" {
		return e.E.GetCode()
	}
	return e.E.GetCode() + ": " + e.E.GetMessage()
}

func (e *RemoteError) Code() string { return e.E.GetCode() }

// Code returns the §4.2 code an error carries, or "".
func Code(err error) string {
	var re *RemoteError
	if errors.As(err, &re) {
		return re.Code()
	}
	return ""
}

type Config struct {
	Bus            bus.Bus
	Cell           string
	ID             string
	Node           string
	BootID         string
	Build          string
	Total          map[string]int64
	MaxConcurrency uint32
	// Interval drives heartbeats and renewals. 0 means the caller drives them
	// with Heartbeat and RenewAll, which is how the tests expire a lease
	// without waiting 30 real seconds.
	Interval time.Duration
	Now      func() time.Time
	Log      *slog.Logger
	// OnDone fires after a task's Complete has been sent, with the error the
	// coordinator answered with. It is the test's join point and the adapter's
	// place to log.
	OnDone func(task string, err error)
}

type Worker struct {
	cfg    Config
	ledger *Ledger
	log    *slog.Logger
	now    func() time.Time

	mu   sync.Mutex
	caps []*fabricv0.Capability
	hs   map[string]Handler
	held map[string]*attempt

	ctx    context.Context
	cancel context.CancelFunc
	subs   []bus.Sub
	wg     sync.WaitGroup
}

type attempt struct {
	epoch  uint64
	cancel context.CancelFunc
}

func New(cfg Config) *Worker {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Cell == "" {
		cfg.Cell = "home"
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Worker{
		cfg: cfg, ledger: NewLedger(cfg.Total), log: cfg.Log, now: cfg.Now,
		hs: map[string]Handler{}, held: map[string]*attempt{},
	}
}

func (w *Worker) ID() string      { return w.cfg.ID }
func (w *Worker) Ledger() *Ledger { return w.ledger }

// Register adds a capability and its handler. Registering the same name twice
// replaces it, which is what an adapter reloading a model config does.
func (w *Worker) Register(c *fabricv0.Capability, h Handler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, existing := range w.caps {
		if existing.GetName() == c.GetName() {
			w.caps[i] = c
			w.hs[c.GetName()] = h
			return
		}
	}
	w.caps = append(w.caps, c)
	w.hs[c.GetName()] = h
}

// Advert is what the coordinator places against.
func (w *Worker) Advert() *fabricv0.Advert {
	w.mu.Lock()
	caps := append([]*fabricv0.Capability(nil), w.caps...)
	w.mu.Unlock()
	return &fabricv0.Advert{
		WorkerId: w.cfg.ID, Node: w.cfg.Node, BootId: w.cfg.BootID, Build: w.cfg.Build,
		Total:          &fabricv0.Resources{Units: w.cfg.Total},
		Free:           &fabricv0.Resources{Units: w.ledger.Free()},
		Caps:           caps,
		MaxConcurrency: w.cfg.MaxConcurrency,
	}
}

// Serve subscribes and heartbeats once, then returns; it does not block. The
// first heartbeat is synchronous so a coordinator cycle that runs immediately
// after Serve already sees this worker.
func (w *Worker) Serve(ctx context.Context) error {
	w.ctx, w.cancel = context.WithCancel(ctx)
	s, err := w.cfg.Bus.Subscribe(bus.SubjAssign(w.cfg.Cell, w.cfg.ID), "", w.onAssign)
	if err != nil {
		return err
	}
	w.subs = append(w.subs, s)
	s, err = w.cfg.Bus.Subscribe(bus.SubjCancel(w.cfg.Cell, w.cfg.ID), "", w.onCancel)
	if err != nil {
		return err
	}
	w.subs = append(w.subs, s)
	if err := w.Heartbeat(w.ctx, w.now()); err != nil {
		return err
	}
	if w.cfg.Interval > 0 {
		w.wg.Add(1)
		go w.loop()
	}
	return nil
}

func (w *Worker) loop() {
	defer w.wg.Done()
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-t.C:
			now := w.now()
			if err := w.Heartbeat(w.ctx, now); err != nil {
				w.log.Warn("fabric/worker: heartbeat", "err", err)
			}
			w.RenewAll(w.ctx, now)
		}
	}
}

// Close stops the worker and waits for its in-flight handlers.
func (w *Worker) Close() error {
	if w.cancel != nil {
		w.cancel()
	}
	for _, s := range w.subs {
		s.Unsubscribe()
	}
	w.wg.Wait()
	return nil
}

// Heartbeat publishes the advert into the workers KV with the 15 s TTL of
// §9.2. Liveness is the coordinator's judgement on last_heartbeat_at; the TTL
// is only the transport's own cleanup.
func (w *Worker) Heartbeat(ctx context.Context, now time.Time) error {
	b, err := proto.Marshal(w.Advert())
	if err != nil {
		return err
	}
	return w.cfg.Bus.Announce(ctx, bus.KeyWorker(w.cfg.Cell, w.cfg.ID), b, 15*time.Second)
}

// RenewAll sends ONE Renew covering every lease this worker holds (§5.3) and
// aborts the ones RenewAck names as lost. One message and one coordinator
// transaction per worker per tick, not one per running task.
//
// Aborting on the named leases is Temporal's rule made local: the handler is
// cancelled and its capacity released now, rather than at the end of work whose
// result is guaranteed to be discarded. A transport failure is deliberately not
// that — nothing is aborted, because giving up a lease the coordinator still
// thinks is held would free the row for a second worker while the first is
// still running the handler.
func (w *Worker) RenewAll(ctx context.Context, now time.Time) {
	w.mu.Lock()
	leases := make([]*fabricv0.LeaseRef, 0, len(w.held))
	for id, a := range w.held {
		leases = append(leases, &fabricv0.LeaseRef{TaskId: id, Epoch: a.epoch})
	}
	w.mu.Unlock()
	if len(leases) == 0 {
		return
	}

	b, err := proto.Marshal(&fabricv0.Renew{WorkerId: w.cfg.ID, Leases: leases})
	if err != nil {
		w.log.Error("fabric/worker: marshal renew", "err", err)
		return
	}
	rb, err := w.cfg.Bus.Request(ctx, bus.SubjRenew(w.cfg.Cell), b, callTimeout)
	if err != nil {
		w.log.Warn("fabric/worker: renew", "err", err)
		return
	}
	var ack fabricv0.RenewAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		w.log.Warn("fabric/worker: renew ack", "err", err)
		return
	}
	for _, id := range ack.GetLost() {
		w.log.Warn("fabric/worker: lease lost", "task", id)
		w.abort(id)
	}
}

// abort cancels a task's handler and gives its capacity back.
func (w *Worker) abort(id string) {
	w.mu.Lock()
	a := w.held[id]
	delete(w.held, id)
	w.mu.Unlock()
	if a != nil {
		a.cancel()
	}
	w.ledger.Release(id)
}

func (w *Worker) onCancel(m bus.Msg) {
	var c fabricv0.Cancel
	if err := proto.Unmarshal(m.Data, &c); err != nil {
		return
	}
	w.abort(c.GetTaskId())
}

// onAssign is the ACK half of §8's handshake. It answers on the coordinator's
// round trip, so everything here is bounded: reserve, register, launch.
func (w *Worker) onAssign(m bus.Msg) {
	var a fabricv0.Assign
	ack := &fabricv0.AssignAck{}
	if err := proto.Unmarshal(m.Data, &a); err != nil {
		ack.Reason = "undecodable assign"
		w.respond(m, ack)
		return
	}
	ack.TaskId, ack.Epoch = a.GetTaskId(), a.GetEpoch()

	w.mu.Lock()
	h, known := w.hs[a.GetTask().GetCapability()]
	w.mu.Unlock()
	switch {
	case !known:
		ack.Reason = "no such capability: " + a.GetTask().GetCapability()
	case !w.ledger.Reserve(a.GetTaskId(), a.GetReserve().GetUnits()):
		// The coordinator's view was a heartbeat stale, or this task is
		// already held. Either way the ledger, not the coordinator, decides.
		ack.Reason = "insufficient free resources"
	default:
		ack.Accepted = true
		w.start(&a, h)
	}
	ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
	w.respond(m, ack)
}

// start registers the attempt before replying, so a renew that runs between
// the ACK and the first line of the handler still finds the task.
func (w *Worker) start(a *fabricv0.Assign, h Handler) {
	ctx, cancel := context.WithCancel(w.ctx)
	w.mu.Lock()
	w.held[a.GetTaskId()] = &attempt{epoch: a.GetEpoch(), cancel: cancel}
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.run(ctx, a, h)
	}()
}

func (w *Worker) run(ctx context.Context, a *fabricv0.Assign, h Handler) {
	id, epoch := a.GetTaskId(), a.GetEpoch()
	defer func() {
		w.mu.Lock()
		if cur := w.held[id]; cur != nil && cur.epoch == epoch {
			delete(w.held, id)
		}
		w.mu.Unlock()
		w.ledger.Release(id)
	}()

	// START is fenced like every other worker write: if it is refused this
	// attempt never legitimately began, and running the handler anyway would
	// be work whose result is guaranteed to be discarded.
	if err := w.call(w.ctx, bus.SubjStart(w.cfg.Cell), &fabricv0.Start{
		TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID,
	}); err != nil {
		w.log.Warn("fabric/worker: start", "task", id, "err", err)
		if w.cfg.OnDone != nil {
			w.cfg.OnDone(id, err)
		}
		return
	}

	out, herr := h(ctx, a.GetTask().GetPayload())

	c := &fabricv0.Complete{TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID}
	if herr != nil {
		c.Outcome = &fabricv0.Complete_Error{Error: wireErr(herr)}
	} else {
		c.Outcome = &fabricv0.Complete_Result{Result: out}
	}
	// Sent on the worker's context, not the task's: a cancelled attempt still
	// has to report, and reporting on a cancelled context would drop it.
	err := w.call(w.ctx, bus.SubjComplete(w.cfg.Cell), c)
	if err != nil {
		w.log.Warn("fabric/worker: complete", "task", id, "err", err)
	}
	if w.cfg.OnDone != nil {
		w.cfg.OnDone(id, err)
	}
}

// wireErr names a handler failure in §4.2's vocabulary. Invariant VIII is that
// a remote failure is never a bare Go error, so an unclassified one is not
// passed through: it becomes WORKER_LOST, the one code of the thirteen that
// means "this attempt produced no result and the fabric may try again", with
// the original text kept as the message.
func wireErr(err error) *fabricv0.Error {
	var coded interface{ Proto() *fabricv0.Error }
	if errors.As(err, &coded) {
		return coded.Proto()
	}
	var re *RemoteError
	if errors.As(err, &re) {
		return re.E
	}
	switch {
	case errors.Is(err, context.Canceled):
		return &fabricv0.Error{Code: "CANCELLED", Message: err.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return &fabricv0.Error{Code: "TIMEOUT", Retryable: true, Message: err.Error()}
	}
	return &fabricv0.Error{
		Code: "WORKER_LOST", Retryable: true, Message: err.Error(),
		Hint: "handler returned an error with no fabric code",
	}
}

func (w *Worker) respond(m bus.Msg, ack *fabricv0.AssignAck) {
	if m.Reply == nil {
		return
	}
	b, err := proto.Marshal(ack)
	if err != nil {
		w.log.Error("fabric/worker: marshal ack", "err", err)
		return
	}
	m.Reply(b)
}

// call sends one fenced statement and decodes the coordinator's answer: empty
// means it landed, anything else is a §4.2 error.
func (w *Worker) call(ctx context.Context, subject string, m proto.Message) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	rb, err := w.cfg.Bus.Request(ctx, subject, b, callTimeout)
	if err != nil {
		return err
	}
	if len(rb) == 0 {
		return nil
	}
	var we fabricv0.Error
	if err := proto.Unmarshal(rb, &we); err != nil {
		return err
	}
	return &RemoteError{E: &we}
}
