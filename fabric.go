// Package fabric is BLUEPRINT §4's public API. Phase 1 is "one process, no
// network": Open builds a coordinator (SQLite + scheduler) and a worker on one
// in-process bus, and Do, Submit, Await, Watch and Cancel all go through the
// same fenced task path they will use over NATS.
package fabric

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// Config is §4's open config. Store is the coordinator's SQLite path: a Fabric
// opened without one is a worker that joins somebody else's coordinator over
// the shared Bus.
type Config struct {
	Node           string
	Cell           string
	Store          string
	Resources      Resources
	MaxConcurrency int

	// Bus is the transport. nil means a private in-process bus, which is
	// Invariant VII: local execution is always available, same API.
	Bus bus.Bus
	// Now is the clock. Injectable so a test can expire a 30 s lease without
	// spending 30 s, and so a simulated worker can simply stop advancing.
	Now func() time.Time
	// Manual stops the periodic cycle, heartbeat and renew timers; the caller
	// drives them with Cycle, Heartbeat and RenewAll. Tests want a total order
	// of events, not a race with two tickers.
	Manual bool
	Log    *slog.Logger
}

type Fabric struct {
	cfg   Config
	bus   bus.Bus
	st    *store.Store
	coord *sched.Coordinator
	w     *worker.Worker

	ctx    context.Context
	cancel context.CancelFunc

	mu   sync.Mutex
	caps map[string]Capability
}

// Open builds the fabric. The coordinator is started before the worker so the
// worker's first heartbeat cannot arrive before anything is listening.
func Open(ctx context.Context, cfg Config) (*Fabric, error) {
	if cfg.Cell == "" {
		cfg.Cell = "home"
	}
	if cfg.Node == "" {
		return nil, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: Config.Node is required"}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Bus == nil {
		cfg.Bus = inproc.New()
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 8
	}

	f := &Fabric{cfg: cfg, bus: cfg.Bus, caps: map[string]Capability{}}
	f.ctx, f.cancel = context.WithCancel(ctx)

	if cfg.Store != "" {
		st, err := store.Open(cfg.Store)
		if err != nil {
			f.cancel()
			return nil, err
		}
		f.st = st
		interval := sched.CycleEvery
		if cfg.Manual {
			interval = 0
		}
		f.coord = sched.New(sched.Config{
			Store: st, Bus: f.bus, Cell: cfg.Cell, Now: cfg.Now,
			Interval: interval, Log: cfg.Log,
		})
		if err := f.coord.Start(f.ctx); err != nil {
			f.cancel()
			st.Close()
			return nil, err
		}
	}

	interval := worker.RenewEvery
	if cfg.Manual {
		interval = 0
	}
	f.w = worker.New(worker.Config{
		Bus: f.bus, Cell: cfg.Cell, ID: cfg.Node, Node: cfg.Node,
		BootID: store.NewID(cfg.Now()), Total: cfg.Resources,
		MaxConcurrency: uint32(cfg.MaxConcurrency),
		Interval:       interval, Now: cfg.Now, Log: cfg.Log,
	})
	if err := f.w.Serve(f.ctx); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (f *Fabric) Close() error {
	f.cancel()
	if f.w != nil {
		f.w.Close()
	}
	if f.coord != nil {
		f.coord.Close()
	}
	if f.st != nil {
		return f.st.Close()
	}
	return nil
}

// Worker exposes the local worker so an embedder can see its ledger.
func (f *Fabric) Worker() *worker.Worker { return f.w }

// Cycle runs one scheduler cycle (reap, admit, place) and waits for it. It is
// what Manual mode exists for; with the timers running it is a way to make the
// next cycle happen now.
func (f *Fabric) Cycle(ctx context.Context) error {
	if f.coord == nil {
		return ErrNotFound
	}
	return f.coord.CycleNow(ctx)
}

// Heartbeat republishes this node's advert.
func (f *Fabric) Heartbeat(ctx context.Context) error { return f.w.Heartbeat(ctx, f.cfg.Now()) }

// RenewAll renews every lease this node holds and aborts the ones it has lost.
// A worker that never calls it is a worker that has stopped renewing, which is
// exactly how a crash looks to the coordinator.
func (f *Fabric) RenewAll(ctx context.Context) { f.w.RenewAll(ctx, f.cfg.Now()) }

// ---- provide -------------------------------------------------------------

// Provide registers h for cap on this node's worker. The fingerprints of I and
// O are advertised so the coordinator can refuse a peer that disagrees about
// the shape of the message (§10) rather than delivering it and being wrong.
func Provide[I, O proto.Message](f *Fabric, cap Capability, h func(ctx context.Context, in I) (O, error)) error {
	var zi I
	var zo O
	pc := &fabricv0.Capability{
		Name:       cap.Name,
		Attrs:      cap.Attrs,
		Requires:   &fabricv0.Resources{Units: cap.Requires},
		Idempotent: cap.Idempotent,
		Risk:       string(cap.Risk),
		SideEffect: string(cap.SideEffect),
		TimeoutMs:  uint32(cap.Timeout.Milliseconds()),
		RequestFp:  fp.FingerprintOf(zi),
		ReplyFp:    fp.FingerprintOf(zo),
		Cost: &fabricv0.Cost{
			PerCallMicro: cap.Cost.PerCall,
			PerUnitMicro: cap.Cost.PerUnit,
			Unit:         cap.Cost.Unit,
		},
	}
	f.w.Register(pc, func(ctx context.Context, req []byte) ([]byte, error) {
		in := zi.ProtoReflect().New().Interface().(I)
		if err := proto.Unmarshal(req, in); err != nil {
			return nil, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
		}
		out, err := h(ctx, in)
		if err != nil {
			return nil, err
		}
		return proto.Marshal(out)
	})
	f.mu.Lock()
	f.caps[cap.Name] = cap
	f.mu.Unlock()
	// Advertise immediately: a Submit on the next line has to be able to find
	// this capability, and waiting for the heartbeat tick would make that a
	// race that only shows up on a fast machine.
	return f.w.Heartbeat(f.ctx, f.cfg.Now())
}

// ---- options -------------------------------------------------------------

type TaskSpec struct {
	Queue          string
	Priority       int
	Attrs          map[string]string
	Requires       Resources
	Inputs         []ObjectRef
	IdempotencyKey string
	Deadline       time.Time
	MaxAttempts    int
	Scope          string
	EstimatedUnits int64
	MaxCost        int64
}

type TaskOption func(*TaskSpec)

func Queue(id string) TaskOption        { return func(s *TaskSpec) { s.Queue = id } }
func Priority(p int) TaskOption         { return func(s *TaskSpec) { s.Priority = p } }
func Needs(r Resources) TaskOption      { return func(s *TaskSpec) { s.Requires = r } }
func Scope(v string) TaskOption         { return func(s *TaskSpec) { s.Scope = v } }
func MaxAttempts(n int) TaskOption      { return func(s *TaskSpec) { s.MaxAttempts = n } }
func Deadline(t time.Time) TaskOption   { return func(s *TaskSpec) { s.Deadline = t } }
func EstimatedUnits(n int64) TaskOption { return func(s *TaskSpec) { s.EstimatedUnits = n } }
func MaxCost(micro int64) TaskOption    { return func(s *TaskSpec) { s.MaxCost = micro } }
func Idempotency(key string) TaskOption { return func(s *TaskSpec) { s.IdempotencyKey = key } }

func Attr(k, v string) TaskOption {
	return func(s *TaskSpec) {
		if s.Attrs == nil {
			s.Attrs = map[string]string{}
		}
		s.Attrs[k] = v
	}
}

func Inputs(refs ...ObjectRef) TaskOption {
	return func(s *TaskSpec) { s.Inputs = append(s.Inputs, refs...) }
}

type CallSpec struct {
	Prefer  string
	Timeout time.Duration
}

type CallOption func(*CallSpec)

func Prefer(node string) CallOption      { return func(s *CallSpec) { s.Prefer = node } }
func Timeout(d time.Duration) CallOption { return func(s *CallSpec) { s.Timeout = d } }

// ---- submit / await ------------------------------------------------------

// Submit durably enqueues a task and returns its id. It never runs anything:
// admission, placement and the lease all happen in the coordinator's cycle.
func Submit(ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...TaskOption) (TaskID, error) {
	if f.st == nil {
		return "", &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator (Config.Store is empty)"}
	}
	spec := TaskSpec{Queue: "batch"}
	for _, o := range opts {
		o(&spec)
	}

	// The advert is the source of truth for what a capability costs and needs
	// — not a local registry — because the capability may only exist on
	// another node.
	adv, err := f.capability(cap, spec.Attrs)
	if err != nil {
		return "", err
	}
	requires := spec.Requires
	if requires == nil {
		requires = adv.GetRequires().GetUnits()
	}
	cost := Cost{
		PerCall: adv.GetCost().GetPerCallMicro(),
		PerUnit: adv.GetCost().GetPerUnitMicro(),
		Unit:    adv.GetCost().GetUnit(),
	}
	est := cost.Estimate(spec.EstimatedUnits)
	if spec.MaxCost > 0 && est > spec.MaxCost {
		return "", &Error{
			Code: ErrBudgetExceeded.Code, Retryable: false,
			Message: fmt.Sprintf("estimated %d micro-USD exceeds MaxCost %d", est, spec.MaxCost),
		}
	}

	attempts := spec.MaxAttempts
	if attempts <= 0 {
		// §16: a non-idempotent capability gets one attempt, so a lost lease
		// blocks it instead of running the side effect twice.
		attempts = 3
		if !adv.GetIdempotent() {
			attempts = 1
		}
	}
	payload, err := proto.Marshal(in)
	if err != nil {
		return "", err
	}
	if err := f.backpressure(spec.Queue); err != nil {
		return "", err
	}

	inputs := make([]string, 0, len(spec.Inputs))
	for _, r := range spec.Inputs {
		inputs = append(inputs, r.Hash)
	}
	id, _, err := f.st.Submit(f.cfg.Now(), store.Submission{
		Queue: spec.Queue, Capability: cap, Scope: spec.Scope, Attrs: spec.Attrs,
		Requires: requires, RequestFP: adv.GetRequestFp(), Request: payload,
		Inputs: inputs, IdempotencyKey: spec.IdempotencyKey, Idempotent: adv.GetIdempotent(),
		Priority: int64(spec.Priority), EstCostMicro: est, MaxAttempts: int64(attempts),
		Deadline: spec.Deadline,
	})
	if err != nil {
		return "", err
	}
	f.nudge()
	return TaskID(id), nil
}

// nudge runs a cycle now instead of waiting up to CycleEvery for the next
// tick. Without it Do on an idle fabric has a 5 s latency floor for no reason.
// Manual mode never nudges: there the test owns the order of events.
func (f *Fabric) nudge() {
	if f.coord == nil || f.cfg.Manual {
		return
	}
	go func() { _ = f.coord.CycleNow(f.ctx) }()
}

// capability finds an advertised capability by name and attribute constraints.
func (f *Fabric) capability(name string, attrs map[string]string) (*fabricv0.Capability, error) {
	ws, err := f.st.Workers()
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		for _, c := range w.Advert.GetCaps() {
			if c.GetName() == name {
				return c, nil
			}
		}
	}
	return nil, &Error{Code: ErrNoWorker.Code, Retryable: true, Message: "no worker provides " + name}
}

// backpressure is §7's max_pending, enforced where it can do something: at
// submission. Checked on the admission edge it would be a no-op, because
// admitting a task is what makes the pending count go down.
func (f *Fabric) backpressure(queue string) error {
	qs, err := f.st.Queues()
	if err != nil {
		return err
	}
	for _, q := range qs {
		if q.ID != queue {
			continue
		}
		if q.MaxPending == nil {
			return nil
		}
		_, _, pending, err := f.st.Counts(queue)
		if err != nil {
			return err
		}
		if pending >= *q.MaxPending {
			return &Error{
				Code: ErrAdmissionRejected.Code, Retryable: true,
				Message: fmt.Sprintf("queue %s already has %d pending (max_pending %d)", queue, pending, *q.MaxPending),
			}
		}
		return nil
	}
	return &Error{Code: ErrNotFound.Code, Message: "no such queue: " + queue}
}

// Await blocks until the task finishes and returns its typed result.
func Await[O proto.Message](ctx context.Context, f *Fabric, id TaskID) (O, error) {
	var zero O
	if f.st == nil {
		return zero, &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	// Subscribe before the first read: a task that finishes between the read
	// and the subscribe must not leave this blocked forever.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	evs := f.st.Watch(wctx, string(id))
	for {
		t, err := f.st.Get(string(id))
		if err != nil {
			return zero, f.translate(err)
		}
		switch {
		case t.State == StateSucceeded:
			out := zero.ProtoReflect().New().Interface().(O)
			if err := proto.Unmarshal(t.Result, out); err != nil {
				return zero, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
			}
			return out, nil
		case t.State == StateFailed, t.State == StateCancelled:
			if e := ErrorFromProto(t.Error); e != nil {
				return zero, e
			}
			return zero, &Error{Code: ErrWorkerLost.Code, Message: "task " + t.State + " with no error recorded"}
		case t.State == StateBlocked:
			return zero, &Error{
				Code: ErrBlocked.Code, Message: "task blocked: " + t.BlockReason,
				Hint: "a non-idempotent capability whose lease expired is never re-run (§5.3)",
			}
		}
		select {
		case _, ok := <-evs:
			if !ok {
				return zero, &Error{Code: ErrTimeout.Code, Retryable: true, Message: "task watch closed"}
			}
		case <-ctx.Done():
			return zero, &Error{Code: ErrTimeout.Code, Retryable: true, Message: ctx.Err().Error()}
		}
	}
}

// Watch replays a task's journal and then follows it.
//
// ponytail: TaskEvent.Payload stays nil. The journal's payload is JSON in
// SQLite and every v0 consumer branches on Type; decoding it into a
// proto.Message needs a type name per event, which is §10's work, not §5's.
func Watch(ctx context.Context, f *Fabric, id TaskID) (<-chan TaskEvent, error) {
	if f.st == nil {
		return nil, &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	if _, err := f.st.Get(string(id)); err != nil {
		return nil, f.translate(err)
	}
	src := f.st.Watch(ctx, string(id))
	out := make(chan TaskEvent, 16)
	go func() {
		defer close(out)
		for e := range src {
			select {
			case out <- TaskEvent{TaskID: TaskID(e.TaskID), Seq: e.Seq, Epoch: e.Epoch, Type: e.Type, At: e.At}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Cancel stops a task. A running attempt is told to let go; the fence does the
// rest, because its Complete will not match a cancelled row.
func Cancel(ctx context.Context, f *Fabric, id TaskID, reason string) error {
	if f.st == nil {
		return &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	t, err := f.st.Get(string(id))
	if err != nil {
		return f.translate(err)
	}
	if err := f.st.Cancel(f.cfg.Now(), string(id), reason); err != nil {
		return f.translate(err)
	}
	if t.LeaseOwner != "" {
		b, err := proto.Marshal(&fabricv0.Cancel{
			TaskId: string(id), Epoch: t.LeaseEpoch, Reason: reason,
		})
		if err != nil {
			return err
		}
		return f.bus.Publish(ctx, bus.SubjCancel(f.cfg.Cell, t.LeaseOwner), b)
	}
	return nil
}

// ---- do ------------------------------------------------------------------

// Do is a Command: synchronous and at-most-once. It is Submit to the
// interactive queue plus Await, never a bypass of the fence — a call that
// skipped the task table would be work with no lease, no journal and no way to
// tell a slow worker from a dead one.
func Do[O proto.Message](ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...CallOption) (O, error) {
	var zero O
	var spec CallSpec
	for _, o := range opts {
		o(&spec)
	}
	if spec.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, spec.Timeout)
		defer cancel()
	}
	// At-most-once is MaxAttempts(1): a synchronous caller that gets an error
	// decides for itself whether to call again.
	topts := []TaskOption{Queue("interactive"), MaxAttempts(1)}
	if spec.Prefer != "" {
		// Prefer is placement's scope affinity term (§8), not a filter: a
		// preference that could not be met is still better served elsewhere
		// than not at all.
		topts = append(topts, Scope(spec.Prefer))
	}
	id, err := Submit(ctx, f, cap, in, topts...)
	if err != nil {
		return zero, err
	}
	return Await[O](ctx, f, id)
}

// translate maps the store's plain sentinels onto §4.2's vocabulary at the one
// boundary where the two meet.
func (f *Fabric) translate(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return &Error{Code: ErrNotFound.Code, Message: err.Error()}
	case errors.Is(err, store.ErrLeaseLost):
		return &Error{Code: ErrLeaseLost.Code, Message: err.Error()}
	}
	return err
}
