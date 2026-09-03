// Package worker is the other half of §8's handshake: it holds the reservation
// ledger that decides whether an Assign can be accepted, renews the leases it
// holds, and aborts a handler the moment a renew is refused.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/telemetry"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// RenewEvery is a third of the coordinator's 30 s lease, so two renewals can be
// lost before the reaper acts (§16). HeartbeatEvery is §5.3's and §6's own
// number and is deliberately smaller: the advert lives in a bucket whose TTL is
// 15 s, so announcing every 10 s survives no lost heartbeat at all — one
// reconnect backoff or one slow JetStream write and a live worker disappears
// from placement. At 5 s two can be lost, which is what §6 says the number is
// for. Config.Interval drives both, so a worker set to HeartbeatEvery renews
// twice as often as it must, which is one batched request per worker per tick.
const (
	RenewEvery     = 10 * time.Second
	HeartbeatEvery = 5 * time.Second
	// CallTimeout bounds every worker-originated request (START, PROGRESS,
	// COMPLETE, RENEW). It is exported because it is half of a protocol
	// agreement: the coordinator's placement pass must not hold its single
	// goroutine for longer than this (sched.placeBudget), or a healthy
	// worker's renew times out while the coordinator is busy talking to an
	// unhealthy one.
	CallTimeout = 5 * time.Second
)

// Handler runs one task. ctx is cancelled when the lease is lost, which is the
// only way the fabric can stop work that is about to be rejected anyway.
type Handler func(ctx context.Context, req []byte) ([]byte, error)

// callIDKey carries the id of the call a handler is running under. A streaming
// capability (§4's ProvideStream) publishes on a subject derived from it, and
// the caller — who knows the task id it submitted — subscribes to the same one.
//
// It travels in the context rather than in Handler's signature because it is
// the only thing about a call that a *streaming* handler needs and an ordinary
// one does not: widening Handler would make every adapter take an argument to
// ignore.
type callIDKey struct{}

// CallID is the task id (task lane) or envelope id (command lane) of the call
// ctx belongs to, or "" outside a handler.
func CallID(ctx context.Context) string {
	id, _ := ctx.Value(callIDKey{}).(string)
	return id
}

// WithCallID is how a caller outside this package builds the same context a
// handler sees. Only tests need it; the worker sets it on the two lanes below.
func WithCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, callIDKey{}, id)
}

// callEpochKey carries the lease epoch of the attempt a handler is running
// under. A streaming handler needs it for the same reason every other
// worker-originated write does: a retry keeps the task id, so the stream a
// second attempt publishes on is the one the first attempt already wrote into,
// and only the epoch tells the two apart (Invariant I on the stream lane).
type callEpochKey struct{}

// CallEpoch is the lease epoch of the attempt ctx belongs to, or 0 on a lane
// that has no lease (a Command).
func CallEpoch(ctx context.Context) uint64 {
	e, _ := ctx.Value(callEpochKey{}).(uint64)
	return e
}

// WithCallEpoch is WithCallID's other half, for the same reason.
func WithCallEpoch(ctx context.Context, epoch uint64) context.Context {
	return context.WithValue(ctx, callEpochKey{}, epoch)
}

// costKey carries §8.5's actual: the micro-USD a handler says the call really
// cost, reported back on Complete.cost_micro so the queue's window counter can
// be corrected from the actual instead of standing at the estimate forever.
//
// It travels in the context for the same reason CallID does — widening Handler
// would make every free local adapter take an argument it ignores — and it is a
// pointer to a sink rather than a value because the handler writes it, not the
// caller.
type costKey struct{}

type costSink struct {
	set   atomic.Bool
	micro atomic.Int64
}

// ReportCost records what this call cost in micro-USD. Reporting zero is not
// the same as reporting nothing: §8.5 gives cost_micro explicit presence
// precisely so a free capability can say "free" and have the estimate
// corrected, while an adapter that knows nothing leaves the estimate standing.
//
// A no-op outside a task attempt. A Command has no task row, so there is no
// queue window to correct.
func ReportCost(ctx context.Context, micro int64) {
	s, _ := ctx.Value(costKey{}).(*costSink)
	if s == nil {
		return
	}
	s.micro.Store(micro)
	s.set.Store(true)
}

// placedKey carries the attrs of the capability instance §8 chose for this
// attempt (Assign.cap_attrs).
type placedKey struct{}

// Placed is the capability instance placement picked, as its attrs. It is the
// authoritative answer to "which of this adapter's entries is this call for":
// the coordinator scored one entry, reserved that entry's requires and leased
// against it, so an adapter that re-decides from the request body can run
// weights the fabric never booked (Invariant XI).
//
// Nil on the Command lane (§4: Do has no placement and no reservation) and in
// any context this package did not build, so a handler that finds nothing here
// is free to make its own choice.
func Placed(ctx context.Context) map[string]string {
	m, _ := ctx.Value(placedKey{}).(map[string]string)
	return m
}

// workerKey carries the worker running an attempt, so a handler can read the
// fence it is running behind.
type workerKey struct{}

// Holds reports whether the worker running this attempt still owns its lease at
// the epoch the handler was started with.
//
// It exists for §12's stream lane, which is the one worker-originated write
// with no fenced statement behind it: a handler that returns normally in the
// window between losing its lease and being cancelled would publish the
// end-of-stream frame, and a receiver turns that into io.EOF — handing the
// caller the *losing* attempt's prefix as a complete transcript while the
// winner's frames are dropped. §5.3's Temporal rule, one level down: check the
// fence before the write, not after it.
//
// True on a lane with no lease (a Command) and for any context this package did
// not build: the question is whether a fence has been taken away, and a call
// that never had one has not lost one.
func Holds(ctx context.Context) bool {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	id := CallID(ctx)
	if w == nil || id == "" {
		return true
	}
	return w.holds(id, CallEpoch(ctx))
}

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
	// Objects is this node's CAS (§11). Without one the worker can neither
	// read a spilled payload nor spill a result of its own, so a capability
	// whose inputs are bulk data simply cannot run here — which is a coded
	// refusal, not a silent truncation.
	Objects *object.Store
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
	// StallTimeout bounds how long an attempt may hold its lease without
	// advancing. Renewal is a ticker: it proves the worker process is
	// scheduled, never that the handler is moving, so a handler wedged on a
	// dead socket renews forever, holds its reservation forever, and no part of
	// the fleet disagrees. Past this much silence the worker stops renewing
	// that attempt and cancels it — the coordinator's reaper then requeues the
	// row exactly as it does for a worker that died, which is the path the live
	// suite already exercises.
	//
	// Evidence of advance is ReportProgress, so this only bounds handlers that
	// report. 0 disables it, which is the honest default: a handler that says
	// nothing is indistinguishable from one that is wedged, and killing it on a
	// clock the operator did not choose trades a hang for a data loss.
	StallTimeout time.Duration
}

type Worker struct {
	cfg    Config
	ledger *Ledger
	log    *slog.Logger
	now    func() time.Time

	// coordEpoch is Invariant XV's high-water mark: the fence lifted one
	// level. A message from a coordinator that has already been superseded is
	// refused rather than obeyed, because two coordinators believing they are
	// current is precisely the split-brain the epoch exists to survive.
	coordEpoch atomic.Uint64

	mu      sync.Mutex
	serving bool
	// draining is §6's advertised drain, set by Drain and cleared by nothing:
	// a worker that has decided to go away does not change its mind, it exits.
	draining bool
	caps     []*fabricv0.Capability
	hs       map[string]Handler
	held     map[string]*attempt
	cmds     map[string]bus.Sub

	ctx    context.Context
	cancel context.CancelFunc
	subs   []bus.Sub
	wg     sync.WaitGroup
}

type attempt struct {
	epoch  uint64
	cancel context.CancelFunc
	// expires is the lease_until the Assign carried, pushed forward by every
	// renew the coordinator answers. Zero means the coordinator granted no
	// deadline, which is what the command lane and the worker's own tests do.
	expires time.Time
	// ttl is the lease length inferred from that first grant, so a renew can
	// extend the deadline without a second field on the wire.
	ttl time.Duration
	// advanced is the last time this attempt gave evidence of doing work: the
	// moment the handler was dispatched, pushed forward by every ReportProgress.
	// It is not the last renew — renew is a timer, and a timer says the process
	// is scheduled, not that the work is moving. Config.StallTimeout reads this.
	advanced time.Time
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
		hs: map[string]Handler{}, held: map[string]*attempt{}, cmds: map[string]bus.Sub{},
	}
}

func (w *Worker) ID() string      { return w.cfg.ID }
func (w *Worker) Ledger() *Ledger { return w.ledger }

// Register adds a capability and its handler. Registering the same name twice
// replaces it, which is what an adapter reloading a model config does.
//
// It also binds §9.2's Command lane for the capability, because §4 says Do is
// synchronous with no queue and no lease: a Command never becomes a task row,
// so the only thing that can answer one is a subscriber on
// fabric.<cell>.cmd.<name>.
func (w *Worker) Register(c *fabricv0.Capability, h Handler) error {
	return w.RegisterAll(c.GetName(), []*fabricv0.Capability{c}, h)
}

// RegisterAll advertises several instances of one capability name behind a
// single handler, replacing every instance of that name this worker had.
//
// §6's advert is a list, not a map: the depths-mac example in §15.1 carries two
// `llm.generate` entries with different attrs, and §8's filter picks between
// them by attrs. One entry per name made that unrepresentable — the second
// Register of `llm.generate` silently erased the first, so a node with six
// models advertised one and placement could never see residency (§8.1) as a
// choice.
//
// The handler is still per name. Which instance a call is for travels in the
// request (the `model` field), not in the dispatch: every model behind
// llama-swap is the same HTTP call with a different string, and a handler per
// entry would be six closures over one function.
//
// Replacing the whole set rather than merging is what the 5 s residency ticker
// needs. `loaded` is an attribute that flips, so a merge keyed on (name, attrs)
// would append a second entry for the same model on every swap and the advert
// would grow without bound.
func (w *Worker) RegisterAll(name string, cs []*fabricv0.Capability, h Handler) error {
	for _, c := range cs {
		if c.GetName() != name {
			return fmt.Errorf("fabric/worker: capability %q registered under name %q", c.GetName(), name)
		}
	}
	w.mu.Lock()
	kept := w.caps[:0:0]
	for _, existing := range w.caps {
		if existing.GetName() != name {
			kept = append(kept, existing)
		}
	}
	w.caps = append(kept, cs...)
	w.hs[name] = h
	bind := w.serving && w.cmds[name] == nil
	w.mu.Unlock()
	if !bind {
		return nil
	}
	return w.bindCmd(name)
}

// riskRank orders §14's first axis. The two-axis model is control-deck's, and
// the order is the one its gate uses: read_only is the only rung that is never
// gated, dangerous is always.
var riskRank = map[string]int{
	"read_only": 0, "low_write": 1, "medium_write": 2,
	"high_write": 3, "sensitive": 4, "dangerous": 5,
}

// sideEffects is §14's second axis. It is a set rather than a rank because the
// gate reads it as "does this need a human", not as an order.
var sideEffects = map[string]bool{
	"none": false, "reversible": false, "persistent": false, "external": false,
	"destructive": true, "security_sensitive": true,
}

// NeedsApproval is §14's gate: Risk at or above high_write, or a side effect
// that cannot be undone or that touches security, needs a human before the
// capability runs.
//
// Fail-closed on a value this vocabulary does not know, on BOTH axes (§14, the
// deck's gate.ts): both are free-form strings on the wire, so a newer peer — or
// a typo — advertising side_effect="irreversible" is exactly the case the rule
// is for, and treating only `risk` that way left the axis that names the damage
// failing open.
//
// It lives here rather than in the root package because the Command lane is the
// other place the gate has to run and this package cannot import that one; the
// root's Submit gate calls straight through.
//
// ponytail: a capability that declares *nothing* passes on both axes. The
// absence of a declaration is not an unknown value — most adapters in this repo
// do not classify themselves yet, and treating the empty string as dangerous
// would put every task in the fabric behind a human. Flip it the day §15's
// adapter table is complete enough that a missing classification is a bug.
func NeedsApproval(risk, sideEffect string) bool {
	if sideEffect != "" {
		need, known := sideEffects[sideEffect]
		if !known || need {
			return true
		}
	}
	if risk == "" {
		return false
	}
	rank, known := riskRank[risk]
	return !known || rank >= riskRank["high_write"]
}

// bindCmd subscribes the Command lane with queue group <name>, so one Do
// reaches exactly one provider of the capability (§9.2).
//
// ponytail: a Command takes no ledger reservation. §4 gives it no lease and no
// queue, so there is nothing to fence a reservation against and nothing to
// release it on a lost lease; MaxConcurrency is the transport's problem the day
// commands need to be throttled.
func (w *Worker) bindCmd(name string) error {
	s, err := w.cfg.Bus.Subscribe(bus.SubjCmd(w.cfg.Cell, name), name, func(m bus.Msg) { w.onCmd(name, m) })
	if err != nil {
		return err
	}
	// And the same capability addressed to this node, which is what
	// fabric.Prefer asks for. Queue group <name> here too: the subject already
	// names one machine, so the group cannot send the request anywhere else,
	// and what it does prevent is the same machine running the handler twice.
	// Two processes on one node is a supported shape — §21 makes
	// `-adapters llamaswap,openai` a startup error, so a node serving two
	// backends runs two workers and `probe` composes into both — and without a
	// group both of them execute a pinned Do while Request keeps the first
	// reply and drops the rest. §4 calls Do at-most-once and Invariant XII says
	// a Command to a device is never auto-retried; Prefer exists for exactly
	// that lane (§15.2's display.*/system.reboot on the Pi), where a duplicate
	// delivery is a second reboot.
	at, err := w.cfg.Bus.Subscribe(bus.SubjCmdAt(w.cfg.Cell, w.cfg.Node, name), name, func(m bus.Msg) { w.onCmd(name, m) })
	if err != nil {
		s.Unsubscribe()
		return err
	}
	w.mu.Lock()
	w.cmds[name] = s
	w.subs = append(w.subs, s, at)
	w.mu.Unlock()
	return nil
}

// onCmd answers one Command. The reply is a Complete because it is the message
// §10 already froze for "a result or a §4.2 error" — a Command needs the same
// two outcomes as a task, and inventing a second envelope would rotate every
// fingerprint in the file for no new information.
//
// The request is an Envelope for the same reason the task lane's is: §11's
// spill rule is a property of the envelope, and a lane that carried bare
// payload bytes had nowhere to put a payload_ref. Over NATS that was not a
// missing optimisation but a missing capability — the default max_payload is
// 1 MiB, so a Command with a large input failed outright.
func (w *Worker) onCmd(name string, m bus.Msg) {
	if m.Reply == nil {
		return
	}
	w.mu.Lock()
	h := w.hs[name]
	var timeout time.Duration
	var gated bool
	for _, c := range w.caps {
		if c.GetName() == name {
			timeout = time.Duration(c.GetTimeoutMs()) * time.Millisecond
			// Any instance of the name that needs a human gates the name: the
			// Command lane dispatches on the name alone, so there is no
			// instance to be less dangerous than another here.
			gated = gated || NeedsApproval(c.GetRisk(), c.GetSideEffect())
		}
	}
	w.mu.Unlock()

	rep := &fabricv0.Complete{}
	var env fabricv0.Envelope
	switch {
	case h == nil:
		rep.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
			Code: "NOT_FOUND", Message: "no such capability: " + name,
		}}
	case gated:
		// §14's gate, on the lane §15.2 actually puts the dangerous verbs on.
		// The approval gate is evaluated at Submit, off the advert — and a
		// Command never becomes a task row, so there is no `blocked` state for
		// it to wait in and nothing for a human to approve. Refusing here is
		// the only place the classification can be enforced, and it is enforced
		// where it already lives: a laptop client with no coordinator gets the
		// same answer as one with.
		rep.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
			Code:    "BLOCKED",
			Message: name + " is classified as needing approval (§14)",
			// Not "submit it instead": §15.2 puts system.reboot, display.* and
			// the 'C' camera verbs on this lane precisely because they are
			// at-most-once, and Invariant XII forbids the retrying lane for
			// them. The missing piece is an approval lane for Commands, not a
			// different lane for this call (§21, phase 4 round 3).
			Hint: "no approval lane exists for Commands yet (§14): the worker→coordinator " +
				"block message §10 does not carry one, so this verb cannot run on either lane in v0",
		}}
	case proto.Unmarshal(m.Data, &env) != nil:
		rep.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
			Code: "SCHEMA_MISMATCH", Message: "undecodable command envelope for " + name,
		}}
	default:
		ctx := WithCallID(telemetry.Extract(w.ctx, env.GetTrace()), env.GetId())
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		in, err := w.payload(ctx, &env)
		if err == nil {
			var out []byte
			if out, err = h(ctx, in); err == nil {
				err = w.setResult(ctx, rep, out)
			}
		}
		if err != nil {
			rep.Outcome = &fabricv0.Complete_Error{Error: WireErr(err)}
		}
	}
	b, err := proto.Marshal(rep)
	if err != nil {
		w.log.Error("fabric/worker: marshal command reply", "capability", name, "err", err)
		return
	}
	m.Reply(b)
}

// Advert is what the coordinator places against.
func (w *Worker) Advert() *fabricv0.Advert {
	w.mu.Lock()
	caps := append([]*fabricv0.Capability(nil), w.caps...)
	draining := w.draining
	w.mu.Unlock()
	return &fabricv0.Advert{
		WorkerId: w.cfg.ID, Node: w.cfg.Node, BootId: w.cfg.BootID, Build: w.cfg.Build,
		Total:          &fabricv0.Resources{Units: w.cfg.Total},
		Free:           &fabricv0.Resources{Units: w.ledger.Free()},
		Caps:           caps,
		MaxConcurrency: w.cfg.MaxConcurrency,
		Draining:       draining,
		CasBloom:       w.casBloom(),
	}
}

// casBloom is §11's CAS summary, the input to §8's locality term. A read of the
// directory per heartbeat, which is a stat walk over a few hundred names; when
// it stops being one, §11's own upgrade is a KV index, not a cache here.
//
// A directory that cannot be read summarises as nothing rather than failing the
// heartbeat: locality is a scoring hint, and the price of getting it wrong is a
// task placed on the wrong node, not a task lost.
func (w *Worker) casBloom() []byte {
	if w.cfg.Objects == nil {
		return nil
	}
	names, err := w.cfg.Objects.Hashes()
	if err != nil {
		w.log.Warn("fabric/worker: listing the CAS for the advert", "err", err)
		return nil
	}
	// An empty CAS summarises as nothing at all. A filter of 1 KiB of zeros
	// answers every locality question with "no" — which is what an absent
	// field already means — and it would ride in the KV bucket and across the
	// wire on every heartbeat of every worker that has never fetched an
	// object.
	if len(names) == 0 {
		return nil
	}
	return object.Bloom(names)
}

// payload is §11's spill rule read backwards: an envelope carrying a
// payload_ref names its bytes instead of holding them, and the receiver Gets
// them. The fetch is verified against the address by object.Store.Get, so a
// handler never sees bytes that are not what the reference said.
func (w *Worker) payload(ctx context.Context, e *fabricv0.Envelope) ([]byte, error) {
	ref := e.GetPayloadRef()
	if ref == "" {
		return e.GetPayload(), nil
	}
	if w.cfg.Objects == nil {
		return nil, &RemoteError{E: &fabricv0.Error{
			Code: "SCHEMA_MISMATCH", Message: "payload_ref " + ref + " but this worker has no object store",
			Hint: "set Config.Objects on every node (BLUEPRINT §4)",
		}}
	}
	b, err := w.cfg.Objects.GetBytes(ctx, ref)
	if err != nil {
		return nil, &RemoteError{E: ObjectFetchError(ref, err)}
	}
	return b, nil
}

// ObjectFetchError separates the three ways an object fetch can fail (§4.2).
// They had all been SCHEMA_MISMATCH, the code §8's placement filters a worker
// out on, with Retryable set by hand — so a CAS miss read as "these two nodes
// disagree about the shape of the request", and corrupt content read as
// retryable when re-fetching cannot change a hash.
//
// It is exported and in wire form because it is the *one* classification: the
// root package unspills the same references through the same object store and
// had a second copy of this switch returning *fabric.Error, which is two places
// for §4.2's vocabulary to drift apart.
func ObjectFetchError(ref string, err error) *fabricv0.Error {
	switch {
	case errors.Is(err, object.ErrMismatch):
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "fetching " + ref + ": " + err.Error(),
			Hint:    "the bytes under this address are not the bytes it names"}
	case errors.Is(err, bus.ErrKeyNotFound), errors.Is(err, os.ErrNotExist):
		return &fabricv0.Error{Code: "NOT_FOUND",
			Message: "fetching " + ref + ": " + err.Error(),
			Hint:    "no node in this cell holds the object the reference names"}
	case errors.Is(err, object.ErrTooLarge):
		// Permanent, like a mismatch: the reference is legal and the object is
		// simply too big to be somebody's inline payload, and retrying cannot
		// shrink it.
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "fetching " + ref + ": " + err.Error(),
			Hint:    "a payload_ref must name an object small enough to decode as one message; stream it with Get instead"}
	default:
		return &fabricv0.Error{Code: "TIMEOUT", Retryable: true,
			Message: "fetching " + ref + ": " + err.Error(),
			Hint:    "the object store did not answer; the attempt may be retried"}
	}
}

// setResult fills in a Complete's success half, spilling anything over
// object.MaxInline (§11: the coordinator stores at most 64 KiB per task row,
// so Invariant III holds by construction rather than by convention).
func (w *Worker) setResult(ctx context.Context, c *fabricv0.Complete, out []byte) error {
	if len(out) <= object.MaxInline {
		c.Outcome = &fabricv0.Complete_Result{Result: out}
		return nil
	}
	if w.cfg.Objects == nil {
		return errors.New("result exceeds 64 KiB and this worker has no object store")
	}
	ref, _, err := w.cfg.Objects.Put(ctx, bytes.NewReader(out))
	if err != nil {
		return err
	}
	c.Outcome = &fabricv0.Complete_ResultRef{ResultRef: ref}
	return nil
}

// JournalRunEvent appends one of an agentd run's semantic events to the task's
// ledger (BLUEPRINT §17 row 5, NORTHSTAR.md single truth). It is the handler
// half of the RunAppend op: the task id and lease epoch come from the
// handler's own ctx (WithCallID/WithCallEpoch, §10), the worker id from the
// worker that owns the attempt — never from the handler's guess — and the
// coordinator fences the write on exactly that triple. Outside a task attempt
// (a Command lane, a plain ctx) there is no task row to journal to, and the
// call fails rather than pretending.
//
// The event type is the open task_events type column; payload is opaque JSON;
// dedupeKey carries agentd's per-run key (llm:<step>, tool:<step>:<id>,
// approval:<requestID>) so a re-delivery after a node change dedupes instead
// of doubling the journal.
func JournalRunEvent(ctx context.Context, eventType, payload, dedupeKey string) error {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil {
		return &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.JournalRunEvent: ctx has no worker (not a task attempt?)"}}
	}
	id := CallID(ctx)
	if id == "" {
		return &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.JournalRunEvent: ctx has no task id (Command lane has no task row)"}}
	}
	return w.call(ctx, bus.SubjRunAppend(w.cfg.Cell, w.ID()), &fabricv0.RunAppend{
		TaskId: id, Epoch: CallEpoch(ctx), WorkerId: w.ID(),
		Type: eventType, Payload: payload, DedupeKey: dedupeKey,
	})
}

// ReportProgress is the producer half of §5.3's PROGRESS op. The wire message,
// the subject, the coordinator handler and the fenced store write have all
// existed since phase 1; until this function there was nothing in the tree that
// sent one, so the lane was a pipe with no source and the journal never carried
// a line between ASSIGNED and COMPLETED.
//
// Two things read it, and the second is why it is not just telemetry. It writes
// a PROGRESS row to the task's journal under the same {task_id, epoch,
// worker_id} fence as Complete — a stale worker cannot narrate into a live
// task's history. And it stamps the attempt's own advance clock, which is the
// only evidence Config.StallTimeout has: a renew ticker proves the process is
// scheduled, a progress report proves the work is moving, and those are
// different claims that a wedged handler answers differently.
//
// fraction is 0..1 where the handler knows its share of the whole and 0 where it
// does not; note is free text for a human reading the journal. Neither is
// interpreted by the coordinator.
//
// Best-effort by design: a failed report is logged and swallowed, never
// returned as the task's error. Progress is a statement about work, not the
// work, and a handler that has done its job must not fail because the fabric
// missed the commentary. The one thing it does not swallow is the local stamp,
// which is taken before the call — otherwise a fleet whose progress lane is
// slow would look stalled to every worker on it.
func ReportProgress(ctx context.Context, fraction float32, note string) {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	id := CallID(ctx)
	if w == nil || id == "" {
		return // Command lane or a plain ctx: no attempt, no lease, nothing to fence on.
	}
	epoch := CallEpoch(ctx)
	w.advanced(id, epoch)
	if err := w.call(ctx, bus.SubjProgress(w.cfg.Cell, w.ID()), &fabricv0.Progress{
		TaskId: id, Epoch: epoch, WorkerId: w.ID(), Fraction: fraction, Note: note,
	}); err != nil {
		w.log.Warn("fabric/worker: progress", "task", id, "epoch", epoch, "err", err)
	}
}

// advanced stamps this attempt as having moved. Epoch-checked like every other
// per-attempt write here: a report arriving from a handler the reaper already
// took the task away from must not keep a *newer* attempt's stall clock warm.
func (w *Worker) advanced(id string, epoch uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if a := w.held[id]; a != nil && a.epoch == epoch {
		a.advanced = w.now()
	}
}

// ErrParked is what RequireApproval returns once the task is blocked. It is an
// error because the handler cannot continue — the attempt is over, the lease is
// released and the row is waiting on a human — so `return nil, err` is the only
// correct thing a handler can write, and the one it would write anyway.
//
// The worker recognises it and sends no Complete: the row already moved, and a
// Complete would only fail a fence this attempt no longer holds.
var ErrParked = errors.New("fabric: task parked for approval")

// RequireApproval is §14's gate at handler level: the handler half of the Block
// op. §14's Submit-time gate judges a capability (the advert's Risk and
// SideEffect); this judges a call — the case where a capability's risk depends
// on its arguments, which is hermes-agent's DANGEROUS_PATTERNS for tool.bash
// and agentd's needs_review for an interrupted non-idempotent tool.
//
// The task id and lease epoch come from the handler's own ctx and the worker id
// from the worker that owns the attempt, exactly as JournalRunEvent: a handler
// can only park its own task, under its own lease. On success it returns
// ErrParked and the handler must return; the coordinator has already released
// the reservation, so nothing holds VRAM while a human thinks. A human's Resume
// sends the row back to eligible and the handler runs again from the top — for
// a runtime with a journal (agentd) the completed steps dedupe, which is what
// makes re-entry cheap rather than a re-run.
//
// Any other error means the park did not land: the fence was gone (LEASE_LOST)
// or the coordinator refused, and the handler is still holding an attempt it
// must fail or finish normally.
func RequireApproval(ctx context.Context, reason string) error {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil {
		return &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.RequireApproval: ctx has no worker (not a task attempt?)"}}
	}
	id := CallID(ctx)
	if id == "" {
		return &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.RequireApproval: ctx has no task id (the Command lane has no task row to block)"}}
	}
	// Sent on the worker's context, not the handler's: the park has to land
	// even when what prompted it also cancelled ctx.
	if err := w.call(w.ctx, bus.SubjBlock(w.cfg.Cell, w.ID()), &fabricv0.Block{
		TaskId: id, Epoch: CallEpoch(ctx), WorkerId: w.ID(), Reason: reason,
	}); err != nil {
		return err
	}
	return ErrParked
}

// ReadRunJournal fetches a task's journal rows after a seq from the
// coordinator (BLUEPRINT §17 row 5): the read half of the run's ledger, used
// by a resume to replay what the previous attempt wrote.
//
// It carries the same {task_id, lease_epoch, worker_id} triple as
// JournalRunEvent, from the same places: the epoch from the handler's own ctx,
// the worker id from the worker that owns the attempt. Reading mutates
// nothing, so there is no fenced statement to check the triple — the
// coordinator checks it itself, and answers only for a task this worker
// currently holds. A journal is not public within the cell: it holds block
// reasons, tool arguments and the run's whole transcript.
//
// eventsJSON is the coordinator's JSON array of {seq, ts_ms, type, payload}
// rows; taskState and blockReason are the task row's coordination state, for
// the run projection the caller derives.
func ReadRunJournal(ctx context.Context, taskID string, afterSeq uint64) (eventsJSON, taskState, blockReason string, err error) {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil {
		return "", "", "", &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.ReadRunJournal: ctx has no worker (not a task attempt?)"}}
	}
	b, merr := proto.Marshal(&fabricv0.RunRead{TaskId: taskID, AfterSeq: afterSeq,
		Epoch: CallEpoch(ctx), WorkerId: w.ID()})
	if merr != nil {
		return "", "", "", merr
	}
	rb, rerr := w.cfg.Bus.Request(ctx, bus.SubjRunRead(w.cfg.Cell, w.ID()), b, CallTimeout)
	if rerr != nil {
		return "", "", "", rerr
	}
	var reply fabricv0.RunReadReply
	if err := proto.Unmarshal(rb, &reply); err != nil {
		return "", "", "", err
	}
	if reply.Error != "" {
		var we fabricv0.Error
		if err := protojson.Unmarshal([]byte(reply.Error), &we); err != nil {
			return "", "", "", fmt.Errorf("decode read error: %w", err)
		}
		return "", "", "", &RemoteError{E: &we}
	}
	return reply.EventsJson, reply.TaskState, reply.BlockReason, nil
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

	w.mu.Lock()
	w.serving = true
	names := make([]string, 0, len(w.caps))
	for _, c := range w.caps {
		if w.cmds[c.GetName()] == nil {
			names = append(names, c.GetName())
		}
	}
	w.mu.Unlock()
	for _, n := range names {
		if err := w.bindCmd(n); err != nil {
			return err
		}
	}

	if err := w.watchCoord(); err != nil {
		return err
	}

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

// Drain is the graceful half of shutdown, and it exists because the abrupt half
// is expensive. Close cancels every handler ctx, so an attempt in flight fails;
// Reap then routes a non-idempotent one to `blocked` with
// INTERRUPTED_NON_IDEMPOTENT rather than re-placing it (§5.2), because nothing
// can know how far its side effects got. That is the correct answer to a worker
// that died — and the wrong price for `systemctl restart`, which is a thing an
// operator does on purpose and which would otherwise park a human-gated task
// per in-flight attempt every time a node is upgraded.
//
// Two things stop new work arriving, because one of them is always stale. The
// advert carries draining so §8 skips this worker from the next cycle on
// (sched/place.go), and onAssign refuses locally so an Assign already decided
// against the previous advert is refused rather than accepted. The refusal is
// retryable: nothing is wrong with the task.
//
// Then it waits for what is already held. ctx is the deadline and it belongs to
// the caller — a drain that never finishes is a node that never restarts, so
// there has to be a point at which Close's abrupt path is the right one after
// all. Returns ctx.Err() when it runs out, with the attempts still held.
func (w *Worker) Drain(ctx context.Context) error {
	w.mu.Lock()
	w.draining = true
	w.mu.Unlock()
	// Announced now rather than on the next tick: the heartbeat loop is what
	// would otherwise carry it, and the caller draining this worker is usually
	// the same signal that is about to stop that loop.
	if err := w.Heartbeat(ctx, w.now()); err != nil {
		w.log.Warn("fabric/worker: announcing drain", "err", err)
	}
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		w.mu.Lock()
		n := len(w.held)
		w.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			w.log.Warn("fabric/worker: drain deadline passed with attempts still running",
				"held", n, "err", ctx.Err())
			return ctx.Err()
		case <-t.C:
		}
	}
}

// Close stops the worker and waits for its in-flight handlers.
func (w *Worker) Close() error {
	if w.cancel != nil {
		w.cancel()
	}
	w.mu.Lock()
	subs := w.subs
	w.subs, w.cmds, w.serving = nil, map[string]bus.Sub{}, false
	w.mu.Unlock()
	for _, s := range subs {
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
	return w.cfg.Bus.Announce(ctx, bus.KeyWorker(w.cfg.Cell, w.cfg.ID), b, bus.WorkerTTL)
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
//
// An expired lease is the exception, and it is the one case a transport failure
// still has to act on: past lease_until the coordinator's reaper has already
// requeued the task, so the row belongs to somebody else and this handler is
// producing a second side effect (Invariant XII), not just a doomed result.
// The worker holds the grant, so it can see that without being told.
func (w *Worker) RenewAll(ctx context.Context, now time.Time) {
	type ref struct {
		id    string
		epoch uint64
	}
	w.mu.Lock()
	leases := make([]*fabricv0.LeaseRef, 0, len(w.held))
	type stall struct {
		ref
		silent time.Duration
	}
	var expired []ref
	var stalled []stall
	for id, a := range w.held {
		if !a.expires.IsZero() && !now.Before(a.expires) {
			expired = append(expired, ref{id, a.epoch})
			continue
		}
		// The second reason not to renew, and the one nothing else can see. An
		// expired lease is the coordinator having already moved on; a stalled
		// attempt is this worker being the only party in the fleet in a
		// position to notice, because holding the lease is exactly what makes
		// the task look healthy from outside. Renewing it is the worker
		// asserting liveness on behalf of a handler it has no evidence about.
		if w.cfg.StallTimeout > 0 && !a.advanced.IsZero() && now.Sub(a.advanced) >= w.cfg.StallTimeout {
			stalled = append(stalled, stall{ref{id, a.epoch}, now.Sub(a.advanced)})
			continue
		}
		leases = append(leases, &fabricv0.LeaseRef{TaskId: id, Epoch: a.epoch})
	}
	w.mu.Unlock()
	for _, e := range expired {
		w.log.Warn("fabric/worker: lease expired", "task", e.id, "epoch", e.epoch)
		w.abort(e.id, e.epoch)
	}
	// Dropped from the renew list *and* cancelled: the lease then lapses on the
	// coordinator's own clock and the reaper requeues the row on the path a
	// dead worker already takes — the one the live suite measures. Cancelling
	// is the half that matters locally, because until the handler returns this
	// attempt still holds its reservation and the ledger still refuses work on
	// capacity nothing is using.
	for _, e := range stalled {
		w.log.Warn("fabric/worker: attempt stalled, giving up the lease",
			"task", e.id, "epoch", e.epoch, "silent_for", e.silent.String(),
			"stall_timeout", w.cfg.StallTimeout.String())
		w.abort(e.id, e.epoch)
	}
	if len(leases) == 0 {
		return
	}

	b, err := proto.Marshal(&fabricv0.Renew{WorkerId: w.cfg.ID, Leases: leases})
	if err != nil {
		w.log.Error("fabric/worker: marshal renew", "err", err)
		return
	}
	rb, err := w.cfg.Bus.Request(ctx, bus.SubjRenew(w.cfg.Cell, w.cfg.ID), b, CallTimeout)
	if err != nil {
		w.log.Warn("fabric/worker: renew", "err", err)
		return
	}
	var ack fabricv0.RenewAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		w.log.Warn("fabric/worker: renew ack", "err", err)
		return
	}
	sent := make(map[string]uint64, len(leases))
	for _, l := range leases {
		sent[l.GetTaskId()] = l.GetEpoch()
	}
	lost := make(map[string]bool, len(ack.GetLost()))
	for _, id := range ack.GetLost() {
		lost[id] = true
	}
	// Every lease the coordinator did not name is still ours for another TTL.
	w.mu.Lock()
	for _, l := range leases {
		a := w.held[l.GetTaskId()]
		if lost[l.GetTaskId()] || a == nil || a.epoch != l.GetEpoch() || a.ttl <= 0 {
			continue
		}
		a.expires = now.Add(a.ttl)
	}
	w.mu.Unlock()
	for _, id := range ack.GetLost() {
		// Abort the attempt this renew was about, not "whatever is held under
		// that id now": between marshalling the Renew and reading its ack the
		// coordinator can have reaped the lease and handed the same task back
		// to this worker as a new attempt, and cancelling that one would kill
		// live, legitimate work on the strength of a stale answer.
		w.log.Warn("fabric/worker: lease lost", "task", id, "epoch", sent[id])
		w.abort(id, sent[id])
	}
}

// abort cancels one attempt of a task and gives its capacity back. The epoch is
// the whole point: a reservation belongs to an attempt, and releasing by task
// id alone frees capacity a *newer* attempt is holding, which is how a worker
// over-commits itself without any coordinator being wrong.
func (w *Worker) abort(id string, epoch uint64) {
	if a := w.drop(id, epoch); a != nil {
		a.cancel()
	}
}

// holds reports whether this worker still owns this attempt at this epoch —
// which RenewAll maintains: a lease the coordinator refused is dropped there.
func (w *Worker) holds(id string, epoch uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	a := w.held[id]
	return a != nil && a.epoch == epoch
}

// drop removes this attempt and releases its reservation, or reports that the
// attempt is no longer the one held.
func (w *Worker) drop(id string, epoch uint64) *attempt {
	w.mu.Lock()
	a := w.held[id]
	if a == nil || a.epoch != epoch {
		w.mu.Unlock()
		return nil
	}
	delete(w.held, id)
	w.mu.Unlock()
	w.ledger.Release(id)
	return a
}

// onCancel is the coordinator telling this worker to let go. It is fenced
// twice: by coord_epoch (Invariant XV — a superseded coordinator may not stop
// work the current one placed) and by the task's own epoch.
func (w *Worker) onCancel(m bus.Msg) {
	var c fabricv0.Cancel
	if err := proto.Unmarshal(m.Data, &c); err != nil {
		return
	}
	if c.GetCoordEpoch() < w.coordEpoch.Load() {
		w.log.Warn("fabric/worker: stale cancel", "task", c.GetTaskId(),
			"coord_epoch", c.GetCoordEpoch(), "current", w.coordEpoch.Load())
		return
	}
	w.observeCoord(c.GetCoordEpoch())
	w.abort(c.GetTaskId(), c.GetEpoch())
}

// watchCoord seeds and then keeps raising Invariant XV's high-water mark from
// FABRIC_CELLS, which is where §13.1 rule 2 says a worker remembers it from:
// "the highest coord_epoch it has seen **in KV**".
//
// Learning it only from incoming messages leaves two holes, and both are the
// failure the fence exists for. A worker that has only ever heard from leader A
// at epoch 1 accepts A's next Assign even after standby B has taken the CAS
// lease at epoch 2 — the mark would not move until B itself placed work here,
// so the superseded leader wins the race it is supposed to lose. And an
// in-process mark starts at 0 on every restart, so a freshly started worker
// obeys any coordinator epoch at all, including one that was replaced hours
// ago. Reading the key answers both without waiting to be told.
//
// The KV half of the transport is optional (§21: a bus that cannot CAS can
// still carry tasks), so this degrades to the message-derived mark rather than
// refusing to serve — but such a transport has no FABRIC_CELLS for a
// coordinator to have been elected in either. That is the one Warn-and-continue
// case. A KV that is there and failing is not: Serve returns the error rather
// than coming up with a mark of 0, which is a worker that will obey the first
// Assign any coordinator sends it, superseded or not, with a log line as the
// only trace.
func (w *Worker) watchCoord() error {
	kv, ok := w.cfg.Bus.(bus.KV)
	if !ok {
		w.log.Warn("fabric/worker: bus has no KV; coord_epoch is learned from messages only",
			"invariant", "XV")
		return nil
	}
	key := bus.KeyCoord(w.cfg.Cell)
	read := func(val []byte) {
		var rec bus.CellRecord
		if err := json.Unmarshal(val, &rec); err != nil {
			w.log.Error("fabric/worker: coord record", "key", key, "err", err)
			return
		}
		w.observeCoord(rec.Epoch)
	}
	// The Get is synchronous so the mark is already up before Serve returns and
	// the first Assign can be judged; the Watch is what keeps it rising while
	// this worker is idle and nobody is sending it anything.
	if e, err := kv.Get(w.ctx, key); err == nil {
		read(e.Value)
	} else if !errors.Is(err, bus.ErrKeyNotFound) {
		return fmt.Errorf("fabric/worker: reading the coordinator lease %s: %w", key, err)
	}
	s, err := w.cfg.Bus.Watch(bus.KeyCells(w.cfg.Cell), func(k string, val []byte, gone bool) {
		if k != key || gone {
			return
		}
		read(val)
	})
	if err != nil {
		return fmt.Errorf("fabric/worker: watching the coordinator lease %s: %w", key, err)
	}
	// Under w.mu like every other append to subs: Register can be called after
	// Serve, and it appends from the caller's goroutine.
	w.mu.Lock()
	w.subs = append(w.subs, s)
	w.mu.Unlock()
	return nil
}

// observeCoord raises the coordinator high-water mark.
func (w *Worker) observeCoord(e uint64) {
	for {
		cur := w.coordEpoch.Load()
		if e <= cur || w.coordEpoch.CompareAndSwap(cur, e) {
			return
		}
	}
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
	draining := w.draining
	w.mu.Unlock()

	if a.GetCoordEpoch() < w.coordEpoch.Load() {
		// Invariant XV: a coordinator this worker has already seen superseded
		// does not get to place work. Accepting would put the task under a
		// lease the current coordinator will reap anyway.
		refuse(ack, "STALE_COORDINATOR", false, "coord_epoch "+strconv.FormatUint(a.GetCoordEpoch(), 10)+
			" is below "+strconv.FormatUint(w.coordEpoch.Load(), 10))
		ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
		w.respond(m, ack)
		return
	}
	// The mark rises here, before the refusals below, and not on the accept
	// path only: §13.1 rule 2 is "the highest coord_epoch it has *seen*", and a
	// new leader's first contact with a worker is very often a refusal — a
	// capability this node no longer serves, or a worker already at
	// max_concurrency. Forgetting the epoch on those paths leaves the mark
	// where the deposed leader put it, and the superseded leader's next Assign
	// is then obeyed.
	w.observeCoord(a.GetCoordEpoch())
	switch {
	case draining:
		// The advert says so too, but the advert is a heartbeat stale at best:
		// a coordinator that placed this task decided before this worker
		// started draining, and the refusal is the only thing that can be
		// current. Retryable — nothing is wrong with the task, this node is
		// just leaving.
		refuse(ack, "ADMISSION_REJECTED", true, "worker is draining")
	case !known:
		// The coordinator placed against an advert this worker no longer
		// serves: the two disagree about what is here, which is what
		// SCHEMA_MISMATCH names. Retryable, because another node may have it.
		refuse(ack, "SCHEMA_MISMATCH", true, "no such capability: "+a.GetTask().GetCapability())
	case a.GetLeaseMs() == 0:
		// The grant has to arrive as a duration (§10 Assign.lease_ms): it is
		// the only thing this worker can date its own deadline from, and
		// RenewAll is the only worker-side expiry there is. Accepting an
		// Assign without one leaves `expires` zero, so the expiry can never
		// fire and Invariant XII's second half is off — silently, on this
		// worker only, for as long as that producer is on the fleet. Refused
		// rather than logged for the same reason an unknown capability is:
		// the two ends disagree about the shape of the message, which is what
		// SCHEMA_MISMATCH names, and a worker that cannot enforce a lease must
		// not hold one. Retryable, because a differently-versioned coordinator
		// is not this task's fault.
		refuse(ack, "SCHEMA_MISMATCH", true, "Assign carries no lease_ms; this worker cannot date "+
			"its own deadline and would never abort the attempt")
	case w.cfg.MaxConcurrency > 0 && uint32(w.ledger.Held()) >= w.cfg.MaxConcurrency:
		// §6 advertises max_concurrency and §8 scores against it, but nothing
		// enforced it: a capability whose Requires is empty reserves nothing,
		// so the ledger accepted an unbounded number of them and the advertised
		// limit was a number the coordinator was told and the worker ignored.
		// Refused here for the same reason the ledger refuses (Invariant II):
		// the worker is what knows what it is running.
		refuse(ack, "ADMISSION_REJECTED", true, "worker is at max_concurrency "+
			strconv.FormatUint(uint64(w.cfg.MaxConcurrency), 10))
	default:
		if err := w.ledger.Reserve(a.GetTaskId(), a.GetReserve().GetUnits()); err != nil {
			// The coordinator's view was a heartbeat stale, or this task is
			// already held. Either way the ledger, not the coordinator,
			// decides (Invariant II).
			refuse(ack, "ADMISSION_REJECTED", true, err.Error())
			break
		}
		ack.Accepted = true
		w.start(&a, h)
	}
	ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
	w.respond(m, ack)
}

// refuse fills in both halves of a refusal: the code the coordinator branches
// on (Invariant VIII: every remote failure is coded) and the human text.
func refuse(ack *fabricv0.AssignAck, code string, retryable bool, msg string) {
	ack.Accepted = false
	ack.Reason = msg
	ack.Error = &fabricv0.Error{Code: code, Retryable: retryable, Message: msg}
}

// start registers the attempt before replying, so a renew that runs between
// the ACK and the first line of the handler still finds the task.
func (w *Worker) start(a *fabricv0.Assign, h Handler) {
	cost := &costSink{}
	// §10's receive half: the handler runs under the submitter's span context,
	// so a task submitted on one node and run on another is one trace.
	base := telemetry.Extract(w.ctx, a.GetTask().GetTrace())
	base = WithCallEpoch(WithCallID(base, a.GetTaskId()), a.GetEpoch())
	base = context.WithValue(context.WithValue(base, workerKey{}, w), costKey{}, cost)
	if attrs := a.GetCapAttrs(); len(attrs) > 0 {
		base = context.WithValue(base, placedKey{}, attrs)
	}
	ctx, cancel := context.WithCancel(base)
	at := &attempt{epoch: a.GetEpoch(), cancel: cancel}
	// The grant is a duration, and both edges of the deadline are read from this
	// worker's clock — never Assign.lease_until, which is an instant on the
	// coordinator's. Subtracting one machine's clock from another's is what
	// makes the expiry below either dead or instant on a fleet that is not in
	// sync: the Pi on this fleet is ~4.6 days behind omen, so a 30 s grant read
	// as an instant is a 4.6-day one there and RenewAll — the only worker-side
	// expiry there is — never fires. That is the case Invariant XII's second
	// side effect comes from: a partition drops the renew round trip, nothing
	// aborts, and the handler runs to completion past a lease the coordinator
	// has already re-placed. The renew path (RenewAll) has always re-dated the
	// deadline as now+ttl on one clock; this is the same arithmetic for the
	// first grant.
	// Unconditional: assign refuses an Assign without a lease_ms above, so
	// there is no path here that leaves the deadline unset.
	at.ttl = time.Duration(a.GetLeaseMs()) * time.Millisecond
	started := w.now()
	at.expires = started.Add(at.ttl)
	// Dispatch counts as advance: StallTimeout is measured from the handler
	// starting, not from the first thing it says, or every handler with any
	// setup to do would be stalled before it began.
	at.advanced = started
	w.mu.Lock()
	w.held[a.GetTaskId()] = at
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.run(ctx, a, h)
	}()
}

func (w *Worker) run(ctx context.Context, a *fabricv0.Assign, h Handler) {
	id, epoch := a.GetTaskId(), a.GetEpoch()
	// Release this attempt's reservation, and only this attempt's: by the time
	// a stalled handler returns, the reaper may have requeued the task and this
	// same worker may be holding a newer attempt of it. Releasing by task id
	// would hand that attempt's capacity back while it is still running, and
	// the ledger — which is what refuses the next Assign (§8.3) — would say
	// there is room that does not exist.
	defer w.drop(id, epoch)

	// START is fenced like every other worker write: if it is refused this
	// attempt never legitimately began, and running the handler anyway would
	// be work whose result is guaranteed to be discarded.
	if err := w.call(w.ctx, bus.SubjStart(w.cfg.Cell, w.cfg.ID), &fabricv0.Start{
		TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID,
	}); err != nil {
		w.log.Warn("fabric/worker: start", "task", id, "err", err)
		if w.cfg.OnDone != nil {
			w.cfg.OnDone(id, err)
		}
		return
	}

	// The input is fetched on the task's own context, not the worker's: a
	// multi-gigabyte pull is work like any other, and a lost lease has to stop
	// it rather than let it finish paying for a result nothing will accept.
	in, herr := w.payload(ctx, a.GetTask())
	var out []byte
	if herr == nil {
		out, herr = h(ctx, in)
	}

	// A handler that parked its own task (RequireApproval) has already moved
	// the row to blocked through the fenced Block op, and that op released the
	// lease. There is no outcome to report. The Complete this skips would be
	// refused anyway — its fence names a lease the park released — so what the
	// branch buys is not correctness but honesty: without it every approval in
	// the fleet ends with the worker logging LEASE_LOST and OnDone reporting a
	// failure for a task that did exactly what it was asked to do, and a
	// LEASE_LOST that fires on the happy path is one operators learn to ignore.
	if errors.Is(herr, ErrParked) {
		w.log.Info("fabric/worker: attempt parked for approval", "task", id, "epoch", epoch)
		if w.cfg.OnDone != nil {
			w.cfg.OnDone(id, nil)
		}
		return
	}

	c := &fabricv0.Complete{TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID}
	switch {
	// Before the handler's own error, not after. When this worker aborted the
	// attempt itself, the handler's error IS the abort — tw's ctx.Err(), an
	// http client's "context canceled" — and reporting that under a fence the
	// coordinator still considers valid writes CANCELLED, which is not
	// retryable, onto a task §5.3 would have sent back to the queue. The
	// handler failing and the fence being gone are not independent facts here:
	// losing the lease is what cancelled the handler.
	case !w.holds(id, epoch):
		// The fence is already gone: this worker dropped the attempt because
		// its own lease_until passed, or because RenewAck named it lost.
		// Spilling first would write a multi-gigabyte result into the object
		// store that nothing will ever read and nothing evicts (§5.3's Temporal
		// rule: a worker whose fence is gone stops rather than paying for a
		// result nobody will accept).
		//
		// It says LEASE_LOST rather than sending an outcome-less Complete and
		// trusting store.Commit to refuse it. That predicate has no temporal
		// term — it is (task, epoch, owner, state IN leased|running) — so it
		// only refuses once the coordinator's own reaper has moved the row, and
		// the two clocks disagree by exactly the margin the worker-side expiry
		// was added for. A Complete with no outcome takes onComplete's *success*
		// branch and commits state='succeeded', result=NULL: Await then hands
		// the caller a zero-valued message for work that produced a real one,
		// which is the one outcome worse than a failure.
		w.log.Warn("fabric/worker: dropping the result of an attempt this worker no longer holds",
			"task", id, "epoch", epoch)
		c.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
			Code:    "LEASE_LOST",
			Message: "fabric/worker: " + w.cfg.ID + " finished task " + id + " after its lease at that epoch was gone",
		}}
		// Dropped, so the tail below does not overwrite this outcome with it.
		herr = nil
	case herr != nil:
	default:
		// §8.5's actual, if the handler reported one. Only on the success
		// branch: a failed attempt corrects nothing, because the estimate it
		// was charged is still holding a place for the retry.
		if s, _ := ctx.Value(costKey{}).(*costSink); s != nil && s.set.Load() {
			micro := s.micro.Load()
			c.CostMicro = &micro
		}
		// Spilled on the worker's context: the result exists, and dropping it
		// because the lease was cancelled mid-write would report a failure for
		// work that succeeded.
		herr = w.setResult(w.ctx, c, out)
	}
	if herr != nil {
		c.Outcome = &fabricv0.Complete_Error{Error: WireErr(herr)}
	}
	// Sent on the worker's context, not the task's: a cancelled attempt still
	// has to report, and reporting on a cancelled context would drop it.
	err := w.call(w.ctx, bus.SubjComplete(w.cfg.Cell, w.cfg.ID), c)
	if err != nil {
		w.log.Warn("fabric/worker: complete", "task", id, "err", err)
	}
	if w.cfg.OnDone != nil {
		w.cfg.OnDone(id, err)
	}
}

// WireErr names a handler failure in §4.2's vocabulary. Invariant VIII is that
// a remote failure is never a bare Go error, so an unclassified one is not
// passed through: it becomes WORKER_LOST, the one code of the thirteen that
// means "this attempt produced no result and the fabric may try again", with
// the original text kept as the message.
func WireErr(err error) *fabricv0.Error {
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
	rb, err := w.cfg.Bus.Request(ctx, subject, b, CallTimeout)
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
