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
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/apierror"
	"github.com/phenomenon0/fabric/internal/capcontract"
	"github.com/phenomenon0/fabric/internal/journal"
	"github.com/phenomenon0/fabric/internal/protocol"
	"github.com/phenomenon0/fabric/internal/telemetry"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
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
//
// A handler must not synchronously call Worker.Close (or Fabric.Close when it
// owns this worker): Close waits for in-flight handlers and callbacks, so doing
// that would make the handler wait for itself. Arrange shutdown from another
// goroutine after the handler returns instead.
type Handler func(ctx context.Context, req []byte) ([]byte, error)

var (
	// ErrAlreadyServing means Serve was called while this worker was already
	// starting or serving. A Worker has one subscription/heartbeat lifecycle.
	ErrAlreadyServing = errors.New("fabric/worker: already serving")
	// ErrWorkerClosed means Serve or a late dynamic registration lost a race
	// with Close. A closed Worker cannot be restarted.
	ErrWorkerClosed = errors.New("fabric/worker: closed")
)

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

// runTokenKey carries the durable run claim delivered in Assign. It is not
// derivable from a task id/epoch: a worker can hold several visible lease
// tuples, so scoped delegation needs this second, per-run proof.
type runTokenKey struct{}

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

func runToken(ctx context.Context) string {
	token, _ := ctx.Value(runTokenKey{}).(string)
	return token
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
	// The coordinator rejects a negative cost on Complete. Ignore it here so a
	// malformed adapter report cannot turn an otherwise successful task into a
	// stranded row; the estimate remains in force. Zero is valid and still
	// records an explicit correction.
	if micro < 0 {
		return
	}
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
// It remains useful to handlers that must avoid non-terminal work after a
// fence is lost. Irreversible terminal effects must instead use
// RegisterPostCommit: a local Holds check cannot close the race between that
// check and the coordinator's fenced Complete decision.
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

// postCommitKey carries one task attempt's deferred terminal action. It is not
// present on the Command lane: Commands have no coordinator commit/fence ACK
// after their handler returns.
type postCommitKey struct{}

type postCommitHook struct {
	mu         sync.Mutex
	commit     func() error
	abort      func()
	registered bool
	settled    bool
}

// RegisterPostCommit defers commit until the coordinator has ACKed this
// attempt's successful fenced Complete. abort runs instead on every other exit
// after registration, including handler/result failure, lost authority, or a
// refused Complete. Exactly one hook may be registered per task attempt.
//
// A Command has no fenced Complete phase and returns a coded error. Neither
// callback may synchronously call Worker.Close: both run while this attempt is
// still in the worker task wait group.
func RegisterPostCommit(ctx context.Context, commit func() error, abort func()) error {
	if commit == nil {
		return &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.RegisterPostCommit: nil commit hook"}}
	}
	hook, _ := ctx.Value(postCommitKey{}).(*postCommitHook)
	if hook == nil || CallEpoch(ctx) == 0 {
		return &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.RegisterPostCommit: command lane has no fenced commit"}}
	}
	hook.mu.Lock()
	defer hook.mu.Unlock()
	switch {
	case hook.settled:
		return &RemoteError{E: &fabricv0.Error{Code: "LEASE_LOST", Retryable: true,
			Message: "worker.RegisterPostCommit: attempt has already ended"}}
	case hook.registered:
		return &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.RegisterPostCommit: attempt already has a post-commit hook"}}
	default:
		hook.commit = commit
		hook.abort = abort
		hook.registered = true
		return nil
	}
}

func (h *postCommitHook) finish(committed bool) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.settled {
		h.mu.Unlock()
		return nil
	}
	h.settled = true
	commit, abort, registered := h.commit, h.abort, h.registered
	h.mu.Unlock()
	if !registered {
		return nil
	}
	if committed {
		return commit()
	}
	if abort != nil {
		abort()
	}
	return nil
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
	// OnDone fires after a task's Complete has been sent and all local authority,
	// ledger, concurrency, and task wait-group bookkeeping has been released,
	// with the error the coordinator answered with. It may call Worker.Close (or
	// the owning Fabric.Close) synchronously without waiting for itself. Close
	// consequently does not wait for an OnDone callback that starts after the
	// task leaves the wait group. It is the test's join point and the adapter's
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
	cfgErr error
	ledger *Ledger
	log    *slog.Logger
	now    func() time.Time

	// coordEpoch is Invariant XV's high-water mark: the fence lifted one
	// level. A message from a coordinator that has already been superseded is
	// refused rather than obeyed, because two coordinators believing they are
	// current is precisely the split-brain the epoch exists to survive.
	coordEpoch atomic.Uint64

	mu sync.Mutex
	// draining is §6's advertised drain, set by Drain and cleared by nothing:
	// a worker that has decided to go away does not change its mind, it exits.
	draining bool
	// genOverride lets tests model a process reboot (a new boot id) while an
	// attempt is still alive; in production the worker's identity generation is
	// its birth boot id and can only change across a restart, which is exactly
	// the stale-self event the send-boundary fence refuses to act under.
	genOverride string
	caps        []*fabricv0.Capability
	hs          map[string]Handler
	held        map[string]*attempt
	cmds        map[string]bus.Sub
	// executionMu/executing are the one worker-wide handler gate shared by tasks
	// and Commands. Commands have no task row or resource reservation, but they
	// still consume the same advertised MaxConcurrency as leased work.
	executionMu sync.Mutex
	executing   uint32

	ctx context.Context
	wg  sync.WaitGroup

	// lifeMu protects the complete Serve/Close transition, the subscriptions,
	// and the callback/bind wait groups. A bus can dispatch a callback or finish
	// a dynamic Register concurrently with Close; both have to enter through a
	// counted gate before Close flips closing, otherwise they could Add after a
	// Wait or install a subscription after Close's snapshot.
	lifeMu    sync.Mutex
	starting  bool
	serving   bool
	closing   bool
	closed    bool
	cancel    context.CancelFunc
	subs      []bus.Sub
	startDone chan struct{}
	closeDone chan struct{}
	callbacks sync.WaitGroup
	binds     sync.WaitGroup
	// admission serializes the assignment admission/start section with Close.
	// Once Close owns this mutex, no callback can reserve capacity or launch a
	// handler after the closing transition.
	admission sync.Mutex
}

type attempt struct {
	epoch      uint64
	capability string
	// generation is the advert generation (the chosen advert's boot id) the
	// Assign carried. The send boundary refuses to act under this grant once
	// the worker's own current generation no longer matches it (a reboot).
	generation string
	// resumable is the typed continuation marker of the capability this
	// attempt runs (Capability.Resumable): the handler replays from a durable
	// journal/checkpoint, which is what makes parking this attempt on a
	// delegated child safe (contract §5). Name-based allow-lists are not a
	// contract.
	resumable bool
	cancel    context.CancelFunc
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
	// deadline is the capability's own execution timeout. Unlike the lease,
	// renewals must never extend it; otherwise a handler that ignores ctx.Done
	// can occupy a worker forever while RenewAll keeps refreshing its lease.
	deadline        time.Time
	replyFp         []byte
	replyType       string
	stopTimeout     func() bool
	timedOut        atomic.Bool
	postCommit      *postCommitHook
	dependencyMu    sync.Mutex
	dependencyChild string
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
	w := &Worker{
		cfg: cfg, cfgErr: validateConfig(cfg), ledger: NewLedger(cfg.Total), log: cfg.Log, now: cfg.Now,
		hs: map[string]Handler{}, held: map[string]*attempt{}, cmds: map[string]bus.Sub{},
		closeDone: make(chan struct{}),
	}
	return w
}

// validateConfig runs in New and its result is returned synchronously by
// Serve, before a subject or heartbeat is created. New predates error-returning
// construction, so retaining the validation result preserves that API without
// turning bad identity into a delayed transport failure.
func validateConfig(cfg Config) error {
	if nilBus(cfg.Bus) {
		return errors.New("fabric/worker: Bus is nil")
	}
	for _, token := range []struct {
		what  string
		value string
	}{
		{"worker cell", cfg.Cell},
		{"worker node", cfg.Node},
		{"worker boot ID", cfg.BootID},
		{"worker ID", cfg.ID},
	} {
		if err := bus.CheckToken(token.what, token.value); err != nil {
			return fmt.Errorf("fabric/worker: invalid config: %w", err)
		}
	}
	want := cfg.Node + "." + cfg.BootID
	if cfg.ID != want {
		return fmt.Errorf("fabric/worker: worker ID %q must equal node.boot_id %q", cfg.ID, want)
	}
	if cfg.MaxConcurrency == 0 {
		return errors.New("fabric/worker: MaxConcurrency must be positive")
	}
	if cfg.MaxConcurrency > protocol.MaxRenewLeases {
		return fmt.Errorf("fabric/worker: MaxConcurrency %d exceeds one renew batch (%d)",
			cfg.MaxConcurrency, protocol.MaxRenewLeases)
	}
	return nil
}

func nilBus(b bus.Bus) bool {
	if b == nil {
		return true
	}
	v := reflect.ValueOf(b)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return v.IsNil()
	default:
		return false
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
	if h == nil {
		return errors.New("fabric/worker: nil handler")
	}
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
	if h == nil {
		return errors.New("fabric/worker: nil handler")
	}
	for _, c := range cs {
		if c == nil {
			return errors.New("fabric/worker: nil capability")
		}
		if c.GetName() != name {
			return fmt.Errorf("fabric/worker: capability %q registered under name %q", c.GetName(), name)
		}
	}
	// The command lane is addressed by name alone, so a command cannot safely
	// select between instances with different wire contracts or timeouts. Attrs
	// and Requires may differ (they are placement-instance data), but all
	// instances behind one command subject must agree on the request/reply,
	// idempotence and timeout contract.
	for i := 1; i < len(cs); i++ {
		if !sameCommandContract(cs[0], cs[i]) {
			return fmt.Errorf("fabric/worker: capability instances %q disagree about request/reply contract, idempotence, or timeout", name)
		}
	}
	clones := make([]*fabricv0.Capability, len(cs))
	for i, c := range cs {
		clones[i] = proto.Clone(c).(*fabricv0.Capability)
	}
	// Serialize capability replacement with assignment admission so an Assign
	// is validated and started against one coherent advert generation.
	w.admission.Lock()
	w.mu.Lock()
	kept := w.caps[:0:0]
	for _, existing := range w.caps {
		if existing.GetName() != name {
			kept = append(kept, existing)
		}
	}
	w.caps = append(kept, clones...)
	w.hs[name] = h
	w.mu.Unlock()
	w.admission.Unlock()
	// bindCmd performs both lifecycle and duplicate checks at the point it
	// joins the counted bind set. Computing either here would leave a window in
	// which Close could take its final subscription snapshot first.
	return w.bindCmd(name)
}

func sameCommandContract(a, b *fabricv0.Capability) bool {
	return capcontract.Equal(a, b)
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
// A Command takes no resource-ledger reservation because §4 gives it no lease
// or queue, but it shares the worker-wide MaxConcurrency gate with tasks. That
// prevents the two lanes from each consuming the advertised limit at once.
func (w *Worker) bindCmd(name string) error {
	w.lifeMu.Lock()
	if w.closing || w.closed {
		w.lifeMu.Unlock()
		return ErrWorkerClosed
	}
	if !w.serving {
		w.lifeMu.Unlock()
		return nil
	}
	w.mu.Lock()
	bound := w.cmds[name] != nil
	w.mu.Unlock()
	if bound {
		w.lifeMu.Unlock()
		return nil
	}
	// Add while lifeMu still excludes Close. Once Close sets closing no new
	// bind can Add, so waiting on binds below is safe.
	w.binds.Add(1)
	w.lifeMu.Unlock()
	defer w.binds.Done()

	s, at, err := w.subscribeCmd(name)
	if err != nil {
		return err
	}

	w.lifeMu.Lock()
	if w.closing || w.closed || !w.serving {
		w.lifeMu.Unlock()
		s.Unsubscribe()
		at.Unsubscribe()
		return ErrWorkerClosed
	}
	w.mu.Lock()
	if w.cmds[name] != nil {
		w.mu.Unlock()
		w.lifeMu.Unlock()
		s.Unsubscribe()
		at.Unsubscribe()
		return nil
	}
	w.cmds[name] = s
	w.subs = append(w.subs, s, at)
	w.mu.Unlock()
	w.lifeMu.Unlock()
	return nil
}

// subscribeCmd creates both command-lane subscriptions without publishing
// them into Worker state. Its caller either commits both or rolls both back.
func (w *Worker) subscribeCmd(name string) (bus.Sub, bus.Sub, error) {
	s, err := w.cfg.Bus.Subscribe(bus.SubjCmd(w.cfg.Cell, name), name, func(m bus.Msg) {
		w.dispatch(func() { w.onCmd(name, m) })
	})
	if err != nil {
		return nil, nil, err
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
	at, err := w.cfg.Bus.Subscribe(bus.SubjCmdAt(w.cfg.Cell, w.cfg.Node, name), name, func(m bus.Msg) {
		w.dispatch(func() { w.onCmd(name, m) })
	})
	if err != nil {
		s.Unsubscribe()
		return nil, nil, err
	}
	return s, at, nil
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
	var cap *fabricv0.Capability
	var timeout uint32
	var gated bool
	for _, c := range w.caps {
		if c.GetName() == name {
			if cap == nil {
				cap = c
			}
			if timeout == 0 || (c.GetTimeoutMs() != 0 && c.GetTimeoutMs() < timeout) {
				timeout = c.GetTimeoutMs()
			}
			// Any instance of the name that needs a human gates the name: the
			// Command lane dispatches on the name alone, so there is no
			// instance to be less dangerous than another here.
			gated = gated || NeedsApproval(c.GetRisk(), c.GetSideEffect())
		}
	}
	w.mu.Unlock()

	rep := &fabricv0.Complete{}
	if cap != nil {
		rep.SchemaFp = append([]byte(nil), cap.GetReplyFp()...)
		rep.TypeName = cap.GetReplyType()
	}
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
		if err := validateCommandEnvelope(&env, cap); err != nil {
			rep.Outcome = &fabricv0.Complete_Error{Error: err}
			break
		}
		if !w.tryAcquireExecution() {
			rep.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
				Code:      "ADMISSION_REJECTED",
				Message:   "worker is at max_concurrency for command " + name,
				Retryable: true,
			}}
			break
		}
		defer w.releaseExecution()
		ctx := WithCallID(telemetry.Extract(w.ctx, env.GetTrace()), env.GetId())
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(timeout)*time.Millisecond)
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

func (w *Worker) tryAcquireExecution() bool {
	w.executionMu.Lock()
	defer w.executionMu.Unlock()
	if w.cfg.MaxConcurrency > 0 && w.executing >= w.cfg.MaxConcurrency {
		return false
	}
	w.executing++
	return true
}

func (w *Worker) releaseExecution() {
	w.executionMu.Lock()
	if w.executing > 0 {
		w.executing--
	}
	w.executionMu.Unlock()
}

// Advert is what the coordinator places against.
func (w *Worker) Advert() *fabricv0.Advert {
	w.mu.Lock()
	caps := make([]*fabricv0.Capability, 0, len(w.caps))
	for _, c := range w.caps {
		// proto.Clone recursively copies attrs, Requires.Units, Cost and all
		// byte/slice fields. Returning the registered pointers let a caller mutate
		// an advert after Heartbeat had marshalled it, and a concurrently updated
		// attrs map raced with placement's read of the same advert.
		caps = append(caps, proto.Clone(c).(*fabricv0.Capability))
	}
	total := make(map[string]int64, len(w.cfg.Total))
	for k, v := range w.cfg.Total {
		total[k] = v
	}
	draining := w.draining
	w.mu.Unlock()
	return &fabricv0.Advert{
		WorkerId: w.cfg.ID, Node: w.cfg.Node, BootId: w.cfg.BootID, Build: w.cfg.Build,
		Total:          &fabricv0.Resources{Units: total},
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
	if err := journal.Validate(eventType, payload, dedupeKey); err != nil {
		return &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.JournalRunEvent: " + err.Error()}}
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

// ErrDependencyWaiting is returned after a parent has durably yielded its
// reservation to a child. It is distinct from context cancellation and
// lease loss: the coordinator has intentionally moved the parent to blocked,
// and completion must not spend an attempt or report a failed child wait.
var ErrDependencyWaiting = errors.New("fabric: task waiting for delegated dependency")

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

// currentGeneration is the worker's identity generation for the stale-self
// fence: the boot id this process was born with. In production it can only
// change across a restart; genOverride is the test seam that models a reboot
// while an attempt is still alive.
func (w *Worker) currentGeneration() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.genOverride != "" {
		return w.genOverride
	}
	return w.cfg.BootID
}

// RequireCurrentGeneration is the send-boundary stale-self recheck: before an
// effectful send on behalf of a placed grant, the worker verifies that the
// advert generation the grant was placed under still equals its own current
// generation. A worker that rebooted into a newer boot must not act under a
// stale placement grant — the same stale-worker fencing the coordinator
// applies is mirrored here at the moment of the send (analogous to the
// registry Verify recheck on the gateway side). It fails closed with a
// LEASE_LOST-style coded error and no send; a coordinator receiving that
// outcome ignores it (its own reaper owns a genuinely dead worker). Nil on a
// lane with no attempt (a Command has no grant to fence) and when the grant
// carried no generation (a pre-generation coordinator).
func RequireCurrentGeneration(ctx context.Context) error {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil {
		return nil
	}
	id := CallID(ctx)
	if id == "" || CallEpoch(ctx) == 0 {
		return nil
	}
	w.mu.Lock()
	at := w.held[id]
	var granted string
	if at != nil && at.epoch == CallEpoch(ctx) {
		granted = at.generation
	}
	current := w.cfg.BootID
	if w.genOverride != "" {
		current = w.genOverride
	}
	w.mu.Unlock()
	if granted == "" {
		return nil // pre-generation grant: nothing to fence
	}
	if granted != current {
		return &RemoteError{E: &fabricv0.Error{
			Code: "LEASE_LOST", Retryable: true,
			Message: fmt.Sprintf("fabric/worker: attempt %s was granted under worker generation %q, "+
				"but this worker is now generation %q (it restarted); refusing to send under a stale "+
				"placement grant", id, granted, current)}}
	}
	return nil
}

// RequireDependency parks the current task until child reaches a terminal
// state. It uses the same fenced Block wire lane as approval, while the store
// records a dependency-specific reason so the child completion path can wake
// the parent without a human decision.
func RequireDependency(ctx context.Context, childID string) error {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil || CallID(ctx) == "" || CallEpoch(ctx) == 0 {
		return &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.RequireDependency: ctx is not a leased task attempt"}}
	}
	if childID == "" {
		return &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.RequireDependency: child task id is required"}}
	}
	w.mu.Lock()
	at := w.held[CallID(ctx)]
	if at == nil || at.epoch != CallEpoch(ctx) {
		w.mu.Unlock()
		return &RemoteError{E: &fabricv0.Error{Code: "LEASE_LOST", Retryable: true,
			Message: "worker.RequireDependency: attempt no longer holds its lease"}}
	}
	// The typed continuation marker (Capability.Resumable), not a capability
	// name, decides who may park: only a handler that replays from a durable
	// journal/checkpoint may yield its reservation to a delegated child.
	// Delegating handlers without the marker are refused the wait elsewhere
	// (DelegateBytes), and any future continuation-capable adapter opts in by
	// declaring the marker on its advert.
	if !at.resumable {
		w.mu.Unlock()
		return &RemoteError{E: &fabricv0.Error{Code: apierror.ErrDependencyUnsupported.Code,
			Message: "worker.RequireDependency: capability is not resumable (no continuation contract)"}}
	}
	at.dependencyMu.Lock()
	if at.dependencyChild != "" && at.dependencyChild != childID {
		at.dependencyMu.Unlock()
		w.mu.Unlock()
		return &RemoteError{E: &fabricv0.Error{Code: apierror.ErrDependencyUnsupported.Code,
			Message: "worker.RequireDependency: attempt already waits for another child"}}
	}
	at.dependencyChild = childID
	at.dependencyMu.Unlock()
	w.mu.Unlock()
	// The fenced Block is sent by run's final defer, after the handler has
	// returned and the attempt's local reservation has been released. Sending
	// it here lets a fast coordinator place the child while this handler still
	// owns the worker's physical resource ledger.
	return ErrDependencyWaiting
}

// DelegateBytes submits and awaits one explicitly-authorized child task from a
// task handler. It is intentionally raw: the coordinator owns the child
// capability contract and result bytes may belong to any registered type.
// Cancellation stops this parent attempt's wait only; after the first request
// the child row is durable and a resumed attempt with the same semanticKey
// asks for the same row again.
func DelegateBytes(ctx context.Context, capability string, request []byte, semanticKey string) ([]byte, error) {
	return DelegateBytesWithAttrs(ctx, capability, request, semanticKey, nil)
}

// DelegateBytesWithAttrs is DelegateBytes with the target capability
// constraints used for placement. attrs has the same exact-or-at-least
// semantics as fabric.Attr; use it to pin a delegated call to a model or other
// advertised capability instance.
func DelegateBytesWithAttrs(ctx context.Context, capability string, request []byte, semanticKey string, attrs map[string]string) ([]byte, error) {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil || CallID(ctx) == "" || CallEpoch(ctx) == 0 || runToken(ctx) == "" {
		return nil, &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND", Message: "worker.DelegateBytes: ctx is not a leased task attempt"}}
	}
	if capability == "" || semanticKey == "" {
		return nil, &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: "worker.DelegateBytes: capability and semantic key are required"}}
	}
	if len(request) > object.MaxInline {
		return nil, &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: "worker.DelegateBytes: request exceeds inline delegation limit"}}
	}
	// Send-boundary stale-self recheck: the durable child request is an
	// effectful delegation on behalf of this grant, so a worker that rebooted
	// since the grant must refuse before any request goes out.
	if err := RequireCurrentGeneration(ctx); err != nil {
		return nil, err
	}
	for {
		b, err := proto.Marshal(&fabricv0.Delegate{TaskId: CallID(ctx), Epoch: CallEpoch(ctx), WorkerId: w.ID(),
			RunToken: runToken(ctx), Capability: capability, Request: request, SemanticKey: semanticKey, Attrs: attrs})
		if err != nil {
			return nil, err
		}
		rb, err := w.cfg.Bus.Request(ctx, bus.SubjDelegate(w.cfg.Cell, w.ID()), b, CallTimeout)
		if err != nil {
			return nil, err
		}
		var reply fabricv0.DelegateReply
		if err := proto.Unmarshal(rb, &reply); err != nil {
			return nil, err
		}
		if reply.GetError() != nil {
			return nil, &RemoteError{E: reply.GetError()}
		}
		if reply.GetDone() {
			if ref := reply.GetResultRef(); ref != "" {
				if w.cfg.Objects == nil {
					return nil, errors.New("fabric/worker: delegated result is spilled but this worker has no object store")
				}
				return w.cfg.Objects.GetBytes(ctx, ref)
			}
			return reply.GetResult(), nil
		}
		// A pending/running child must release this parent's queue slot before
		// waiting. The coordinator wakes the blocked parent when the child is
		// terminal; replay then asks for the same durable child by semantic key.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if w.checkpointed(ctx) {
			if err := RequireDependency(ctx, reply.GetChildTaskId()); err != nil {
				return nil, err
			}
		} else {
			// No continuation contract: this attempt cannot checkpoint and
			// yield its reservation, so waiting here holds the very capacity
			// the child needs — the same queue slot, and at MaxRunning=1 or
			// MaxConcurrency=1 the same worker slot. Polling until the lease
			// is reaped is a deadlock wearing a timeout, so refuse the wait
			// deterministically (contract §5: same-capacity blocking without
			// continuation is rejected). The child row is already durable; a
			// resumed attempt under the same semantic key re-asks for that
			// same child instead of creating another.
			return nil, dependencyParkRefused(ctx, reply.GetChildTaskId())
		}
	}
}

// dependencyParkRefused is the coded error a non-continuation-capable attempt
// gets when its delegated child is still pending. It names the child so an
// operator can see which durable child the failed parent left running.
//
// The code is DEPENDENCY_UNSUPPORTED, deliberately not SCHEMA_MISMATCH: this
// is a runtime dependency-state refusal (the handler has no continuation
// contract to park with), while existing consumers read SCHEMA_MISMATCH as a
// request-vs-capability contract mismatch and attribute placement evidence
// from it (FNDW3-01).
func dependencyParkRefused(ctx context.Context, child string) error {
	capability := ""
	if w, _ := ctx.Value(workerKey{}).(*Worker); w != nil {
		w.mu.Lock()
		if at := w.held[CallID(ctx)]; at != nil {
			capability = at.capability
		}
		w.mu.Unlock()
	}
	if capability == "" {
		capability = "unknown"
	}
	return &RemoteError{E: &fabricv0.Error{
		Code: apierror.ErrDependencyUnsupported.Code,
		Message: fmt.Sprintf("fabric/worker: capability %q has no continuation contract; "+
			"refusing to hold this attempt while delegated child %s is pending — parking a parent "+
			"requires a checkpoint-capable handler", capability, child)}}
}

func (w *Worker) checkpointed(ctx context.Context) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	at := w.held[CallID(ctx)]
	return at != nil && at.epoch == CallEpoch(ctx) && at.resumable
}

// RunJournalPage is one bounded page of a task's journal. NextSeq is the
// continuation cursor (the last returned sequence, or the requested cursor
// when the page is empty); HasMore says whether another page is available.
// EventsJSON is an array of {seq, ts_ms, type, payload} rows.
type RunJournalPage struct {
	EventsJSON  string
	TaskState   string
	BlockReason string
	NextSeq     uint64
	HasMore     bool
}

const (
	// Keep each read bounded even when a caller asks for zero (the wire's
	// default). The compatibility wrapper below drains pages, but cannot permit
	// a malformed coordinator to make it spin forever.
	runJournalPageLimit    uint32 = 256
	runJournalMaxPages            = 4096
	runJournalMaxBytes            = 64 << 20
	runJournalMaxPageBytes        = 4 << 20
)

// ReadRunJournalPage fetches one bounded page of journal rows after afterSeq
// from the coordinator (BLUEPRINT §17 row 5). It carries the same
// {task_id, lease_epoch, worker_id} triple as JournalRunEvent, from the same
// places: the epoch from the handler's own ctx and the worker id from the
// worker that owns the attempt. Reading mutates nothing, so the coordinator
// checks the triple and answers only for a task this worker currently holds.
//
// A zero limit selects the worker's bounded default. A non-zero limit is
// clamped to that default so one consumer cannot request an unbounded reply.
func ReadRunJournalPage(ctx context.Context, taskID string, afterSeq uint64, limit uint32) (*RunJournalPage, error) {
	w, _ := ctx.Value(workerKey{}).(*Worker)
	if w == nil {
		return nil, &RemoteError{E: &fabricv0.Error{Code: "NOT_FOUND",
			Message: "worker.ReadRunJournal: ctx has no worker (not a task attempt?)"}}
	}
	if callID := CallID(ctx); callID != "" && taskID != callID {
		return nil, &RemoteError{E: &fabricv0.Error{Code: "SCHEMA_MISMATCH",
			Message: "worker.ReadRunJournal: task id does not match the current attempt"}}
	}
	if limit == 0 || limit > runJournalPageLimit {
		limit = runJournalPageLimit
	}
	b, merr := proto.Marshal(&fabricv0.RunRead{TaskId: taskID, AfterSeq: afterSeq,
		Epoch: CallEpoch(ctx), WorkerId: w.ID(), Limit: limit})
	if merr != nil {
		return nil, merr
	}
	rb, rerr := w.cfg.Bus.Request(ctx, bus.SubjRunRead(w.cfg.Cell, w.ID()), b, CallTimeout)
	if rerr != nil {
		return nil, rerr
	}
	var reply fabricv0.RunReadReply
	if err := proto.Unmarshal(rb, &reply); err != nil {
		return nil, err
	}
	if reply.Error != "" {
		var we fabricv0.Error
		if err := protojson.Unmarshal([]byte(reply.Error), &we); err != nil {
			return nil, fmt.Errorf("decode read error: %w", err)
		}
		return nil, &RemoteError{E: &we}
	}
	if len(reply.GetEventsJson()) > runJournalMaxPageBytes {
		return nil, fmt.Errorf("fabric/worker: run journal page is %d bytes (max %d)",
			len(reply.GetEventsJson()), runJournalMaxPageBytes)
	}
	return &RunJournalPage{
		EventsJSON: reply.GetEventsJson(), TaskState: reply.GetTaskState(),
		BlockReason: reply.GetBlockReason(), NextSeq: reply.GetNextSeq(),
		HasMore: reply.GetHasMore(),
	}, nil
}

// ReadRunJournal is the compatibility form of ReadRunJournalPage. It drains
// all pages into the historical JSON-array result, with hard page/count/byte
// bounds. The bounds protect callers that still expect one transcript while
// retaining pagination for adapters that need to replay a long-running task.
func ReadRunJournal(ctx context.Context, taskID string, afterSeq uint64) (eventsJSON, taskState, blockReason string, err error) {
	var rows []json.RawMessage
	cursor := afterSeq
	totalBytes := 2 // The eventual empty JSON array (`[]`).
	for pageNo := 0; ; pageNo++ {
		if pageNo >= runJournalMaxPages {
			return "", "", "", errors.New("fabric/worker: run journal exceeds page limit")
		}
		page, err := ReadRunJournalPage(ctx, taskID, cursor, runJournalPageLimit)
		if err != nil {
			return "", "", "", err
		}
		if pageNo == 0 || page.TaskState != "" {
			taskState = page.TaskState
		}
		if pageNo == 0 || page.BlockReason != "" {
			blockReason = page.BlockReason
		}
		if page.EventsJSON != "" {
			var batch []json.RawMessage
			if err := json.Unmarshal([]byte(page.EventsJSON), &batch); err != nil {
				return "", "", "", fmt.Errorf("decode run journal page %d: %w", pageNo, err)
			}
			rows = append(rows, batch...)
			for _, row := range batch {
				totalBytes += len(row) + 1 // commas are harmlessly over-counted
			}
			if len(rows) > runJournalMaxPages*int(runJournalPageLimit) || totalBytes > runJournalMaxBytes {
				return "", "", "", errors.New("fabric/worker: run journal exceeds compatibility bounds")
			}
		}
		if !page.HasMore {
			if len(rows) == 0 {
				// Preserve the legacy helper's empty reply representation. Callers
				// already treat both this and [] as no rows, but an empty string is
				// what a pre-pagination coordinator returned.
				return "", taskState, blockReason, nil
			}
			b, err := json.Marshal(rows)
			if err != nil {
				return "", "", "", err
			}
			if len(b) > runJournalMaxBytes {
				return "", "", "", errors.New("fabric/worker: run journal exceeds compatibility byte bound")
			}
			return string(b), taskState, blockReason, nil
		}
		if page.NextSeq <= cursor {
			return "", "", "", fmt.Errorf("fabric/worker: run journal page %d did not advance cursor %d", pageNo, cursor)
		}
		cursor = page.NextSeq
	}
}

// Serve subscribes and heartbeats once, then returns; it does not block. The
// first heartbeat is synchronous so a coordinator cycle that runs immediately
// after Serve already sees this worker.
func (w *Worker) Serve(ctx context.Context) error {
	if w.cfgErr != nil {
		return w.cfgErr
	}
	// Re-run at the side-effect boundary as a defense against future New-time
	// defaulting or construction changes. This must remain before Subscribe.
	if err := validateConfig(w.cfg); err != nil {
		return err
	}
	if ctx == nil {
		return errors.New("fabric/worker: nil Serve context")
	}
	runCtx, cancel := context.WithCancel(ctx)
	w.lifeMu.Lock()
	switch {
	case w.closing || w.closed:
		w.lifeMu.Unlock()
		cancel()
		return ErrWorkerClosed
	case w.starting || w.serving:
		w.lifeMu.Unlock()
		cancel()
		return ErrAlreadyServing
	}
	done := make(chan struct{})
	w.starting = true
	w.startDone = done
	// Publish the cancellation function before any transport call. Close can
	// then interrupt a startup blocked in a context-aware KV read or heartbeat,
	// and waits on startDone for the non-context-aware Subscribe calls.
	w.ctx = runCtx
	w.cancel = cancel
	w.lifeMu.Unlock()

	var staged []bus.Sub
	cmds := make(map[string]bus.Sub)
	fail := func(err error) error {
		cancel()
		unsubscribeAll(staged)
		w.lifeMu.Lock()
		closing := w.closing || w.closed
		if w.startDone == done {
			w.starting = false
			w.startDone = nil
			w.ctx = nil
			w.cancel = nil
		}
		w.lifeMu.Unlock()
		// Signal only after every staged subscription is gone. Close may be
		// waiting on this exact channel before it snapshots committed state.
		close(done)
		if closing {
			return ErrWorkerClosed
		}
		return err
	}

	s, err := w.cfg.Bus.Subscribe(bus.SubjAssign(w.cfg.Cell, w.cfg.ID), "", func(m bus.Msg) {
		w.dispatch(func() { w.onAssign(m) })
	})
	if err != nil {
		return fail(err)
	}
	staged = append(staged, s)
	s, err = w.cfg.Bus.Subscribe(bus.SubjCancel(w.cfg.Cell, w.cfg.ID), "", func(m bus.Msg) {
		w.dispatch(func() { w.onCancel(m) })
	})
	if err != nil {
		return fail(err)
	}
	staged = append(staged, s)

	// Stage the command pairs that exist now. RegisterAll is allowed to race
	// startup; the commit loop below catches any names added after this snapshot.
	w.mu.Lock()
	names := capabilityNames(w.caps, cmds)
	w.mu.Unlock()
	for _, n := range names {
		global, pinned, err := w.subscribeCmd(n)
		if err != nil {
			return fail(err)
		}
		cmds[n] = global
		staged = append(staged, global, pinned)
	}

	coordSub, err := w.watchCoord(runCtx)
	if err != nil {
		return fail(err)
	}
	if coordSub != nil {
		staged = append(staged, coordSub)
	}

	if err := w.Heartbeat(runCtx, w.now()); err != nil {
		return fail(err)
	}

	// Commit only when every capability visible under mu has a staged command
	// pair. Holding lifeMu and mu together for the final check means a concurrent
	// RegisterAll either appears in this set or observes serving=true afterward
	// and enters the counted dynamic bind path.
	for {
		w.lifeMu.Lock()
		if w.closing || w.closed {
			w.lifeMu.Unlock()
			return fail(ErrWorkerClosed)
		}
		w.mu.Lock()
		missing := capabilityNames(w.caps, cmds)
		if len(missing) == 0 {
			for name, sub := range cmds {
				w.cmds[name] = sub
			}
			w.subs = append([]bus.Sub(nil), staged...)
			w.starting = false
			w.serving = true
			w.startDone = nil
			startLoop := w.cfg.Interval > 0
			if startLoop {
				// Add while Close is excluded by lifeMu. Close can safely Wait
				// even if the goroutine itself has not been scheduled yet.
				w.wg.Add(1)
			}
			w.mu.Unlock()
			close(done)
			w.lifeMu.Unlock()
			if startLoop {
				go w.loop(runCtx)
			}
			return nil
		}
		w.mu.Unlock()
		w.lifeMu.Unlock()

		for _, n := range missing {
			global, pinned, err := w.subscribeCmd(n)
			if err != nil {
				return fail(err)
			}
			cmds[n] = global
			staged = append(staged, global, pinned)
		}
	}
}

func capabilityNames(caps []*fabricv0.Capability, bound map[string]bus.Sub) []string {
	seen := make(map[string]bool, len(caps))
	names := make([]string, 0, len(caps))
	for _, c := range caps {
		name := c.GetName()
		if name == "" || seen[name] || bound[name] != nil {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	return names
}

func unsubscribeAll(subs []bus.Sub) {
	for _, sub := range subs {
		if sub != nil {
			sub.Unsubscribe()
		}
	}
}

func (w *Worker) loop(ctx context.Context) {
	defer w.wg.Done()
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			now := w.now()
			if err := w.Heartbeat(ctx, now); err != nil {
				w.log.Warn("fabric/worker: heartbeat", "err", err)
			}
			w.RenewAll(ctx, now)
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

// Close stops the worker and waits for its in-flight handlers. A Handler must
// not call Close synchronously; see Handler's documentation.
func (w *Worker) Close() error {
	// Close takes admission before flipping the callback gate. An assignment
	// already in the admission section completes before the close transition;
	// callbacks that have been dispatched but have not entered it observe the
	// gate and cannot reserve or launch new work. This closes the Add/Wait hole
	// without treating an in-flight accepted task as unaccepted.
	w.admission.Lock()
	w.lifeMu.Lock()
	if w.closed {
		w.lifeMu.Unlock()
		w.admission.Unlock()
		return nil
	}
	if w.closing {
		done := w.closeDone
		w.lifeMu.Unlock()
		w.admission.Unlock()
		<-done
		return nil
	}
	w.closing = true
	w.serving = false
	startDone := w.startDone
	cancel := w.cancel
	w.lifeMu.Unlock()
	w.admission.Unlock()
	if cancel != nil {
		cancel()
	}
	if startDone != nil {
		<-startDone
	}
	// A bind that entered before closing owns uncommitted transport
	// subscriptions. Wait for its lifecycle recheck and rollback before taking
	// the committed-subscription snapshot.
	w.binds.Wait()
	w.lifeMu.Lock()
	subs := w.subs
	w.subs = nil
	w.lifeMu.Unlock()
	w.mu.Lock()
	w.cmds = map[string]bus.Sub{}
	w.mu.Unlock()
	unsubscribeAll(subs)
	// Wait for callbacks before waiting for task handlers: onAssign adds the
	// handler to wg while it is still a counted callback, so no positive Add can
	// race a zero-count Wait and no callback can launch work after the gate.
	w.callbacks.Wait()
	w.wg.Wait()
	w.lifeMu.Lock()
	w.closed = true
	close(w.closeDone)
	w.lifeMu.Unlock()
	return nil
}

// dispatch admits a bus callback before Close flips the gate and counts it
// until return. A callback arriving after Close starts is intentionally silent:
// it must not ACK an assignment or run a command while the worker is shutting
// down, and the caller's request timeout is the transport-level result.
func (w *Worker) dispatch(fn func()) {
	w.lifeMu.Lock()
	if !w.serving || w.closing || w.closed {
		w.lifeMu.Unlock()
		return
	}
	w.callbacks.Add(1)
	w.lifeMu.Unlock()
	defer w.callbacks.Done()
	fn()
}

func (w *Worker) isClosing() bool {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	return w.closing || w.closed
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
		if (!a.expires.IsZero() && !now.Before(a.expires)) ||
			(!a.deadline.IsZero() && !now.Before(a.deadline)) {
			if !a.deadline.IsZero() && !now.Before(a.deadline) {
				a.timedOut.Store(true)
			}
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

// abort withdraws one attempt's authority and cancels its handler. It does not
// advertise the reservation as free until the handler goroutine exits: context
// cancellation is cooperative, so a syscall that ignores it may still be using
// the resource. The epoch is the whole point of withdrawing the right attempt.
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

// drop removes this attempt from the renewable authority set, or reports that
// it is no longer the one held. The run goroutine releases physical capacity
// when it exits; dropping it here would overcommit an uncooperative handler.
func (w *Worker) drop(id string, epoch uint64) *attempt {
	w.mu.Lock()
	a := w.held[id]
	if a == nil || a.epoch != epoch {
		w.mu.Unlock()
		return nil
	}
	delete(w.held, id)
	w.mu.Unlock()
	return a
}

// onCancel is the coordinator telling this worker to let go. It is fenced
// twice: by coord_epoch (Invariant XV — a superseded coordinator may not stop
// work the current one placed) and by the task's own epoch.
func (w *Worker) onCancel(m bus.Msg) {
	if w.isClosing() {
		return
	}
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
func (w *Worker) watchCoord(ctx context.Context) (bus.Sub, error) {
	kv, ok := w.cfg.Bus.(bus.KV)
	if !ok {
		w.log.Warn("fabric/worker: bus has no KV; coord_epoch is learned from messages only",
			"invariant", "XV")
		return nil, nil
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
	if e, err := kv.Get(ctx, key); err == nil {
		read(e.Value)
	} else if !errors.Is(err, bus.ErrKeyNotFound) {
		return nil, fmt.Errorf("fabric/worker: reading the coordinator lease %s: %w", key, err)
	}
	s, err := w.cfg.Bus.Watch(bus.KeyCells(w.cfg.Cell), func(k string, val []byte, gone bool) {
		if k != key || gone {
			return
		}
		read(val)
	})
	if err != nil {
		return nil, fmt.Errorf("fabric/worker: watching the coordinator lease %s: %w", key, err)
	}
	return s, nil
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
	// Serialize admission with Close. A callback can be selected by the bus just
	// as Close unsubscribes; allowing it through after the closing transition
	// would reserve capacity and call start, precisely the work shutdown must
	// reject.
	w.admission.Lock()
	defer w.admission.Unlock()
	if w.isClosing() {
		return
	}
	w.onAssignInner(m)
}

func (w *Worker) onAssignInner(m bus.Msg) {
	var a fabricv0.Assign
	ack := &fabricv0.AssignAck{}
	if err := proto.Unmarshal(m.Data, &a); err != nil {
		ack.Reason = "undecodable assign"
		w.respond(m, ack)
		return
	}
	ack.TaskId, ack.Epoch = a.GetTaskId(), a.GetEpoch()

	capability := a.GetTask().GetCapability()
	w.mu.Lock()
	h, handlerKnown := w.hs[capability]
	var cap *fabricv0.Capability
	matches := 0
	for _, candidate := range w.caps {
		if candidate.GetName() == capability && sameAttrs(candidate.GetAttrs(), a.GetCapAttrs()) {
			cap = candidate
			matches++
		}
	}
	draining := w.draining
	w.mu.Unlock()
	known := handlerKnown && matches == 1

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
	// Journey-7A hard node pin (CT14): a task's durable scope may declare the
	// only node that may execute it ("required-node:<node>", written by the
	// root fabric.Node option). A grant that lands on any other worker is a
	// disagreement between the coordinator's placement and the job's hard
	// locality — placement should never produce one, and the worker refusing
	// it fail-closed is what keeps a stale coordinator or a replayed grant
	// from running a source-local job on remote capacity. Mirrors the placer's
	// fence in sched/place.go; both are pinned by tests against the same
	// scope encoding.
	if req, pinned := requiredNodeOfScope(a.GetTask().GetScope()); pinned && req != w.cfg.Node {
		refuse(ack, "SCHEMA_MISMATCH", true,
			"job requires node "+req+"; this worker is on node "+w.cfg.Node)
		ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
		w.respond(m, ack)
		return
	}
	if known {
		if e := validateTaskContract(&a, cap); e != nil {
			refuse(ack, e.GetCode(), e.GetRetryable(), e.GetMessage())
			ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
			w.respond(m, ack)
			return
		}
		if e := validateReservation(&a, cap); e != nil {
			refuse(ack, e.GetCode(), e.GetRetryable(), e.GetMessage())
			ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
			w.respond(m, ack)
			return
		}
	}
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
		reason := "no exact currently advertised capability instance for " + capability
		if matches > 1 {
			reason = "ambiguous currently advertised capability instances for " + capability
		}
		refuse(ack, "SCHEMA_MISMATCH", true, reason)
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
	default:
		if !w.tryAcquireExecution() {
			refuse(ack, "ADMISSION_REJECTED", true, "worker is at max_concurrency "+
				strconv.FormatUint(uint64(w.cfg.MaxConcurrency), 10))
			break
		}
		if err := w.ledger.reserveAttempt(a.GetTaskId(), a.GetEpoch(), a.GetReserve().GetUnits()); err != nil {
			w.releaseExecution()
			// The coordinator's view was a heartbeat stale, or this task is
			// already held. Either way the ledger, not the coordinator,
			// decides (Invariant II).
			refuse(ack, "ADMISSION_REJECTED", true, err.Error())
			break
		}
		ack.Accepted = true
		w.start(&a, h, cap)
	}
	ack.Free = &fabricv0.Resources{Units: w.ledger.Free()}
	w.respond(m, ack)
}

func sameAttrs(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		got, ok := b[k]
		if !ok || got != v {
			return false
		}
	}
	return true
}

// RequiredNodeScopePrefix is the canonical hard source-node pin encoding
// ("required-node:<node>") carried in a task's durable scope. One exported
// constant is the single source of truth for the writer (the root package's
// fabric.Node / submitRaw path), both parsers (here and in sched/place.go),
// and the root validateTaskSpec reserved-prefix fence (FNDW5-02). The prefix
// is a reserved namespace: user Scope values may never produce it, only the
// validated RequiredNode path may.
const RequiredNodeScopePrefix = "required-node:"

// requiredNodeOfScope decodes the hard source-node pin a submitter encoded
// into the task's durable scope (RequiredNodeScopePrefix + node, written by
// the root package's fabric.Node option). Any other scope value is the
// historical +20 preference and is not a pin. The mirror of this helper lives
// in sched/place.go; both reference the same exported prefix.
func requiredNodeOfScope(scope string) (string, bool) {
	node, ok := strings.CutPrefix(scope, RequiredNodeScopePrefix)
	if !ok || node == "" {
		return "", false
	}
	return node, true
}

// refuse fills in both halves of a refusal: the code the coordinator branches
// on (Invariant VIII: every remote failure is coded) and the human text.
func refuse(ack *fabricv0.AssignAck, code string, retryable bool, msg string) {
	ack.Accepted = false
	ack.Reason = msg
	ack.Error = &fabricv0.Error{Code: code, Retryable: retryable, Message: msg}
}

// validateTaskContract checks the request shape before reserving capacity. The
// capability fingerprint is authoritative; full names are diagnostics and are
// checked whenever either side advertises them. The only empty-field exception
// is a wholly legacy Assign (handled immediately after request-fp checking).
func validateTaskContract(a *fabricv0.Assign, c *fabricv0.Capability) *fabricv0.Error {
	if c == nil || a == nil || a.GetTask() == nil {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign has no task envelope or capability contract"}
	}
	t := a.GetTask()
	if expected := c.GetRequestFp(); len(expected) > 0 && !bytes.Equal(expected, t.GetSchemaFp()) {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "request schema fingerprint does not match capability " + c.GetName()}
	}
	if expected := c.GetRequestType(); expected != "" && t.GetTypeName() != expected {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "request type " + t.GetTypeName() + " does not match capability " + expected}
	}
	if expected := c.GetRequestType(); expected != "" && a.GetRequestType() != expected {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign request type does not match capability " + expected}
	}
	if !bytes.Equal(a.GetReplyFp(), c.GetReplyFp()) {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign reply schema fingerprint does not match capability " + c.GetName()}
	}
	if c.GetReplyType() != a.GetReplyType() {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign reply type does not match capability " + c.GetReplyType()}
	}
	if c.GetTimeoutMs() != a.GetCapabilityTimeoutMs() {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign capability timeout does not match advertised contract"}
	}
	expectedContract := capcontract.Fingerprint(c)
	if len(a.GetContractFp()) == 0 && c.GetRequestType() != "" {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign omits the capability contract fingerprint"}
	}
	if len(a.GetContractFp()) > 0 && !bytes.Equal(a.GetContractFp(), expectedContract) {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign capability contract does not match the advertised instance"}
	}
	return nil
}

func validateReservation(a *fabricv0.Assign, c *fabricv0.Capability) *fabricv0.Error {
	if a == nil || c == nil {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "assign has no capability instance reservation contract"}
	}
	reserve := a.GetReserve().GetUnits()
	for resource, required := range c.GetRequires().GetUnits() {
		if reserve[resource] < required {
			return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
				Message: "assign reserve for " + resource + " is below the currently advertised capability requirement"}
		}
	}
	return nil
}

func validateCommandEnvelope(env *fabricv0.Envelope, c *fabricv0.Capability) *fabricv0.Error {
	if c == nil || env == nil {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: true,
			Message: "command has no capability contract"}
	}
	if env.GetKind() != fabricv0.Kind_COMMAND || env.GetCapability() != c.GetName() {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: false,
			Message: "command envelope does not identify capability " + c.GetName()}
	}
	if expected := c.GetRequestFp(); len(expected) > 0 && !bytes.Equal(expected, env.GetSchemaFp()) {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: false,
			Message: "command request schema fingerprint does not match capability " + c.GetName()}
	}
	if expected := c.GetRequestType(); expected != "" && env.GetTypeName() != expected {
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Retryable: false,
			Message: "command request type " + env.GetTypeName() + " does not match capability " + expected}
	}
	return nil
}

// start registers the attempt before replying, so a renew that runs between
// the ACK and the first line of the handler still finds the task.
func (w *Worker) start(a *fabricv0.Assign, h Handler, cap *fabricv0.Capability) {
	cost := &costSink{}
	postCommit := &postCommitHook{}
	// §10's receive half: the handler runs under the submitter's span context,
	// so a task submitted on one node and run on another is one trace.
	base := telemetry.Extract(w.ctx, a.GetTask().GetTrace())
	base = WithCallEpoch(WithCallID(base, a.GetTaskId()), a.GetEpoch())
	base = context.WithValue(base, runTokenKey{}, a.GetRunToken())
	base = context.WithValue(context.WithValue(base, workerKey{}, w), costKey{}, cost)
	base = context.WithValue(base, postCommitKey{}, postCommit)
	if attrs := a.GetCapAttrs(); len(attrs) > 0 {
		base = context.WithValue(base, placedKey{}, attrs)
	}
	ctx, cancel := context.WithCancel(base)
	deadline := time.Time{}
	if timeout := a.GetCapabilityTimeoutMs(); timeout > 0 {
		// The Assign carries the selected capability timeout, and validation above
		// has matched it to the advert. Use a context deadline for handlers while
		// also retaining the absolute local deadline for RenewAll's lease ledger.
		deadline = w.now().Add(time.Duration(timeout) * time.Millisecond)
		timed, deadlineCancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Millisecond)
		parentCancel := cancel
		cancel = func() {
			deadlineCancel()
			parentCancel()
		}
		ctx = timed
	}
	at := &attempt{epoch: a.GetEpoch(), capability: a.GetTask().GetCapability(), cancel: cancel, deadline: deadline, postCommit: postCommit,
		generation: a.GetWorkerGeneration()}
	if cap != nil {
		at.replyFp = append([]byte(nil), cap.GetReplyFp()...)
		at.replyType = cap.GetReplyType()
		at.resumable = cap.GetResumable()
	}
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
	if !deadline.IsZero() {
		// Context cancellation alone stops cooperative handlers. Tie the
		// capability deadline to the authority ledger as well so no later
		// RenewAll extends the timed-out lease. The resource reservation remains
		// held until the handler really exits: an uncooperative syscall is still
		// consuming the GPU/slot after its context deadline, and advertising that
		// capacity as free would overcommit the node.
		at.stopTimeout = context.AfterFunc(ctx, func() {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				at.timedOut.Store(true)
				w.abort(a.GetTaskId(), a.GetEpoch())
			}
		})
	}
	w.wg.Add(1)
	go func() {
		doneErr := w.run(ctx, a, h, at)
		// OnDone deliberately runs after this attempt has left the task wait
		// group. It may request shutdown, and Close waits for that wait group;
		// invoking it one line earlier makes OnDone -> Close wait for itself.
		w.wg.Done()
		if w.cfg.OnDone != nil {
			w.cfg.OnDone(a.GetTaskId(), doneErr)
		}
	}()
}

func (w *Worker) run(ctx context.Context, a *fabricv0.Assign, h Handler, at *attempt) (doneErr error) {
	id, epoch := a.GetTaskId(), a.GetEpoch()
	// A dependency wait is an explicit checkpoint boundary. Keep the parent
	// lease fenced until the handler and all local cleanup have unwound, then
	// park it and release the queue slot. This defer is registered first, so it
	// executes last, after post-commit cleanup and releaseAttempt below.
	defer func() {
		at.dependencyMu.Lock()
		child := at.dependencyChild
		at.dependencyMu.Unlock()
		if child == "" {
			return
		}
		if err := w.call(w.ctx, bus.SubjBlock(w.cfg.Cell, w.cfg.ID), &fabricv0.Block{
			TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID, Reason: store.DependencyBlockReason(child),
		}); err != nil {
			w.log.Warn("fabric/worker: dependency block", "task", id, "child", child, "err", err)
			doneErr = err
		}
	}()
	// Release this attempt's reservation, and only this attempt's: by the time
	// a stalled handler returns, the reaper may have requeued the task and this
	// same worker may be holding a newer attempt of it. Releasing by task id
	// would hand that attempt's capacity back while it is still running, and
	// the ledger — which is what refuses the next Assign (§8.3) — would say
	// there is room that does not exist.
	defer func() {
		// Stop the capability deadline timer on every terminal path. The
		// attempt has already been dropped by then, so a late timeout callback
		// cannot release a newer attempt with the same task id.
		if at.stopTimeout != nil {
			at.stopTimeout()
		}
		at.cancel()
		w.drop(id, epoch)
		// drop withdraws the attempt's authority immediately on cancel, timeout,
		// or lease loss, but physical capacity is released only here, when the
		// handler goroutine has actually stopped using it. The epoch makes this
		// release belong only to this attempt when spare capacity allowed a retry
		// of the same task to overlap while the old syscall unwound.
		w.ledger.releaseAttempt(id, epoch)
		w.releaseExecution()
	}()
	// Unless the successful Complete path settles it first, every registered
	// terminal action is aborted before this attempt leaves the task wait group.
	defer func() {
		if err := at.postCommit.finish(false); err != nil {
			w.log.Warn("fabric/worker: aborting post-commit hook", "task", id, "err", err)
		}
	}()

	// START is fenced like every other worker write: if it is refused this
	// attempt never legitimately began, and running the handler anyway would
	// be work whose result is guaranteed to be discarded.
	if err := w.call(ctx, bus.SubjStart(w.cfg.Cell, w.cfg.ID), &fabricv0.Start{
		TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID,
	}); err != nil {
		w.log.Warn("fabric/worker: start", "task", id, "err", err)
		doneErr = err
		return
	}

	// The input is fetched on the task's own context, not the worker's: a
	// multi-gigabyte pull is work like any other, and a lost lease has to stop
	// it rather than let it finish paying for a result nothing will accept.
	in, herr := w.payload(ctx, a.GetTask())
	var out []byte
	if herr == nil {
		// START and payload fetch are round trips during which RenewAll, Cancel,
		// timeout, or Close can revoke the attempt. Recheck at the handler edge;
		// invoking a provider after its fence is already gone is unfenced work.
		switch {
		case !w.holds(id, epoch):
			herr = context.Canceled
		case ctx.Err() != nil:
			herr = ctx.Err()
		default:
			out, herr = h(ctx, in)
		}
	}

	// A handler that parked its own task (RequireApproval) has already moved
	// the row to blocked through the fenced Block op, and that op released the
	// lease. There is no outcome to report. The Complete this skips would be
	// refused anyway — its fence names a lease the park released — so what the
	// branch buys is not correctness but honesty: without it every approval in
	// the fleet ends with the worker logging LEASE_LOST and OnDone reporting a
	// failure for a task that did exactly what it was asked to do, and a
	// LEASE_LOST that fires on the happy path is one operators learn to ignore.
	if errors.Is(herr, ErrDependencyWaiting) {
		w.log.Info("fabric/worker: attempt parked for delegated dependency", "task", id, "epoch", epoch)
		return
	}
	if errors.Is(herr, ErrParked) {
		w.log.Info("fabric/worker: attempt parked for approval", "task", id, "epoch", epoch)
		return
	}

	c := &fabricv0.Complete{TaskId: id, Epoch: epoch, WorkerId: w.cfg.ID,
		SchemaFp: append([]byte(nil), at.replyFp...), TypeName: at.replyType}
	switch {
	case at.timedOut.Load() || errors.Is(ctx.Err(), context.DeadlineExceeded):
		c.Outcome = &fabricv0.Complete_Error{Error: &fabricv0.Error{
			Code: "TIMEOUT", Retryable: true,
			Message: "fabric/worker: capability timeout expired for task " + id,
		}}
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
	doneErr = w.call(w.ctx, bus.SubjComplete(w.cfg.Cell, w.cfg.ID), c)
	if doneErr != nil {
		w.log.Warn("fabric/worker: complete", "task", id, "err", doneErr)
	} else if c.GetError() == nil {
		// This is the sole commit point for non-transactional terminal effects:
		// the coordinator has accepted the fenced successful Complete. A hook
		// before this ACK can publish irreversible EOS for an attempt whose lease
		// the coordinator has already rejected.
		if err := at.postCommit.finish(true); err != nil {
			w.log.Error("fabric/worker: post-commit hook", "task", id, "err", err)
		}
	}
	return doneErr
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
