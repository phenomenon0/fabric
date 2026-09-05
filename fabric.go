// Package fabric is BLUEPRINT §4's public API. Phase 1 is "one process, no
// network": Open builds a coordinator (SQLite + scheduler) and a worker on one
// in-process bus, and Do, Submit, Await, Watch and Cancel all go through the
// same fenced task path they will use over NATS.
package fabric

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/internal/capcontract"
	"github.com/phenomenon0/fabric/internal/fp"
	"github.com/phenomenon0/fabric/internal/res"
	"github.com/phenomenon0/fabric/internal/telemetry"
	"github.com/phenomenon0/fabric/object"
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

	// StallTimeout gives up an attempt whose handler has gone quiet for this
	// long. Zero — the default — disables it, because it can only judge a
	// handler that reports: see worker.Config.StallTimeout for why it is opt-in
	// and what it trades away.
	StallTimeout time.Duration

	// Objects is this node's CAS directory (§4: every node). Empty means
	// DefaultObjectDir.
	Objects string

	// Bus is the transport. nil means a private in-process bus, which is
	// Invariant VII: local execution is always available, same API.
	Bus bus.Bus
	// Now is the clock. Injectable so a test can expire a 30 s lease without
	// spending 30 s, and so a simulated worker can simply stop advancing.
	Now func() time.Time
	Log *slog.Logger
}

// DefaultCallTimeout bounds a Do that named no Timeout. A Command has no lease
// and no reaper, so the caller's own timeout is the only thing that ends it.
const DefaultCallTimeout = 30 * time.Second

type Fabric struct {
	cfg Config
	bus bus.Bus
	// privateBus is true only for the bus Open created itself. A caller-supplied
	// inproc bus may be shared by several Fabric instances and therefore needs
	// the same coordinator fence and object publication as any network bus.
	privateBus bool
	st         *store.Store
	obj        *object.Store
	coord      *sched.Coordinator
	w          *worker.Worker

	// lease is the coordinator lease this Fabric holds while it runs one
	// (§13.1), and renewed is closed when the goroutine renewing it is gone.
	lease   *cell.Lease
	renewed chan struct{}

	// attached is true for a Fabric built by Attach, which wraps a store and
	// coordinator it does not own (see Attach). epoch is the coord_epoch
	// Attach was given for that lease; coordEpoch prefers it over
	// f.lease.Epoch() because an attached Fabric has no lease of its own to
	// read one from.
	attached bool
	epoch    uint64

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

// Open builds the fabric. The coordinator is started before the worker so the
// worker's first heartbeat cannot arrive before anything is listening.
func Open(ctx context.Context, cfg Config) (*Fabric, error) {
	if cfg.Cell == "" {
		cfg.Cell = "home"
	}
	// Both names, here, because this is the gate every embedder passes: §9.2
	// builds `fabric.<cell>.at.<node>.cmd.<capability>` by concatenation, and a
	// wildcard in either token subscribes work addressed to somebody else — the
	// node's pinned Do (Invariant XII's second reboot), or every other cell's
	// commands, §13's isolation boundary. Checking it in cmd/fabric-worker only
	// left cmd/fabricd, examples/dayone and every library caller reaching the
	// same subjects unguarded.
	for _, c := range []struct{ what, v string }{{"Config.Node", cfg.Node}, {"Config.Cell", cfg.Cell}} {
		if err := bus.CheckToken(c.what, c.v); err != nil {
			return nil, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
		}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	privateBus := cfg.Bus == nil
	if privateBus {
		cfg.Bus = inproc.New()
	}
	if cfg.MaxConcurrency < 0 || uint64(cfg.MaxConcurrency) > math.MaxUint32 {
		return nil, &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: Config.MaxConcurrency must fit a uint32"}
	}
	if cfg.MaxConcurrency == 0 {
		cfg.MaxConcurrency = 8
	}
	if !res.Valid(cfg.Resources) {
		return nil, &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: Config.Resources contains an empty key or negative capacity"}
	}

	if cfg.Objects == "" {
		cfg.Objects = DefaultObjectDir(cfg.Store)
	}

	f := &Fabric{cfg: cfg, bus: cfg.Bus, privateBus: privateBus}
	f.ctx, f.cancel = context.WithCancel(ctx)

	// The CAS is opened before anything can be submitted or placed: §11's
	// spill rule runs on the Submit path, and a node whose object store failed
	// to open would truncate a large payload into a task row rather than fail.
	obj, err := object.Open(cfg.Objects, objectBus(f.bus, f.privateBus))
	if err != nil {
		f.cancel()
		return nil, err
	}
	f.obj = obj

	if cfg.Store != "" {
		if err := f.leadCell(ctx); err != nil {
			f.cancel()
			return nil, err
		}
		st, err := store.Open(cfg.Store)
		if err != nil {
			f.cancel()
			f.dropLease()
			return nil, err
		}
		f.st = st
		f.coord = sched.New(sched.Config{
			Store: st, Bus: f.bus, Cell: cfg.Cell, Now: cfg.Now,
			Interval: sched.CycleEvery, CoordEpoch: f.coordEpoch(), Log: cfg.Log,
		})
		if err := f.coord.Start(f.ctx); err != nil {
			f.cancel()
			f.dropLease()
			st.Close()
			return nil, err
		}
		// After Start, because renew stops the coordinator when the lease is
		// gone and must not race the assignment of it.
		if f.lease != nil {
			f.renewed = make(chan struct{})
			go f.renew()
		}
	}

	// §5.2's worker_id is "<node>.<boot_id>", not the node name: a restarted
	// process is a different worker, and every reservation and lease the old
	// one held has to fail the owner predicate rather than be inherited by
	// whatever came up with the same hostname.
	//
	// The separator is a dot, and that is a §9.4 requirement rather than a
	// spelling: the id is the trailing part of every subject and KV key this
	// worker owns, an enrollment is per *node* — one .creds file shipped to one
	// machine — and the boot half is a fresh ULID this process mints at startup,
	// which no operator can name in advance. A NATS wildcard matches a whole
	// token, so only a dot puts the boot in a token of its own and makes
	// "<node>.*" a permission that every boot of this node satisfies. With a
	// slash the boot sat inside the trailing token, no minted permission could
	// ever match a live worker's lane, and `fabricd -auth` came up with a fleet
	// that could not subscribe to its own assignments.
	boot := store.NewID(cfg.Now())
	f.w = worker.New(worker.Config{
		Bus: f.bus, Cell: cfg.Cell, ID: cfg.Node + "." + boot, Node: cfg.Node,
		BootID: boot, Total: cfg.Resources, Objects: obj,
		MaxConcurrency: uint32(cfg.MaxConcurrency), StallTimeout: cfg.StallTimeout,
		// HeartbeatEvery, not RenewEvery: Interval drives both, and §6's advert
		// bucket has a 15 s TTL — announcing every 10 s survives no lost
		// heartbeat at all, so one reconnect backoff takes a live worker out of
		// placement. The price is renewing twice as often as the lease needs,
		// which is one batched request per worker per tick (worker.go:27).
		Interval: worker.HeartbeatEvery, Now: cfg.Now, Log: cfg.Log,
	})
	if err := f.w.Serve(f.ctx); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Attach wraps a cell this process already leads in the Fabric surface,
// without taking the lease Open would.
//
// Open with Config.Store calls leadCell (below), which CAS-claims the cell's
// coordinator lease and hard-refuses with ErrHeld when the cell already has
// one. cmd/fabricd already holds that lease by construction — it built the
// store.Store and sched.Coordinator directly and IS the coordinator (D3) — so
// it cannot fabric.Open its own cell to get the Submit surface: that would be
// fabricd racing itself for the key it is already holding, and losing, since
// leadCell does not know the holder is its own process.
//
// §13.2's federation adapter needs only four things to Submit — f.obj (§11
// spill), f.st, f.coord (Ingest and nudge) and the coordinator epoch (D4) —
// and fabricd already has all four. Attach takes no lease, starts no renew
// goroutine, and Close (below) does not close the store or the coordinator:
// this Fabric does not own them, the caller does, and it keeps running them
// after Close returns.
func Attach(ctx context.Context, cfg Config, st *store.Store, co *sched.Coordinator, epoch uint64) (*Fabric, error) {
	if cfg.Cell == "" {
		cfg.Cell = "home"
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
	if cfg.Objects == "" {
		cfg.Objects = DefaultObjectDir(cfg.Store)
	}

	f := &Fabric{cfg: cfg, bus: cfg.Bus, attached: true, epoch: epoch}
	f.ctx, f.cancel = context.WithCancel(ctx)

	// Same ordering guarantee as Open (§11): the CAS has to be open before
	// anything reaches Submit's spill.
	obj, err := object.Open(cfg.Objects, objectBus(f.bus, f.privateBus))
	if err != nil {
		f.cancel()
		return nil, err
	}
	f.obj = obj
	f.st = st
	f.coord = co
	return f, nil
}

// leadCell takes §13.1's coordinator lease before this Fabric starts placing.
//
// Open used to build sched.Config with no CoordEpoch, so its coordinator
// stamped coord_epoch 0 on every Assign and Cancel. §13.1 allows that on the
// premise that "Open is one process with one coordinator by construction" —
// which holds while the bus is this process's private one and not at all when
// Config.Bus is a nats bus dialing a cell fabricd already runs. There the zero
// failed open in one direction (two coordinators placing tasks on one store,
// and Invariant XV fencing neither, because worker.onAssign refuses only a
// coord_epoch *below* the high-water mark) and closed in the other (every
// worker seeded from KV at fabricd's epoch refuses every Assign this
// coordinator sends, and the tasks silently never run).
//
// Refusing to open when the key is live was the honest half; it left the case
// nobody holds the key, which is two Opens racing each other at epoch 0. The
// claim closes it, with the same CAS cmd/fabricd uses — there is one
// coordinator lease in this system, not one per entry point.
func (f *Fabric) leadCell(ctx context.Context) error {
	if f.privateBus {
		// A private bus has no other coordinator on it by construction, and
		// nothing outside this process can read the epoch it would claim.
		return nil
	}
	kv, ok := f.bus.(bus.KV)
	if !ok {
		return nil
	}
	// Host and boot, like fabricd's: two Opens in sequence in one process are
	// two leaders, and the epoch has to move between them.
	owner := f.cfg.Node + "/" + store.NewID(f.cfg.Now())
	l, err := cell.Claim(ctx, kv, bus.KeyCoord(f.cfg.Cell), owner, cell.LeaseTTL, f.cfg.Now)
	if errors.Is(err, cell.ErrHeld) {
		return &Error{Code: ErrStaleCoordinator.Code,
			Message: fmt.Sprintf("fabric: cell %s already has a coordinator (%s)", f.cfg.Cell, holderOf(ctx, kv, f.cfg.Cell)),
			Hint:    "open this fabric without Config.Store to join that cell as a worker"}
	}
	if err != nil {
		return err
	}
	f.lease = l
	return nil
}

// holderOf names the holder for the refusal message. Best effort: the refusal
// is decided by the CAS above, and a KV that will not answer this second read
// does not turn a lost race into a won one.
func holderOf(ctx context.Context, kv bus.KV, cellName string) string {
	e, err := kv.Get(ctx, bus.KeyCoord(cellName))
	if err != nil {
		return "owner unknown"
	}
	var rec bus.CellRecord
	if err := json.Unmarshal(e.Value, &rec); err != nil {
		return "owner unknown"
	}
	return fmt.Sprintf("%s at epoch %d", rec.Owner, rec.Epoch)
}

// renew holds the lease for as long as this Fabric coordinates. Losing it stops
// the coordinator and leaves the worker running: a coordinator that keeps
// placing on a dead lease is the split brain the epoch exists to prevent, and
// the process may still be a perfectly good worker for whoever won.
//
// ponytail: it does not re-claim. §13's losers watch the key and retry, which
// is a supervisor's job for a coordinator — cmd/fabricd exits and is restarted.
func (f *Fabric) renew() {
	defer close(f.renewed)
	t := time.NewTicker(cell.RenewEvery)
	defer t.Stop()
	for {
		select {
		case <-f.ctx.Done():
			return
		case <-t.C:
			if err := f.lease.Renew(f.ctx); err != nil {
				if f.ctx.Err() != nil {
					return
				}
				if !cell.Fatal(err, f.lease.Until(), f.cfg.Now()) {
					f.cfg.Log.Warn("fabric: coordinator lease renewal failed; retrying inside the lease margin",
						"cell", f.cfg.Cell, "epoch", f.lease.Epoch(), "err", err)
					continue
				}
				f.cfg.Log.Error("fabric: lost the coordinator lease; this node stops placing",
					"cell", f.cfg.Cell, "epoch", f.lease.Epoch(), "err", err)
				f.coord.Close()
				return
			}
		}
	}
}

// coordEpoch is the epoch every Assign this coordinator sends is stamped with.
// Zero without a lease, which is the single-process case §13.1 allows.
//
// Attach's Fabric holds no lease — f.lease stays nil, see Attach — so it is
// checked first: falling through to the f.lease branch would read a lease
// that was never claimed and silently stamp 0 on everything an attached
// Fabric submits, which is exactly the ambiguous epoch §13.1 exists to rule
// out.
func (f *Fabric) coordEpoch() uint64 {
	if f.attached {
		return f.epoch
	}
	if f.lease == nil {
		return 0
	}
	return f.lease.Epoch()
}

// objectBus decides whether the CAS publishes what it stores (§11's transfer
// half). It does not on the in-process bus: that transport's object store is a
// map in this process's own heap with no eviction, so an eager publish parks a
// second full copy of every spilled payload in the coordinator's memory — 4 GB
// resident for §17 row 3's input — for a peer that by construction does not
// exist. Invariant VII's single-process fabric reads its spilled payloads back
// out of the local directory it just wrote them to.
func objectBus(b bus.Bus, private bool) bus.Bus {
	if private {
		return nil
	}
	return b
}

// Drain stops this process taking new work and waits for what it is already
// running, so a planned restart does not park a human-gated `blocked` task per
// in-flight attempt. See worker.Drain. ctx is the deadline; Close is still what
// actually shuts down, and is safe to call after a drain that timed out.
//
// A no-op on a Fabric with no worker — an embedder that only submits has
// nothing to drain.
func (f *Fabric) Drain(ctx context.Context) error {
	if f.w == nil {
		return nil
	}
	return f.w.Drain(ctx)
}

func (f *Fabric) Close() error {
	f.closeOnce.Do(func() {
		f.cancel()
		if f.w != nil {
			f.w.Close()
		}
		// Attach wraps a store and coordinator it did not open — the caller still
		// owns and is still running them (see Attach) — so closing them here
		// would pull them out from under whoever called Attach.
		if f.attached {
			return
		}
		if f.coord != nil {
			f.coord.Close()
		}
		f.dropLease()
		if f.st != nil {
			f.closeErr = f.st.Close()
		}
	})
	return f.closeErr
}

// dropLease hands leadership back. Nothing happens if this Fabric never held
// it, so the failure paths in Open can call it before the renew goroutine
// exists.
func (f *Fabric) dropLease() {
	if f.lease == nil {
		return
	}
	if f.renewed != nil {
		// Wait for the renew goroutine first. Both see ctx.Done, but a renewal
		// already on the wire would land *after* the release and write a live
		// `until` at the same revision — Release reads that as a lost CAS and
		// reports success, and the next Open gets refused for a full TTL.
		<-f.renewed
	}
	// Handing the lease back rather than letting it time out is what keeps a
	// restart from waiting out LeaseTTL before it can lead again.
	if err := f.lease.Release(context.WithoutCancel(f.ctx)); err != nil {
		f.cfg.Log.Warn("fabric: releasing the coordinator lease", "cell", f.cfg.Cell, "err", err)
	}
	f.lease = nil
}

// ---- provide -------------------------------------------------------------

// Provide registers h for cap on this node's worker. The fingerprints of I and
// O are advertised so the coordinator can refuse a peer that disagrees about
// the shape of the message (§10) rather than delivering it and being wrong.
func Provide[I, O proto.Message](f *Fabric, cap Capability, h func(ctx context.Context, in I) (O, error)) error {
	return ProvideAll(f, []Capability{cap}, h)
}

// ProvideAll registers one handler behind several adverts of the same
// capability name — §6's list of capabilities, which §15.1's depths-mac advert
// uses to offer two `llm.generate` models from one node, and which
// adapters/llamaswap uses for one entry per model in llama-swap's config.
//
// Every Capability must carry the same Name: they are instances of one
// contract, told apart by attrs (§8's filter), and the handler reads which
// instance it was called for out of the request. Calling it again with the
// same name replaces the whole set, which is how the residency ticker
// republishes `loaded` without the advert growing an entry per swap.
func ProvideAll[I, O proto.Message](f *Fabric, caps []Capability, h func(ctx context.Context, in I) (O, error)) error {
	if h == nil {
		return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: ProvideAll with a nil handler"}
	}
	if err := validateCapabilitySet(caps); err != nil {
		return err
	}
	var zi I
	var zo O
	pcs := make([]*fabricv0.Capability, 0, len(caps))
	for _, c := range caps {
		pcs = append(pcs, capProto(c, zi, zo))
	}
	if err := f.w.RegisterAll(caps[0].Name, pcs, func(ctx context.Context, req []byte) ([]byte, error) {
		in := zi.ProtoReflect().New().Interface().(I)
		if err := proto.Unmarshal(req, in); err != nil {
			return nil, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
		}
		out, err := h(ctx, in)
		if err != nil {
			return nil, err
		}
		return proto.Marshal(out)
	}); err != nil {
		return err
	}
	return f.advertise()
}

func validateCapabilitySet(caps []Capability) error {
	if len(caps) == 0 {
		return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: capability set is empty"}
	}
	// The capability name reaches the same concatenation Config.Node does:
	// worker.bindCmd builds bus.SubjCmd(cell, name) and bus.SubjCmdAt(cell,
	// node, name) from it. Open guards the two names it is given, but this one
	// arrives here, so a `>` would subscribe fabric.<cell>.cmd.> — this worker
	// answering every capability on the cell, which is the escape the node
	// guard exists to close, one token over.
	if err := bus.CheckToken("Capability.Name", caps[0].Name); err != nil {
		return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
	}
	for _, c := range caps {
		if c.Name != caps[0].Name {
			return &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: ProvideAll mixes capability names " + caps[0].Name + " and " + c.Name}
		}
		timeoutMS := c.Timeout.Milliseconds()
		if !res.Valid(c.Requires) || c.Cost.PerCall < 0 || c.Cost.PerUnit < 0 || c.Timeout < 0 ||
			(c.Timeout > 0 && timeoutMS == 0) || timeoutMS > int64(^uint32(0)) ||
			(c.Cost.PerUnit > 0 && c.Cost.Unit == "") {
			return &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: capability " + c.Name + " has invalid resources, cost, unit, or timeout"}
		}
		// A declared cancellation policy must be one the store understands; an
		// empty one means the default (detach).
		if c.CancelPolicy != "" && c.CancelPolicy != CancelDetach && c.CancelPolicy != CancelOwnedDescendants {
			return &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: capability " + c.Name + " declares unknown cancellation policy " + c.CancelPolicy}
		}
	}
	return nil
}

// Placed is the capability instance §8 chose for the task this handler is
// running, as its attrs — the entry whose Requires were reserved and leased.
// An adapter that advertises one entry per model (adapters/llamaswap) reads the
// model out of it rather than out of the request, because the request's is what
// the caller asked for and this is what the fabric booked.
//
// Nil on the Command lane: Do takes no reservation, so there is nothing for the
// handler's own choice to contradict.
func Placed(ctx context.Context) map[string]string { return worker.Placed(ctx) }

// ReportCost is §8.5's actual, from inside a handler: the micro-USD this call
// really cost, which the worker puts on Complete.cost_micro and the coordinator
// uses to correct the queue's window from the estimate it charged at admission.
//
// Reporting 0 is a statement ("this was free"), not silence. A local adapter
// that reports it keeps a queue's budget window honest; one that reports
// nothing leaves the estimate standing, which is why the field has explicit
// presence.
func ReportCost(ctx context.Context, micro int64) { worker.ReportCost(ctx, micro) }

// ReportProgress is the PROGRESS op from inside a handler: one fenced line in
// the task's journal saying the work has moved, and — the part that is not
// bookkeeping — the evidence a worker's StallTimeout is measured against.
//
// A lease renewal is a ticker. It says the worker process is scheduled; it
// cannot say the handler is advancing, so a handler wedged on a socket that
// will never answer keeps its lease alive indefinitely and the fleet reads it
// as healthy. Calling this is how a long-running handler distinguishes itself
// from that, and a handler that never calls it is one no StallTimeout can
// judge.
//
// Call it at whatever the handler's own unit of progress is — a step, a chunk,
// a file — not on a timer of its own. fraction is 0 when the share of the whole
// is unknown, which is the common case. Best-effort: a report that does not
// reach the coordinator is logged, never returned, because failing finished
// work over missing commentary is the worse trade.
func ReportProgress(ctx context.Context, fraction float32, note string) {
	worker.ReportProgress(ctx, fraction, note)
}

// DelegateBytes is the handler-context API for one scoped durable child task.
// The parent capability must have declared the target in Capability.Delegates;
// callers cannot use a worker credential as ambient submit authority. Results
// are raw because the child capability's reply schema belongs to its provider.
func DelegateBytes(ctx context.Context, capability string, request []byte, semanticKey string) ([]byte, error) {
	return DelegateBytesWithAttrs(ctx, capability, request, semanticKey, nil)
}

// DelegateBytesWithAttrs is DelegateBytes with target capability constraints.
// attrs is forwarded to the scheduler and participates in selecting the child
// capability contract; use it to retain a parent-selected model.
func DelegateBytesWithAttrs(ctx context.Context, capability string, request []byte, semanticKey string, attrs map[string]string) ([]byte, error) {
	b, err := worker.DelegateBytesWithAttrs(ctx, capability, request, semanticKey, attrs)
	if err != nil {
		return nil, translateWorkerError(err)
	}
	return b, nil
}

// translateWorkerError keeps the handler-facing API in fabric's public error
// vocabulary while worker owns the wire-level RemoteError type to avoid an
// import cycle.
func translateWorkerError(err error) error {
	var remote *worker.RemoteError
	if errors.As(err, &remote) {
		return ErrorFromProto(remote.E)
	}
	return err
}

// capProto is the advert form of a Capability. Provide and ProvideStream both
// build it, and a second copy would be a second place for the fingerprints to
// stop matching what the handler actually decodes (§10).
func capProto(cap Capability, zi, zo proto.Message) *fabricv0.Capability {
	return &fabricv0.Capability{
		Name:        cap.Name,
		Attrs:       cap.Attrs,
		Requires:    &fabricv0.Resources{Units: cap.Requires},
		Idempotent:  cap.Idempotent,
		Risk:        string(cap.Risk),
		SideEffect:  string(cap.SideEffect),
		TimeoutMs:   uint32(cap.Timeout.Milliseconds()),
		RequestFp:   fp.FingerprintOf(zi),
		ReplyFp:     fp.FingerprintOf(zo),
		RequestType: string(zi.ProtoReflect().Descriptor().FullName()),
		ReplyType:   string(zo.ProtoReflect().Descriptor().FullName()),
		Delegates:   append([]string(nil), cap.Delegates...),
		Resumable:   cap.Resumable,
		// The owned-descendant policy is part of the frozen contract: a
		// changed policy must refuse the fingerprint, exactly like Risk.
		CancellationPolicy: cap.CancelPolicy,
		Cost: &fabricv0.Cost{
			PerCallMicro: cap.Cost.PerCall,
			PerUnitMicro: cap.Cost.PerUnit,
			Unit:         cap.Cost.Unit,
		},
	}
}

// Advert is what this node last published into §6's bucket: the capability list
// placement filters and scores against.
//
// Exported because it is the only artefact that answers "what does the fabric
// actually see?". An adapter that recomputes its attrs on a ticker (§8.2's
// residency) can check its own caps() forever and still have published
// something else; a test that reads caps() back is asserting on its own input.
func (f *Fabric) Advert() *fabricv0.Advert { return f.w.Advert() }

// advertise heartbeats immediately: a Submit on the next line has to be able to
// find the capability, and waiting for the heartbeat tick would make that a
// race that only shows up on a fast machine.
func (f *Fabric) advertise() error {
	return f.w.Heartbeat(f.ctx, f.cfg.Now())
}

// Workers returns every worker this cell's coordinator currently knows about
// (store/store.go:299). §13.2's adapter builds its upward advert (D5) from
// this rather than the KV bucket, because the store is already what
// sched/coordinator.go:373 maintains and placement filters, and re-reading
// the bucket instead would reintroduce TTL-expiry-produces-no-delete-event
// (sched/coordinator.go:282) in a second place.
func (f *Fabric) Workers() ([]*store.Worker, error) {
	if f.st == nil {
		return nil, &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	return f.st.Workers()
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
	NotBefore      time.Time
	MaxAttempts    int
	Scope          string
	// RequiredNode is the journey-7A hard source-node pin: the single physical
	// node this task may execute on (e.g. the host of the camera binding whose
	// feed the job consumes). Unlike Scope — the historical +20 placement
	// preference — a required node is a fence: placement matches only that
	// node's workers or the task waits, remote capacity never substitutes
	// (CT14), and a worker on any other node refuses the grant at assign time.
	// Empty means any-compatible (the default for every existing caller). It
	// is mutually exclusive with Scope.
	RequiredNode string
	// nodeSet records that fabric.Node was applied (even with an empty or
	// invalid name), so validateTaskSpec can reject fabric.Node("") instead of
	// silently demoting an intended pin to any-compatible.
	nodeSet        bool
	EstimatedUnits int64
	MaxCost        int64
	// Parent is §13.2's delegation handle, threaded verbatim into
	// store.Submission.Parent — see store/tasks.go's Task.Parent for the
	// "<cell>/<task_id>" format and D4 for why it is one hop, not a chain.
	Parent string
}

type TaskOption func(*TaskSpec)

func validateTaskSpec(cap string, spec TaskSpec) error {
	if err := bus.CheckToken("capability", cap); err != nil {
		return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
	}
	if spec.Queue == "" {
		return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: queue is empty"}
	}
	if !res.Valid(spec.Requires) || spec.EstimatedUnits < 0 || spec.MaxCost < 0 || spec.MaxAttempts < 0 {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: task resources, estimated units, max cost, and max attempts must be non-negative"}
	}
	// The hard source-node pin prefix is a RESERVED namespace (FNDW5-01): only
	// the validated fabric.Node path may write it. A user Scope that carries
	// the prefix — "required-node:node-x" as a preference typo, or
	// "required-node:" with an empty/invalid node — must fail closed here,
	// never silently become a hard pin the user did not ask for, and never be
	// silently demoted to an inert preference that drops the fence.
	if strings.HasPrefix(spec.Scope, worker.RequiredNodeScopePrefix) {
		return &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: Scope " + strconv.Quote(spec.Scope) + " uses the reserved " +
				worker.RequiredNodeScopePrefix + " prefix; use fabric.Node to pin a task to a node"}
	}
	// A hard node pin is a placement fence; both its syntax and its
	// exclusivity with the scope preference are part of the contract. The node
	// name follows the same token grammar as Config.Node — it will be compared
	// against worker Node fields and printed in scope, so a wildcard or colon
	// here would corrupt the wire or the durable scope encoding. nodeSet makes
	// fabric.Node("") (an empty name) an error instead of the any-compatible
	// default, so an intended pin can never silently disappear.
	if spec.RequiredNode != "" || spec.nodeSet {
		if spec.RequiredNode == "" {
			return &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: fabric.Node requires a non-empty node name"}
		}
		if err := bus.CheckToken("RequiredNode", spec.RequiredNode); err != nil {
			return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
		}
		if spec.Scope != "" {
			return &Error{Code: ErrSchemaMismatch.Code,
				Message: "fabric: RequiredNode and Scope are mutually exclusive; Scope is a preference, " +
					"RequiredNode is a hard source-node pin (journey 7A)"}
		}
	}
	for _, ref := range spec.Inputs {
		if !object.Valid(ref.Hash) {
			return &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: invalid input object reference " + ref.Hash}
		}
	}
	return nil
}

func Queue(id string) TaskOption   { return func(s *TaskSpec) { s.Queue = id } }
func Priority(p int) TaskOption    { return func(s *TaskSpec) { s.Priority = p } }
func Needs(r Resources) TaskOption { return func(s *TaskSpec) { s.Requires = r } }
func Scope(v string) TaskOption    { return func(s *TaskSpec) { s.Scope = v } }

// Node pins a task to one physical node (journey 7A's source_host/exact_host
// hard locality): only workers whose Node equals name may run it, and a worker
// on any other node refuses the grant. Remote capacity never substitutes
// (CT14). Empty (the default) means any-compatible; mutually exclusive with
// Scope, which is a preference rather than a fence.
func Node(name string) TaskOption {
	return func(s *TaskSpec) {
		s.RequiredNode = name
		s.nodeSet = true
	}
}
func MaxAttempts(n int) TaskOption    { return func(s *TaskSpec) { s.MaxAttempts = n } }
func Deadline(t time.Time) TaskOption { return func(s *TaskSpec) { s.Deadline = t } }

// NotBefore holds a task out of placement until t. ADMIT already enforces the
// column — it is what the retry backoff writes — and this is the caller's way
// to reach it: "run the nightly index at 03:00" needs no timer goroutine in the
// caller's process, and a submission that must not run before its inputs land
// says so at submit time rather than being resubmitted later.
func NotBefore(t time.Time) TaskOption { return func(s *TaskSpec) { s.NotBefore = t } }

func EstimatedUnits(n int64) TaskOption { return func(s *TaskSpec) { s.EstimatedUnits = n } }
func MaxCost(micro int64) TaskOption    { return func(s *TaskSpec) { s.MaxCost = micro } }
func Idempotency(key string) TaskOption { return func(s *TaskSpec) { s.IdempotencyKey = key } }

// Parent sets §13.2's delegation handle: the federation adapter's own
// "<cell>/<task_id>" of the task whose handler is minting this one.
func Parent(v string) TaskOption { return func(s *TaskSpec) { s.Parent = v } }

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

// Prefer pins a Do to one node (see Do). On the Task lane it is not a
// TaskOption at all: a submit aims at a machine through §8's own filter, with
// fabric.Attr against an advertised attribute, so placement still sees the
// constraint and can say NO_WORKER for it.
func Prefer(node string) CallOption      { return func(s *CallSpec) { s.Prefer = node } }
func Timeout(d time.Duration) CallOption { return func(s *CallSpec) { s.Timeout = d } }

// ---- submit / await ------------------------------------------------------

// Submit durably enqueues a task and returns its id. It marshals in and calls
// SubmitRaw with the "batch" default queue — see SubmitRaw for what
// submission actually does and why the queue argument exists there.
//
// The request-contract check against the advert lives here rather than in the
// submit body because this is the only layer that has a descriptor to check.
func Submit(ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...TaskOption) (TaskID, error) {
	if in == nil || !in.ProtoReflect().IsValid() {
		return "", &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: task request is nil"}
	}
	marshalled, err := proto.Marshal(in)
	if err != nil {
		return "", err
	}
	return submitRaw(ctx, f, cap, "batch", marshalled,
		fp.FingerprintOf(in), string(in.ProtoReflect().Descriptor().FullName()), opts...)
}

// SubmitRaw durably enqueues a task from already-marshalled bytes and returns
// its id. It never runs anything: admission, placement and the lease all
// happen in the coordinator's cycle.
//
// It is Submit's body, split off at the marshal, for §13.2's federation
// adapter: a relay handler is a worker.Handler, which already receives an
// Assign's payload as req []byte — decoding that into a proto.Message only
// for Submit to re-marshal it would be pointless work on every relayed task.
// Taking bytes here means the adapter gets §11's spill, §7's backpressure,
// §14's approval gate and §17's byte counting exactly as a local Submit does,
// instead of a second implementation of all four.
//
// queue is an explicit argument rather than a TaskOption default because
// tasks_idem is UNIQUE on (queue_id, idempotency_key) (store/schema.sql:65).
// D1's child-task key is "parent:" + parentCell + "/" + assignTaskID — no
// epoch, no queue — so a retry of the same delegation has to land in the same
// queue to collide with the row it is meant to dedupe against; a queue that
// could vary per call for one capability would let two attempts at the same
// delegation mint two rows instead of one. Pass a constant, or a pure
// function of cap — never a caller-supplied value.
//
// A capability nobody currently advertises is NO_WORKER here rather than a row
// that waits for a provider, and that is a deliberate ceiling. §5.2's task row
// carries request_fp NOT NULL, and the fingerprint is a fact about the live
// advert, not about the name: there is nothing to write until some worker has
// said what the request looks like. Queuing without one would mean either a
// nullable fingerprint (and a placement filter that cannot run) or guessing a
// schema on the caller's behalf. The error is retryable, so a caller that
// expects the provider to arrive can retry; §21 records the choice.
func SubmitRaw(ctx context.Context, f *Fabric, cap, queue string, in []byte, opts ...TaskOption) (TaskID, error) {
	return submitRaw(ctx, f, cap, queue, in, nil, "", opts...)
}

// requestType empty skips the request-contract check, which is the raw
// caller's case and not a hole in it: a relay handler forwards a payload it
// never decoded, so it has no descriptor of its own to compare against the
// advert. The typed Submit that started the chain already made that
// comparison, and §11's spill would have to be undone to redo it here.
func submitRaw(ctx context.Context, f *Fabric, cap, queue string, in, requestFP []byte,
	requestType string, opts ...TaskOption) (TaskID, error) {
	if f.st == nil {
		return "", &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator (Config.Store is empty)"}
	}
	spec := TaskSpec{Queue: queue}
	for _, o := range opts {
		o(&spec)
	}
	if err := validateTaskSpec(cap, spec); err != nil {
		return "", err
	}

	// The advert is the source of truth for what a capability costs and needs
	// — not a local registry — because the capability may only exist on
	// another node.
	adv, gated, err := f.capability(cap, spec.Attrs)
	if err != nil {
		return "", err
	}
	if requestType != "" && (!bytes.Equal(requestFP, adv.GetRequestFp()) || requestType != adv.GetRequestType()) {
		return "", &Error{
			Code: ErrSchemaMismatch.Code,
			Message: fmt.Sprintf("fabric: %s expects %s (%x), caller supplied %s (%x)", cap,
				adv.GetRequestType(), adv.GetRequestFp(), requestType, requestFP),
		}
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
	est, ok := cost.estimate(spec.EstimatedUnits)
	if !ok {
		return "", &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: capability cost estimate is negative or overflows int64"}
	}
	if spec.MaxCost > 0 && est > spec.MaxCost {
		return "", &Error{
			Code: ErrBudgetExceeded.Code, Retryable: false,
			Message: fmt.Sprintf("estimated %d micro-USD exceeds MaxCost %d", est, spec.MaxCost),
		}
	}

	attempts := spec.MaxAttempts
	if attempts <= 0 {
		attempts = 3
	}
	// §16: a non-idempotent capability gets one attempt, so a lost lease blocks
	// it instead of running the side effect twice. This is a clamp, not a
	// default: the capability's own claim about repeatability outranks the
	// caller's retry budget, because the caller cannot know whether a second
	// attempt duplicates a payment or an actuator move (Invariant XII).
	if !adv.GetIdempotent() && attempts > 1 {
		attempts = 1
	}
	// §11's spill rule, applied before the row is written: a request over
	// 64 KiB becomes a 68-byte reference and the bytes go to the CAS. This is
	// where Invariant III is actually enforced — the coordinator's SQLite file
	// never sees the payload, so a 4 GB input costs the ledger nothing.
	payload, ref, err := f.spill(ctx, in)
	if err != nil {
		return "", err
	}
	inputs := make([]string, 0, len(spec.Inputs))
	for _, r := range spec.Inputs {
		inputs = append(inputs, r.Hash)
	}
	// §14's gate, read off the advert the capability published. A task that
	// needs a human is written blocked, not pending: admission must not be able
	// to place it while the question is outstanding, and the row surviving a
	// reboot in that state is the whole reason approval is a task state rather
	// than a broker object.
	block := ""
	if gated {
		block = BlockApprovalRequired
	}
	// The hard source-node pin rides the durable scope column (the one
	// per-task string that placement and the worker both see — delegation
	// inherits it, so a pinned job's child turns stay on the same node). Scope
	// preference and the pin are mutually exclusive (validateTaskSpec), so
	// exactly one of the two is written here.
	scope := spec.Scope
	if spec.RequiredNode != "" {
		scope = worker.RequiredNodeScopePrefix + spec.RequiredNode
	}
	id, existing, err := f.st.Submit(f.cfg.Now(), store.Submission{
		Queue: spec.Queue, Capability: cap, Scope: scope, Attrs: spec.Attrs,
		// §10's carrier, taken from the caller's context here because this is
		// the last point at which it exists: placement runs on the
		// coordinator's own goroutine minutes later, so a trace not written
		// with the row is a task that starts a new one on whichever node runs
		// it.
		Trace:               telemetry.Inject(ctx),
		Requires:            requires,
		RequestFP:           adv.GetRequestFp(),
		RequestType:         adv.GetRequestType(),
		ReplyFP:             adv.GetReplyFp(),
		ReplyType:           adv.GetReplyType(),
		ContractFP:          capcontract.Fingerprint(adv),
		CapabilityTimeoutMS: adv.GetTimeoutMs(),
		CancellationPolicy:  adv.GetCancellationPolicy(),
		Request:             payload, RequestRef: ref,
		Inputs: inputs, IdempotencyKey: spec.IdempotencyKey, Idempotent: adv.GetIdempotent(),
		Priority: int64(spec.Priority), EstCostMicro: est, MaxAttempts: int64(attempts),
		Deadline: spec.Deadline, NotBefore: spec.NotBefore, BlockReason: block,
		// §B.3.1's minted_by: the epoch this coordinator mints under. The
		// submitter identity stays the store's PrincipalCoordinator default —
		// §B.3.2 — until a remote submit subject exists (the §14 guard above);
		// CoordEpoch is 0 on a single-process fabric with no lease.
		CoordEpoch: f.coordEpoch(),
		Parent:     spec.Parent,
	})
	if err != nil {
		return "", f.translate(err)
	}
	if !existing {
		// BytesIn measures accepted task data. An idempotent retry returns an
		// existing row and a max-pending refusal accepts no new coordinator data.
		f.coord.Ingest(len(payload))
	}
	f.nudge()
	return TaskID(id), nil
}

// nudge runs a cycle now instead of waiting up to CycleEvery for the next
// tick, so a submitted task starts as soon as there is somewhere to put it
// rather than on the ticker's schedule.
func (f *Fabric) nudge() {
	if f.coord == nil {
		return
	}
	f.coord.Nudge()
}

// capability finds an advertised capability by name AND the attribute
// constraints the caller asked for, using placement's own predicate (§8).
// Submit reads requires, cost, idempotency and request_fp off whatever this
// returns, so matching on the name alone meant a task asking for
// model=qwen3.6 could be described by the 8-B adapter's advert — a smaller
// reservation, a different price, and a request fingerprint that then matches
// no candidate at placement, leaving the task eligible forever.
//
// The second return is §14's verdict across every provider, and it is separate
// from the capability precisely because the two resolve differently: the
// classification is fleet-wide (one provider calling a verb destructive is
// evidence the others' silence is wrong), while requires, cost, idempotence and
// the timeout have to stay the ones the returned provider actually published.
// Returning the stricter provider wholesale let a node that classified itself
// as dangerous also dictate the reservation the quota is charged and the budget
// estimate — for a capability where only request_fp is guaranteed equal.
func (f *Fabric) capability(name string, attrs map[string]string) (*fabricv0.Capability, bool, error) {
	return resolve(f.st, f.cfg.Now(), name, attrs)
}

// resolve is capability without a Fabric. control.go's read verbs run against a
// store opened directly — Open with a Config.Store leads the cell, so a second
// process asking "what is here" would contend for cell leadership — and they
// have to resolve a capability exactly the way Submit does, or `describe` would
// answer for a provider `call` would not pick.
func resolve(st *store.Store, now time.Time, name string, attrs map[string]string) (*fabricv0.Capability, bool, error) {
	ws, err := st.Workers()
	if err != nil {
		return nil, false, err
	}
	var found *fabricv0.Capability
	var gated bool
	for _, w := range ws {
		if w.Draining || now.Sub(w.LastHeartbeat) > sched.WorkerDeadAfter {
			continue
		}
		c := sched.CapOf(w.Advert, name, attrs, nil)
		if c == nil {
			continue
		}
		gated = gated || needsApproval(Risk(c.GetRisk()), SideEffect(c.GetSideEffect()))
		if found == nil {
			found = c
			continue
		}
		// A task freezes every policy that affects its safety, not only the
		// request shape. Resolving idempotence, timeout, price, risk, side effects,
		// or reply schema by worker-id order can make the scheduler place work
		// under a contract different from the one admission approved.
		if !capcontract.Equal(found, c) {
			return nil, false, &Error{
				Code: ErrSchemaMismatch.Code,
				Message: "providers of " + name + " disagree about the capability contract; " +
					"constrain the choice with fabric.Attr",
			}
		}
	}
	if found == nil {
		return nil, false, &Error{
			Code: ErrNoWorker.Code, Retryable: true,
			Message: fmt.Sprintf("no worker provides %s with attrs %v", name, attrs),
		}
	}
	return found, gated, nil
}

// Status is why a task is where it is: its state plus the reason it carries.
//
// It exists because the reasons the fabric already records are otherwise
// invisible until the task ends. A task held by §7's max_running or §8.5's
// budget stays *pending* with its error_json set — Await cannot return it,
// since the task is not finished and may still run — so without this the
// caller of a task that is never going to move sees an empty queue and a
// context deadline, which is exactly the "remote failure is invisible" §0
// forbids.
func Status(f *Fabric, id TaskID) (TaskStatus, error) {
	if f.st == nil {
		return TaskStatus{}, &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	t, err := f.st.Get(string(id))
	if err != nil {
		return TaskStatus{}, f.translate(err)
	}
	st := TaskStatus{
		State: t.State, Attempt: t.Attempt, MaxAttempts: t.MaxAttempts,
		BlockReason: t.BlockReason, Worker: WorkerID(t.LeaseOwner), Epoch: t.LeaseEpoch,
	}
	if e := ErrorFromProto(t.Error); e != nil {
		st.Reason, _ = e.(*Error)
	}
	return st, nil
}

// TaskStatus is §4's read model of one task row.
type TaskStatus struct {
	State       string
	Attempt     int64
	MaxAttempts int64
	Worker      WorkerID
	Epoch       uint64
	BlockReason string
	// Reason is the last recorded error: the admission or budget refusal that
	// is holding a pending task, or the failure that ended it. nil when there
	// is none.
	Reason *Error
}

// Await blocks until the task finishes and returns its typed result.
func Await[O proto.Message](ctx context.Context, f *Fabric, id TaskID) (O, error) {
	var zero O
	b, err := awaitBytes(ctx, f, id, fp.FingerprintOf(zero), string(zero.ProtoReflect().Descriptor().FullName()))
	if err != nil {
		return zero, err
	}
	out := zero.ProtoReflect().New().Interface().(O)
	if err := proto.Unmarshal(b, out); err != nil {
		return zero, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
	}
	return out, nil
}

// AwaitBytes is Await's raw-bytes sibling: it blocks until the task finishes
// and returns the result exactly as the CAS or the row held it, unmarshalled
// by nobody. §13.2's relay handler needs it because it has no O — the child
// cell's reply type is whatever that cell's capability advertised, and the
// parent-side adapter forwarding the reply back across the hop never decodes
// it, only spills and relays it.
func AwaitBytes(ctx context.Context, f *Fabric, id TaskID) ([]byte, error) {
	return awaitBytes(ctx, f, id, nil, "")
}

// awaitBytes is Await and AwaitBytes' shared wait loop. Everything up to the
// point a result exists — the watch subscription, the state switch, every
// error and hint — is identical whether the caller wants a proto.Message or
// raw bytes; only what happens to the resolved payload differs, which is
// Await's one line unmarshalling it.
// wantType empty turns the reply-contract check off, and that is AwaitBytes'
// case rather than a loophole: bytes have no descriptor, so a relay handler has
// nothing of its own to assert the row's reply_fp against. It forwards what the
// child cell produced, and the typed Await at the far end of the chain is where
// the contract is finally checked.
func awaitBytes(ctx context.Context, f *Fabric, id TaskID, wantFP []byte, wantType string) ([]byte, error) {
	if f.st == nil {
		return nil, &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	// Subscribe before the first read: a task that finishes between the read
	// and the subscribe must not leave this blocked forever.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	evs := f.st.Watch(wctx, string(id))
	for {
		t, err := f.st.Get(string(id))
		if err != nil {
			return nil, f.translate(err)
		}
		switch {
		case t.State == StateSucceeded:
			// Pre-contract succeeded rows have neither reply field. Their result
			// was written before the coordinator recorded a typed reply contract,
			// so keep them readable during a rolling upgrade and let the caller's
			// generic type select the decode target. Once any task contract field
			// exists, however, an empty or mismatched reply is a real schema error.
			legacyReply := capcontract.LegacyTask(t.RequestType, t.ReplyFP, t.ReplyType, t.ContractFP, t.CapabilityTimeoutMS)
			if wantType != "" && !legacyReply && (!bytes.Equal(wantFP, t.ReplyFP) || wantType != t.ReplyType) {
				return nil, &Error{Code: ErrSchemaMismatch.Code,
					Message: fmt.Sprintf("fabric: task %s returns %s (%x), caller requested %s (%x)",
						id, t.ReplyType, t.ReplyFP, wantType, wantFP)}
			}
			// A result over 64 KiB is in the CAS, not in the row (§11): the
			// task table holds the reference and the caller fetches the bytes,
			// which is what keeps a large reply out of the coordinator too.
			return f.unspill(ctx, t.Result, t.ResultRef)
		case t.State == StateFailed, t.State == StateCancelled:
			if e := ErrorFromProto(t.Error); e != nil {
				return nil, e
			}
			return nil, &Error{Code: ErrWorkerLost.Code, Message: "task " + t.State + " with no error recorded"}
		case t.State == StateBlocked:
			// A dependency park is a continuation checkpoint, not a terminal
			// state: the parent yielded its reservation while a delegated child
			// runs, and the coordinator wakes it durably when the child reaches
			// a terminal state — no human is involved and no retry is spent.
			// Await keeps polling through it, so a caller waiting on a
			// delegating task sees it complete exactly as if it had never
			// parked (grand-plan Phase 3: approval wait and dependency wait are
			// distinguishable; only the human-gated waits are reported).
			if _, isDependencyPark := store.ParseDependencyBlockReason(t.BlockReason); isDependencyPark {
				break
			}
			// The hint is the reason's, not one reason's: §14's approval block
			// is now the common one, and telling an operator waiting on a
			// human that their task was interrupted mid-run sends them to the
			// wrong section of the spec.
			hint := "a non-idempotent capability whose lease expired is never re-run (§5.3)"
			if t.BlockReason == BlockApprovalRequired {
				hint = "waiting for a human (§14); release it with fabric.Resume or `fabric approve`"
			}
			return nil, &Error{
				Code: ErrBlocked.Code, Message: "task blocked: " + t.BlockReason,
				Hint: hint,
			}
		}
		select {
		case _, ok := <-evs:
			if !ok {
				// The watcher stopped. If the caller's own context ended, that
				// is the branch below and gets its answer; otherwise the
				// journal read failed, and reporting a retryable TIMEOUT for a
				// store that is not answering sends the caller back into the
				// same wait forever (Invariant VIII: a failure is never
				// invisible).
				if ctx.Err() == nil {
					return nil, &Error{
						Code: ErrWorkerLost.Code, Retryable: true,
						Message: "task watch stopped: the journal could not be read",
					}
				}
				return nil, awaitCtxErr(ctx)
			}
		case <-ctx.Done():
			return nil, awaitCtxErr(ctx)
		}
	}
}

// awaitCtxErr is §4.2's two ways for a wait to end: the caller's own
// cancellation is CANCELLED, not TIMEOUT, because they call for different
// things — a timeout is retryable, a cancel is the caller saying it no longer
// wants the answer. The task itself keeps running; stopping it is Cancel's job.
func awaitCtxErr(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return &Error{Code: ErrCancelled.Code, Message: ctx.Err().Error()}
	}
	return &Error{Code: ErrTimeout.Code, Retryable: true, Message: ctx.Err().Error()}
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
	// Who to tell comes out of the cancelling transaction, not out of a read
	// taken before it: placement runs on its own goroutine, so a task that this
	// caller saw eligible can be leased between the two, and a Cancel decided
	// from the earlier read tells nobody — or tells the worker an epoch one
	// below the one it was granted, which worker.abort ignores. Either way the
	// handler runs to completion against an operator who was told the task was
	// cancelled (§5.1: best-effort at the worker, authoritative in the store).
	owner, epoch, err := f.st.Cancel(f.cfg.Now(), string(id), reason)
	if err != nil {
		return f.translate(err)
	}
	// §5 owned-descendant cascade: this cancel succeeded, so cancel the
	// children it owned and lost every other live parent to. The store pass is
	// idempotent and also self-heals a cascade a previous crash interrupted.
	// Children with their own lease owners are told to let go below, exactly
	// like the parent.
	cascaded, err := f.st.CascadeCanceledOwners(f.cfg.Now())
	if err != nil {
		return f.translate(err)
	}
	// coord_epoch is not optional on a coordinator-originated message
	// (Invariant XV): the worker refuses a lower one, so an unstamped cancel
	// from a fabric whose coordinator has a non-zero epoch would be dropped as
	// stale and the handler would run on.
	coordEpoch := f.coord.Epoch()
	for _, c := range cascaded {
		if c.Owner == "" {
			continue
		}
		b, err := proto.Marshal(&fabricv0.Cancel{
			TaskId: c.TaskID, Epoch: c.Epoch, Reason: c.Reason,
			CoordEpoch: coordEpoch,
		})
		if err != nil {
			return err
		}
		if err := f.bus.Publish(ctx, bus.SubjCancel(f.cfg.Cell, c.Owner), b); err != nil {
			return err
		}
	}
	if owner != "" {
		b, err := proto.Marshal(&fabricv0.Cancel{
			TaskId: string(id), Epoch: epoch, Reason: reason,
			CoordEpoch: coordEpoch,
		})
		if err != nil {
			return err
		}
		return f.bus.Publish(ctx, bus.SubjCancel(f.cfg.Cell, owner), b)
	}
	return nil
}

// BlockApprovalRequired is the block_reason of a task §14's gate stopped at
// Submit. It is a constant because it is what a caller in Await is handed as
// text and what an operator's tooling branches on.
const BlockApprovalRequired = "APPROVAL_REQUIRED"

// needsApproval is §14's gate. The rule itself lives in `worker` because the
// Command lane has to run it too and that package cannot import this one; this
// is the Submit end of the same gate.
func needsApproval(risk Risk, se SideEffect) bool {
	return worker.NeedsApproval(string(risk), string(se))
}

// Resume is §5.1's blocked --approve/resume--> eligible edge: the human answer
// to a task the reaper parked because its capability is not idempotent and its
// lease expired (Invariant XII). It is the half of §14's approval flow that
// this stage can have — the decision, without the HTTP surface that carries it
// — and without it `blocked` is a state with no exit, so every interrupted
// system.reboot in the table stays there for the life of the process.
//
// NOT_FOUND when the task is not blocked, which is also how two approvals of
// the same task resolve: the first moves it, the second is told it did not.
// It answers both gates: §14's at Submit and RequireApproval's mid-run.
func Resume(ctx context.Context, f *Fabric, id TaskID) error {
	if f.st == nil {
		return &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	return f.translate(f.st.Resume(f.cfg.Now(), string(id)))
}

// Reject is the other edge, blocked --reject--> failed: the human said no. The
// task is finalized with CANCELLED and the reason, so a caller in Await stops
// waiting instead of being told nothing.
func Reject(ctx context.Context, f *Fabric, id TaskID, reason string) error {
	if f.st == nil {
		return &Error{Code: ErrNotFound.Code, Message: "fabric: this node has no coordinator"}
	}
	return f.translate(f.st.Reject(f.cfg.Now(), string(id), reason))
}

// ErrParked is worker.ErrParked: what RequireApproval returns once the task is
// blocked. A handler tests it only if it wants to; returning it is the point.
var ErrParked = worker.ErrParked

// RequireApproval is §14's approval gate at handler level, re-exported from
// worker for capability handlers: park THIS task on a human, releasing its
// reservation, and stop. §14's other gate runs at Submit off the advert's
// declared Risk and SideEffect (needsApproval) and can only judge a capability
// that is dangerous by nature; this is the one a handler calls when it
// discovers halfway through that this particular call needs a person —
// hermes-agent's DANGEROUS_PATTERNS for tool.bash, agentd's needs_review for an
// interrupted non-idempotent tool.
//
// It returns ErrParked on success and the handler must return it: the attempt
// is over. Resume (or the CLI, or the deck) is the answer, and it sends the row
// back to eligible for a fresh lease on whichever node is free then.
func RequireApproval(ctx context.Context, reason string) error {
	return worker.RequireApproval(ctx, reason)
}

// JournalRunEvent is worker.JournalRunEvent re-exported for capability
// handlers (BLUEPRINT §17 row 5, NORTHSTAR.md): append one of an agentd run's
// semantic events to the running task's ledger. The task id and lease epoch
// are read from the handler's ctx, the worker id from the worker that owns the
// attempt — the coordinator fences the write on exactly that triple — so a
// handler only ever journals to its own task, under its own lease.
func JournalRunEvent(ctx context.Context, eventType, payload, dedupeKey string) error {
	return worker.JournalRunEvent(ctx, eventType, payload, dedupeKey)
}

// CallID re-exports worker.CallID: the task id of the attempt ctx belongs to,
// or "" on a lane with no task row (a Command). A long-lived handler binds its
// run's identity to it.
func CallID(ctx context.Context) string { return worker.CallID(ctx) }

// CallEpoch re-exports worker.CallEpoch: the lease epoch of the attempt ctx
// belongs to, or 0 on a lane with no lease.
func CallEpoch(ctx context.Context) uint64 { return worker.CallEpoch(ctx) }

// ReadRunJournal re-exports worker.ReadRunJournal: fetch a task's journal
// rows after a seq from the coordinator (BLUEPRINT §17 row 5, the read half
// of a run's ledger). Available inside a task attempt.
func ReadRunJournal(ctx context.Context, taskID string, afterSeq uint64) (eventsJSON, taskState, blockReason string, err error) {
	return worker.ReadRunJournal(ctx, taskID, afterSeq)
}

// ---- do ------------------------------------------------------------------

// Do is a Command: §4's "synchronous, at-most-once, no queue, no lease". It is
// one request/reply on fabric.<cell>.cmd.<capability> with queue group
// <capability> (§9.2), so exactly one provider answers.
//
// It is deliberately not Submit plus Await. A Command that went through the
// task table would inherit everything the table is for — a durable row, an
// admission decision, a placement round trip, a lease and its renewals — for a
// call whose caller is sitting on the other end of the socket and whose answer
// is worthless once it hangs up. It would also need a coordinator, which
// Invariant VII says a Command must not: a worker-only node must be able to
// call its peers.
//
// Prefer names a node and is a pin, not a hint: the call goes to that node's
// own command subject (bus.SubjCmdAt) and gets NO_WORKER if that machine is not
// providing the capability, rather than being answered by a peer that is. There
// is no scoring step on this lane to weigh a soft affinity in — §9.2 lets the
// transport's queue group choose among providers — so a preference that could
// be silently ignored would be worse than none: the caller's reason for naming
// a machine (that device is attached to it, that link is the one being
// measured) is never satisfied by another node's answer. Submit is the call
// that gets placement and scoring.
//
// Nothing on this lane is fenced: there is no lease, so Invariant I does not
// apply and a reply that arrives after the caller gave up is simply dropped. A
// request that reaches a worker whose answer is lost has still run. Use Submit
// for anything that touches a device or spends money.
func Do[O proto.Message](ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...CallOption) (O, error) {
	var zero O
	if err := bus.CheckToken("capability", cap); err != nil {
		return zero, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
	}
	if in == nil || !in.ProtoReflect().IsValid() {
		return zero, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: command request is nil"}
	}
	spec := CallSpec{Timeout: DefaultCallTimeout}
	for _, o := range opts {
		o(&spec)
	}
	if spec.Timeout < 0 {
		return zero, &Error{Code: ErrSchemaMismatch.Code,
			Message: "fabric: command timeout cannot be negative"}
	}
	if spec.Prefer != "" {
		if err := bus.CheckToken("preferred node", spec.Prefer); err != nil {
			return zero, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + err.Error()}
		}
	}
	marshalled, err := proto.Marshal(in)
	if err != nil {
		return zero, err
	}
	// §11's spill rule applies to a Command's payload too, and over NATS it is
	// not an optimisation: the default max_payload is 1 MiB, so a Do with a
	// large input is undeliverable unless it travels as a reference.
	env, err := f.envelope(ctx, fabricv0.Kind_COMMAND, cap, marshalled)
	if err != nil {
		return zero, err
	}
	env.SchemaFp = fp.FingerprintOf(in)
	env.TypeName = string(in.ProtoReflect().Descriptor().FullName())
	req, err := proto.Marshal(env)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()

	subj := bus.SubjCmd(f.cfg.Cell, cap)
	if spec.Prefer != "" {
		subj = bus.SubjCmdAt(f.cfg.Cell, spec.Prefer, cap)
	}
	rb, err := f.bus.Request(ctx, subj, req, spec.Timeout)
	switch {
	case errors.Is(err, bus.ErrNoResponders):
		// The transport fact behind NO_WORKER: nothing is subscribed to this
		// capability's subject at all, which a timeout would have hidden
		// behind a wait (Invariant VIII).
		where := ""
		if spec.Prefer != "" {
			where = " on node " + spec.Prefer
		}
		return zero, &Error{
			Code: ErrNoWorker.Code, Retryable: true,
			Message: "no worker provides " + cap + where,
		}
	case errors.Is(err, bus.ErrNoReply):
		// A provider was subscribed, it ran, and it answered nothing. That is
		// the worker losing the call, not the network losing it: retrying is
		// right, calling it a timeout is not (§4.2).
		return zero, &Error{
			Code: ErrWorkerLost.Code, Retryable: true,
			Message: "worker answering " + cap + " sent no reply",
		}
	case errors.Is(err, context.Canceled):
		return zero, &Error{Code: ErrCancelled.Code, Message: err.Error()}
	case err != nil:
		return zero, &Error{Code: ErrTimeout.Code, Retryable: true, Message: err.Error()}
	}

	// The reply is a Complete: result or a coded error, the same two outcomes
	// as a task, on a message §10 already froze.
	var rep fabricv0.Complete
	if err := proto.Unmarshal(rb, &rep); err != nil {
		return zero, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
	}
	if werr := rep.GetError(); werr != nil {
		return zero, ErrorFromProto(werr)
	}
	expectedFP := fp.FingerprintOf(zero)
	expectedType := string(zero.ProtoReflect().Descriptor().FullName())
	if !bytes.Equal(rep.GetSchemaFp(), expectedFP) || rep.GetTypeName() != expectedType {
		return zero, &Error{Code: ErrSchemaMismatch.Code,
			Message: fmt.Sprintf("fabric: command %s returned %s (%x), caller requested %s (%x)",
				cap, rep.GetTypeName(), rep.GetSchemaFp(), expectedType, expectedFP)}
	}
	b, err := f.unspill(ctx, rep.GetResult(), rep.GetResultRef())
	if err != nil {
		return zero, err
	}
	out := zero.ProtoReflect().New().Interface().(O)
	if err := proto.Unmarshal(b, out); err != nil {
		return zero, &Error{Code: ErrSchemaMismatch.Code, Message: err.Error()}
	}
	return out, nil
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
	case errors.Is(err, store.ErrUnauthorized):
		return &Error{Code: ErrUnauthorized.Code, Message: err.Error()}
	}
	var full *store.MaxPendingError
	if errors.As(err, &full) {
		return &Error{Code: ErrAdmissionRejected.Code, Retryable: true, Message: full.Error()}
	}
	return err
}
