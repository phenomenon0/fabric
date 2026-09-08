// Package sched is the coordinator's one goroutine: BLUEPRINT §7's admission,
// §8's placement and §5.3's reaper, run serially in a single cycle.
//
// Serial is the design, not an implementation detail. Kubernetes runs its
// scheduling cycles one at a time and Nomad funnels every plan through one
// leader applier for the same reason: the moment two cycles overlap, both read
// the same free capacity and both spend it.
package sched

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/apierror"
	"github.com/phenomenon0/fabric/internal/capcontract"
	"github.com/phenomenon0/fabric/internal/protocol"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
)

// Lease timings, §16's v0 numbers. They are constants because they are a
// protocol agreement between coordinator and worker, not a tuning knob: the
// worker renews at a third of the lease so two renewals can be lost before the
// reaper acts.
const (
	LeaseTTL   = 30 * time.Second
	CycleEvery = 5 * time.Second
	// WorkerDeadAfter is the advert TTL judged on last_heartbeat_at rather than
	// on the bucket, which is why it is the same constant and not a second 15 s.
	WorkerDeadAfter = bus.WorkerTTL
	assignTimeout   = 2 * time.Second

	// placeBudget bounds one placement pass in wall-clock time. The whole
	// coordinator is one goroutine (§8's single writer), and every
	// worker-originated call — START, PROGRESS, COMPLETE, RENEW — is funnelled
	// onto it, so time spent in place() is time those calls are queued behind.
	// Without a budget a run of unreachable workers costs assignTimeout each
	// and the pass grows without limit: 3 dead candidates already exceed
	// worker.CallTimeout, and every worker on the fabric starts timing out its
	// renewals and losing leases it is still serving.
	//
	// Under worker.CallTimeout (5 s) on purpose, with room for the SQLite work
	// around the calls. Whatever is left unplaced is placed next cycle — the
	// pass is idempotent by construction, since it reads the queue fresh.
	placeBudget = 2500 * time.Millisecond
	// A cycle may yield to a bounded batch of already-waiting worker writes,
	// but an unbounded drain lets a noisy worker starve reap and placement.
	maxInboundBeforeCycle = 128

	// workerRetention is how long a silent advert stays in the table after it
	// has stopped counting for placement. It is a multiple of WorkerDeadAfter
	// rather than equal to it so a worker that comes back inside a few cycles
	// keeps its row (and its loaded-model score) instead of being re-learned.
	workerRetention = 4 * WorkerDeadAfter
)

// Config is everything the coordinator needs. Now is injectable so the tests
// can expire a lease without sleeping for 30 seconds; Interval of 0 means the
// caller drives every cycle with CycleNow, which is how the red-team tests get
// a deterministic order of events.
type Config struct {
	Store      *store.Store
	Bus        bus.Bus
	Cell       string
	Now        func() time.Time
	Interval   time.Duration
	CoordEpoch uint64
	Log        *slog.Logger

	// EventRetention is how long a finalized task's journal is kept. Zero —
	// the default — keeps it forever, which is what this coordinator did
	// before the knob existed, and is the only safe default: how long an
	// operator must retain an audit trail is their policy, not this code's.
	EventRetention time.Duration

	// PlacementEvidence optionally attaches the broker evidence engine to
	// placement (Phase 7, decision side). While the engine is inactive —
	// the default — placement order is byte-identical to the baseline path;
	// the feed only records shadow-comparison windows and the audit. Nil
	// keeps placement exactly as it was before Phase 7.
	PlacementEvidence *evidence.Store
	// PlacementEvidenceActivate is the operator seam behind a
	// -placement-evidence-activate flag. The engine refuses to arm until a
	// comparison window has been recorded; production defaults to false.
	PlacementEvidenceActivate bool
}

type Coordinator struct {
	st    *store.Store
	bus   bus.Bus
	cell  string
	now   func() time.Time
	every time.Duration
	epoch uint64
	keep  time.Duration
	log   *slog.Logger

	// inbound serialises every worker-originated write onto the cycle
	// goroutine. It is what makes "the worker's START cannot overtake the
	// LEASE it is fenced against" an ordering rather than a race: a message
	// that arrives while a cycle is running is run after it, not during.
	inbound  chan func()
	cycles   chan chan error
	nudges   chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once

	subs             []bus.Sub
	wg               sync.WaitGroup
	callbacks        sync.WaitGroup
	callbackMu       sync.Mutex
	callbacksClosing bool

	// cancel stops this coordinator independently of the process that hosts it.
	// A Fabric may remain a healthy worker after losing the coordinator lease,
	// so cancelling the parent context would tear down too much; merely waiting
	// here would deadlock because run only exits when its context is cancelled.
	lifecycleMu sync.Mutex
	cancelRun   context.CancelFunc
	started     bool
	closed      bool
	closeOnce   sync.Once
	closeDone   chan struct{}

	// bytesIn counts every byte of task data this coordinator has accepted,
	// over the bus and through the local Submit path alike. It exists because
	// Invariant III ("bulk data never transits the coordinator") is otherwise
	// only a claim: §17 row 3's criterion is a number, and a spill rule that
	// silently stopped working would still pass every functional test while a
	// 4 GB input walked through the ledger.
	bytesIn atomic.Uint64

	// onnode is the coordinator's live on-node session registry (journey-7A
	// seed): sessions bound through BindOnNodeSession gate the Start of their
	// job until every declared I/O binding holds a fenced lease.
	onnode onNodeSessions

	// drains is the Phase-8 node-drain ledger: operator-initiated drains that
	// stop new admission to a node and close its bounded on-node sessions
	// before the node may rejoin on a fresh observation. Placement consults it
	// every pass (drainingNode); cycle() advances it (drainStep) and rebuilds
	// it from durable draining worker rows (reconcileDrains). Unlike sick it
	// is touched from the operator surface as well as the cycle goroutine, so
	// it is mutex-guarded.
	drains drainLedger

	// sick is the quarantine ledger, keyed by node. Only the cycle goroutine
	// touches it — cycle() writes it after Reap, onComplete clears it, and
	// every worker-originated handler is funnelled through serial() onto that
	// same goroutine — so it needs no lock, like every other field here.
	sick map[string]*health

	// pe is the Phase-7 decision feed; nil when no engine was attached.
	pe *placementFeed
	// metrics is the scrape surface's counters. Separate from the fields above
	// because it is the one part of this struct a second goroutine reads: the
	// atomics inside it are what let /metrics answer without going through
	// serial() and stalling every worker op behind a scrape.
	metrics *metrics
}

// BytesIn is that counter. It is monotonic for the life of the process.
func (c *Coordinator) BytesIn() uint64 { return c.bytesIn.Load() }

// Ingest records n bytes that reached the coordinator without crossing the bus
// — a Submit made through the library on the coordinator's own process. Not
// counting them would make BytesIn measure the transport rather than the
// coordinator, and the payload §11 is about is exactly the one that arrives
// this way in a single-process fabric.
func (c *Coordinator) Ingest(n int) {
	if n > 0 {
		c.bytesIn.Add(uint64(n))
	}
}

func New(cfg Config) *Coordinator {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Cell == "" {
		cfg.Cell = "home"
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	co := &Coordinator{
		st: cfg.Store, bus: cfg.Bus, cell: cfg.Cell, now: cfg.Now,
		every: cfg.Interval, epoch: cfg.CoordEpoch, keep: cfg.EventRetention, log: cfg.Log,
		sick:      map[string]*health{},
		pe:        nil,
		onnode:    onNodeSessions{},
		drains:    drainLedger{entries: map[string]*drainEntry{}},
		metrics:   newMetrics(),
		inbound:   make(chan func()),
		cycles:    make(chan chan error),
		nudges:    make(chan struct{}, 1),
		stopped:   make(chan struct{}),
		closeDone: make(chan struct{}),
	}
	if cfg.PlacementEvidence != nil {
		co.pe = &placementFeed{engine: cfg.PlacementEvidence, activate: cfg.PlacementEvidenceActivate}
	}
	return co
}

// Start subscribes and then owns the coordinator's state on its own goroutine
// until ctx is done. Subscribing happens on the caller's goroutine so that a
// worker started after Start cannot heartbeat into a coordinator that is not
// listening yet.
func (c *Coordinator) Start(ctx context.Context) error {
	c.lifecycleMu.Lock()
	if c.closed {
		c.lifecycleMu.Unlock()
		return errors.New("fabric/sched: coordinator is closed")
	}
	if c.started {
		c.lifecycleMu.Unlock()
		return errors.New("fabric/sched: coordinator already started")
	}
	if err := ctx.Err(); err != nil {
		c.lifecycleMu.Unlock()
		return err
	}
	c.started = true
	runCtx, cancel := context.WithCancel(ctx)
	c.cancelRun = cancel
	if err := c.subscribe(runCtx); err != nil {
		cancel()
		c.closeCallbackGate()
		for _, s := range c.subs {
			_ = s.Unsubscribe()
		}
		c.subs = nil
		// No run goroutine exists to close stopped. Closing it here releases a
		// callback from an earlier successful binding that raced the later
		// subscription failure. A failed Start is terminal for this instance;
		// callers construct a fresh coordinator to retry.
		c.closed = true
		c.stopOnce.Do(func() { close(c.stopped) })
		c.lifecycleMu.Unlock()
		c.callbacks.Wait()
		return err
	}
	// Add while lifecycleMu is still held. Otherwise Close can observe cancelRun,
	// cancel it, and enter Wait while Start is about to Add its first goroutine;
	// sync.WaitGroup explicitly forbids a positive Add racing a zero-count Wait.
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.run(runCtx)
	}()
	c.lifecycleMu.Unlock()
	return nil
}

// Epoch is this coordinator's authority epoch (Invariant XV). Anything that
// sends a worker a coordinator-originated message has to stamp it, or the
// worker cannot tell a current instruction from one issued by an instance that
// has already been replaced.
func (c *Coordinator) Epoch() uint64 { return c.epoch }

// Close first revokes this coordinator's local authority and then waits for
// every subscription and the cycle goroutine to stop. It is safe to call more
// than once and concurrently with a lease-renewal failure.
func (c *Coordinator) Close() {
	c.closeOnce.Do(func() {
		c.lifecycleMu.Lock()
		c.closed = true
		started := c.started
		cancel := c.cancelRun
		c.closeCallbackGate()
		if !started {
			c.stopOnce.Do(func() { close(c.stopped) })
		}
		c.lifecycleMu.Unlock()
		if cancel != nil {
			cancel()
		}
		c.wg.Wait()
		// Unsubscribe may race a callback the transport already selected. The
		// callback gate rejects new entries and this wait makes Close a store-use
		// quiescence barrier for Fabric.Close.
		c.callbacks.Wait()
		close(c.closeDone)
	})
	<-c.closeDone
}

func (c *Coordinator) run(ctx context.Context) {
	defer func() {
		for _, s := range c.subs {
			_ = s.Unsubscribe()
		}
		c.closeCallbackGate()
		c.stopOnce.Do(func() { close(c.stopped) })
	}()

	var tick <-chan time.Time
	if c.every > 0 {
		t := time.NewTicker(c.every)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-c.inbound:
			f()
		case done := <-c.cycles:
			c.drainInbound()
			done <- c.cycle(ctx)
		case <-c.nudges:
			c.drainInbound()
			_ = c.cycle(ctx)
		case <-tick:
			// Anything a worker is already blocked on goes first. Under load
			// the tick and the inbound queue are both ready every time round,
			// and select chooses between them at random — a COMPLETE can lose
			// that coin flip several times running and time out behind
			// placement passes that were each individually inside their
			// budget. Placement can always wait a cycle; the caller of a
			// fenced statement is holding a deadline.
			c.drainInbound()
			// The ticker's cycle has nobody to report to; cycle() already
			// logged whatever went wrong and the next tick retries.
			_ = c.cycle(ctx)
		}
	}
}

// drainInbound runs everything already queued by serial, without blocking.
func (c *Coordinator) drainInbound() {
	for range maxInboundBeforeCycle {
		select {
		case f := <-c.inbound:
			f()
		default:
			return
		}
	}
}

// Nudge coalesces fire-and-forget scheduling demand. Submit may be called in a
// burst; one pending cycle is sufficient because a cycle reads the durable
// queue, while one goroutine/CycleNow per task is unbounded duplicate work.
func (c *Coordinator) Nudge() {
	c.lifecycleMu.Lock()
	running := c.started && !c.closed
	c.lifecycleMu.Unlock()
	if !running {
		return
	}
	select {
	case c.nudges <- struct{}{}:
	default:
	}
}

// CycleNow runs one cycle on the coordinator's goroutine and waits for it,
// returning what the cycle hit. Two callers: the tests, which drive the
// scheduler by hand and need "the cycle ran" and "the cycle ran and the store
// was broken" to be different answers, and Submit's nudge, which drops the
// error. The drop is safe because cycle() has already logged every leg it
// failed on, and a nudge has nobody to report to — the caller of Submit already
// has its task id and its answer comes through Watch.
func (c *Coordinator) CycleNow(ctx context.Context) error {
	c.lifecycleMu.Lock()
	running := c.started && !c.closed
	c.lifecycleMu.Unlock()
	if !running {
		return errStopped
	}
	done := make(chan error, 1)
	select {
	case c.cycles <- done:
	case <-c.stopped:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		return err
	case <-c.stopped:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Coordinator) beginCallback() bool {
	c.callbackMu.Lock()
	defer c.callbackMu.Unlock()
	if c.callbacksClosing {
		return false
	}
	c.callbacks.Add(1)
	return true
}

func (c *Coordinator) endCallback() { c.callbacks.Done() }

func (c *Coordinator) closeCallbackGate() {
	c.callbackMu.Lock()
	c.callbacksClosing = true
	c.callbackMu.Unlock()
}

// cycle is the whole scheduler: expire, admit, place. Reaping runs first
// because it is what frees capacity: it clears reserved_json on every expired
// lease, and placement derives free capacity from that column, so a reap in the
// same cycle is the difference between placing against a dead worker's
// reservations and placing against the truth. (The reaped task itself is not
// placeable this cycle — §5.1 sends a retry back through pending, and admission
// has already run by the time it lands there.)
//
// All three phases run even if an earlier one failed — they are independent
// enough that a store hiccup in admission is no reason to stop placing what is
// already eligible — and the first error is returned for the caller that has
// somewhere to put it.
func (c *Coordinator) cycle(ctx context.Context) error {
	now := c.now()
	// Wall clock, not c.now(): this measures how long the single cycle
	// goroutine was unavailable to workers, which is real elapsed time — the
	// same reason placeBudget budgets on time.Now.
	started := time.Now()
	defer func() {
		c.metrics.cycles.Add(1)
		c.metrics.cycleNanos.Add(uint64(time.Since(started)))
	}()
	var firstErr error
	fail := func(what string, err error) {
		c.log.Error("fabric/sched: "+what, "err", err)
		if firstErr == nil {
			firstErr = err
		}
	}
	// REAP is §5.3's expiry statement, and it is one set-based UPDATE in the
	// store rather than a scan here: the coordinator must not hold a list of
	// leases in memory that can disagree with the table the fence reads. The
	// epoch is not reset, so the dead owner's late COMMIT still fails the
	// fence — that is the whole point of the statement.
	if reaped, err := c.st.Reap(now); err != nil {
		fail("reap", err)
	} else if len(reaped) > 0 {
		c.log.Info("fabric/sched: reaped", "n", len(reaped))
		// Charge the nodes whose leases those were. An expiry is the one
		// failure the coordinator can attribute to a machine rather than to a
		// task: the worker held the lease and stopped renewing it, which is a
		// statement about the process, not about the work.
		c.expired(now, reaped)
	}
	if woken, err := c.st.WakeReadyDependencies(now); err != nil {
		fail("wake dependencies", err)
	} else if len(woken) > 0 {
		c.log.Info("fabric/sched: woke delegated parents", "n", len(woken))
	}
	c.publishQuarantined(now)
	if err := c.admit(now); err != nil {
		fail("admit", err)
	}
	// §5 owned-descendant cancellation: run after admit (which expires
	// deadlines) and before placement, so a parent cancelled by an operator or
	// expired by its deadline cascades to its unreferenced children before a
	// new cycle could re-lease them. It is idempotent, which is also what
	// repairs a crash between a user Cancel and the rest of its cascade: the
	// next cycle finds the cancelled parent's unreferenced child and cancels
	// it, with no double cancel.
	if cascaded, err := c.st.CascadeCanceledOwners(now); err != nil {
		fail("cascade owned descendants", err)
	} else if len(cascaded) > 0 {
		c.log.Info("fabric/sched: cancelled orphaned children of cancelled parents", "n", len(cascaded))
	}
	// Phase-8 drain restore: operator drain markers are coordinator-durable
	// (node_drains rows); a coordinator that restarted mid-operator-drain must
	// re-fence the node BEFORE this cycle's placement could re-admit it. The
	// all-workers-draining case is re-derived after placement (reconcileDrains).
	if err := c.restoreDrains(now); err != nil {
		fail("restore drains", err)
	}
	if err := c.place(ctx, now); err != nil {
		fail("place", err)
	}
	// Phase-8 drain step: reconcile the ledger from durable draining worker
	// rows (a coordinator that restarted mid-drain keeps the node fenced) and
	// advance any drain that now holds no work — closing its bounded on-node
	// sessions exactly once and letting a fresh worker observation rejoin.
	c.reconcileDrains(now)
	c.drainStep(now)
	// Forget adverts nothing has refreshed. A NATS bucket TTL expiry arrives as
	// no event at all — there is no delete marker — so the Watch below cannot be
	// the only thing that removes rows; without this every process restart, which
	// mints a fresh worker_id, would leave one permanent row behind.
	if n, err := c.st.PruneWorkers(now.Add(-workerRetention)); err != nil {
		fail("prune workers", err)
	} else if n > 0 {
		c.log.Info("fabric/sched: forgot silent workers", "n", n)
	}
	// Retention, on the same cycle as the reaper and for the same reason: it is
	// a set-based DELETE in the store, so the coordinator never holds a list of
	// rows that can disagree with the table. Zero is off, and off is the
	// default — see Config.EventRetention.
	if c.keep > 0 {
		if n, err := c.st.PruneEvents(now.Add(-c.keep)); err != nil {
			fail("prune events", err)
		} else if n > 0 {
			c.log.Info("fabric/sched: pruned journal rows of finalized tasks",
				"n", n, "older_than", c.keep.String())
		}
	}
	// Wake this process's watchers once a cycle whatever happened above. Watch
	// follows the journal on an in-process notification, so a row written by a
	// second process against the same file — `fabric approve|reject -db …`,
	// §14's decision until fabricd serves it itself — reached nobody blocked in
	// Await until this process next wrote something of its own. A wakeup costs
	// each watcher one re-read from its own cursor and carries no payload, so
	// waking unconditionally is cheaper than asking the journal whether it
	// moved.
	c.st.Wake()
	return firstErr
}

// ---- bus -----------------------------------------------------------------

func (c *Coordinator) subscribe(ctx context.Context) error {
	// Worker-originated task ops ride per-worker subjects — bus.SubjStart(cell,
	// worker) & co. (§9.4, §21:1118) — so the server itself refuses a forged
	// publish from another worker's credential before this process sees it.
	// The coordinator subscribes each op with a ">" wildcard in the worker
	// token (bus.SubjTaskOp(cell, op, ">")) and every handler parses the
	// worker out of m.Subject: the subject is the one thing a permission file
	// can name, and the check each handler makes (subject worker == body
	// worker_id) is where the identity claim meets the fenced statement.
	// The wildcard is per op, never "fabric.<cell>.task.>": that would also
	// cover the assign/cancel lanes the coordinator itself publishes, and the
	// coordinator would answer its own Requests.
	type binding struct {
		subject string
		h       func(bus.Msg) error
	}
	for _, b := range []binding{
		{bus.SubjStart(c.cell, ">"), c.onStart},
		{bus.SubjComplete(c.cell, ">"), c.onComplete},
		{bus.SubjProgress(c.cell, ">"), c.onProgress},
		{bus.SubjRunAppend(c.cell, ">"), c.onRunAppend},
		{bus.SubjBlock(c.cell, ">"), c.onBlock},
	} {
		h := b.h
		s, err := c.bus.Subscribe(b.subject, "coordinator", func(m bus.Msg) {
			if !c.beginCallback() {
				return
			}
			defer c.endCallback()
			c.Ingest(len(m.Data))
			c.reply(m, c.serial(func() error { return h(m) }))
		})
		if err != nil {
			return err
		}
		c.subs = append(c.subs, s)
	}
	// Delegate has a data reply rather than the empty acknowledgement used by
	// fenced writes, so it cannot share the binding above.  It is still
	// serialized onto the cycle goroutine: creating the child and observing its
	// current terminal state must not race another request with the same key.
	sd, err := c.bus.Subscribe(bus.SubjDelegate(c.cell, ">"), "coordinator", func(m bus.Msg) {
		if !c.beginCallback() {
			return
		}
		defer c.endCallback()
		c.Ingest(len(m.Data))
		c.onDelegate(m)
	})
	if err != nil {
		return err
	}
	c.subs = append(c.subs, sd)
	// RENEW answers with a RenewAck, not with the empty "it landed" reply the
	// other three use, so it gets its own binding rather than a branch inside
	// reply().
	s0, err := c.bus.Subscribe(bus.SubjRenew(c.cell, ">"), "coordinator", func(m bus.Msg) {
		if !c.beginCallback() {
			return
		}
		defer c.endCallback()
		c.Ingest(len(m.Data))
		c.onRenew(m)
	})
	if err != nil {
		return err
	}
	c.subs = append(c.subs, s0)
	s0b, err := c.bus.Subscribe(bus.SubjRunRead(c.cell, ">"), "coordinator", func(m bus.Msg) {
		if !c.beginCallback() {
			return
		}
		defer c.endCallback()
		c.Ingest(len(m.Data))
		c.onRunRead(m)
	})
	if err != nil {
		return err
	}
	c.subs = append(c.subs, s0b)
	// Adverts are durability class C — rebuilt from heartbeats — so this write
	// does not go through the cycle goroutine. Making the heartbeat wait for a
	// running cycle would stall a worker for the length of a placement round
	// trip to gain nothing: SQLite has one writer either way.
	s, err := c.bus.Watch(bus.KeyWorkers(c.cell), func(key string, val []byte, gone bool) {
		if !c.beginCallback() {
			return
		}
		defer c.endCallback()
		// Not Ingested. BytesIn is Invariant III's meter — "the coordinator is
		// never a bulk-data pipe" — and an advert is liveness, not task data:
		// counting it made the number a function of uptime and worker count,
		// so §17 row 3's criterion would eventually fail on a fabric that had
		// submitted nothing at all.
		//
		// A delete or purge is the prompt path: the row goes now rather than
		// waiting out workerRetention. The key is the transport's own name for
		// the worker, so it needs no body to trust.
		if gone {
			id := strings.TrimPrefix(key, bus.KeyWorkers(c.cell))
			if id == key || id == "" {
				return
			}
			if err := c.st.DeleteWorker(id); err != nil {
				c.log.Error("fabric/sched: delete worker", "worker", id, "err", err)
			}
			return
		}
		var ad fabricv0.Advert
		if err := proto.Unmarshal(val, &ad); err != nil {
			c.log.Error("fabric/sched: advert", "key", key, "err", err)
			return
		}
		// The key is the transport's name for this worker and the body is the
		// worker's own claim to be one; §9.4's rule is that the two must agree.
		// Taking the body alone would let any writer to the KV overwrite
		// another worker's advert — and every lease is fenced on lease_owner,
		// so a forged advert redirects placement at a name whose heartbeats
		// somebody else is sending.
		if want := bus.KeyWorker(c.cell, ad.GetWorkerId()); want != key {
			c.log.Error("fabric/sched: advert worker_id does not match its key",
				"key", key, "worker", ad.GetWorkerId())
			return
		}
		if err := store.ValidateWorkerIdentity(ad.GetWorkerId(), ad.GetNode(), ad.GetBootId()); err != nil {
			c.log.Error("fabric/sched: advert worker identity is invalid", "key", key, "err", err)
			return
		}
		if err := c.st.UpsertWorker(c.now(), &ad); err != nil {
			c.log.Error("fabric/sched: upsert worker", "worker", ad.GetWorkerId(), "err", err)
		}
	})
	if err != nil {
		return err
	}
	c.subs = append(c.subs, s)
	return nil
}

// errStopped is the coordinator being gone; it reaches a worker as TIMEOUT.
var errStopped = errors.New("fabric/sched: coordinator stopped")

// errUnauthorized is §9.4's denial, returned by checkWorker when the worker a
// per-worker task-op subject names disagrees with the worker_id the body
// claims. On an auth-enabled server the server refuses the publish before the
// coordinator ever sees it (that is what the per-worker subject is for); a
// message that still arrives is a misconfigured client, a bug, or the no-auth
// theatre of bus/inproc — and it is journaled as a task_events UNAUTHORIZED
// row rather than dropped, because the C1 journal is the record of the probe.
var errUnauthorized = errors.New("fabric/sched: task-op subject worker does not match the worker_id the body claims")

var errDelegateSchema = errors.New("fabric/sched: invalid delegated task request")

// errDependencyUnsupported is what a parent gets when it tries to park on a
// delegated child without the typed continuation marker (Capability.Resumable).
// Delegates alone authorizes creating a child; it does not promise that the
// parent handler can reconstruct its state after yielding. Only a resumable
// handler may checkpoint and release its reservation to a child.
var errDependencyUnsupported = errors.New("fabric/sched: capability is not resumable; checkpointed dependency continuation unsupported")

// unauthorizedPayload is the Tier 1 denial's context in the journal row's
// payload_json: the worker the subject named, the worker_id the body claimed,
// the op, and the epoch the body claimed.
type unauthorizedPayload struct {
	SubjectWorker string `json:"subject_worker"`
	BodyWorker    string `json:"body_worker"`
	Op            string `json:"op"`
	Epoch         uint64 `json:"epoch"`
}

// checkWorker is the §9.4 identity check every fenced worker-originated op
// handler runs before its store call: the worker parsed out of the delivery
// subject must equal the worker_id the message body claims. A mismatch — or an
// unparseable subject, which no legitimate delivery has — denies the op,
// journals the denial under the message's task, and returns errUnauthorized;
// the fenced store statement is never reached.
//
// The journal row is written through store.AppendUnauthorized, the shared
// denial writer (a standalone transaction, so it works where no statement tx
// is in flight).
//
// Every worker→coordinator op goes through it except RENEW, whose epochs are
// per lease rather than per message and which does the same comparison inline,
// one journal row per lease it names.
func (c *Coordinator) checkWorker(op string, m bus.Msg, bodyWorker string, epoch uint64, id string) error {
	sw, ok := bus.TaskOpWorker(c.cell, op, m.Subject)
	if ok && bodyWorker != "" && sw == bodyWorker {
		return nil
	}
	if !ok {
		sw = ""
	}
	c.log.Error("fabric/sched: task-op identity mismatch; denied and journaled",
		"op", op, "subject", m.Subject, "subject_worker", sw,
		"body_worker", bodyWorker, "task", id)
	if err := c.journalUnauthorized(id, epoch, sw, bodyWorker, op); err != nil {
		// The denial stands even if the journal write fails; the row is the
		// record of the probe, not the gate on it.
		c.log.Error("fabric/sched: journaling the denial", "err", err)
	}
	return errUnauthorized
}

// journalUnauthorized is the one call site of store.AppendUnauthorized for the
// task-op lane: payload is the canonical JSON of the Tier 1 triple.
func (c *Coordinator) journalUnauthorized(id string, epoch uint64, sw, bodyWorker, op string) error {
	// Counted here rather than at the three call sites because this is where
	// they meet, and because the count has to include the denials whose
	// journal write fails below — the row is the record of the probe, not the
	// gate on it, and the same is true of the counter.
	c.metrics.unauth.add(op, 1)
	payload, err := store.CanonJSON(unauthorizedPayload{
		SubjectWorker: sw, BodyWorker: bodyWorker, Op: op, Epoch: epoch,
	})
	if err != nil {
		return err
	}
	return c.st.AppendUnauthorized(c.now(), id, epoch, payload)
}

// leaseHolder is the fence an unfenced op has to make explicit: the task named
// must exist and its lease must be held by exactly this {worker, epoch}. It is
// what the fenced UPDATE in Start/Progress/Complete does implicitly, hoisted
// out for RunRead, which reads and so has no UPDATE. It returns the row it
// checked, so the caller reads the task's state from the same look.
//
// A stale epoch under the right owner is the ordinary lost-lease race — the
// attempt was reaped and reassigned while its handler was still running — and
// answers LEASE_LOST like every other op. A different owner is not a race: it
// is one worker asking for another's ledger, so it is journaled UNAUTHORIZED
// under the task it reached for, the same row a forged subject would leave.
func (c *Coordinator) leaseHolder(op, id string, epoch uint64, worker string) (*store.Task, error) {
	t, err := c.st.Get(id)
	if err != nil {
		return nil, err
	}
	switch {
	case t.LeaseOwner == worker && t.LeaseEpoch == epoch && t.LeaseUntil.After(c.now()):
		return t, nil
	case t.LeaseOwner == worker && t.LeaseEpoch == epoch:
		return nil, store.ErrLeaseLost
	case t.LeaseOwner == worker:
		return nil, store.ErrLeaseLost
	}
	c.log.Error("fabric/sched: task read by a worker that does not hold it; denied and journaled",
		"op", op, "worker", worker, "lease_owner", t.LeaseOwner, "task", id)
	if err := c.journalUnauthorized(id, epoch, worker, worker, op); err != nil {
		c.log.Error("fabric/sched: journaling the denial", "err", err)
	}
	return nil, errUnauthorized
}

// serial runs fn on the cycle goroutine and returns its error.
func (c *Coordinator) serial(fn func() error) error {
	done := make(chan error, 1)
	select {
	case c.inbound <- func() { done <- fn() }:
	case <-c.stopped:
		return errStopped
	}
	// Cancellation can win after the closure was handed to the unbuffered
	// inbound channel but before the run loop invokes it. Waiting only on done
	// leaks this bus callback forever once run has exited.
	select {
	case err := <-done:
		return err
	case <-c.stopped:
		return errStopped
	}
}

// reply encodes the answer to a fenced statement: empty means it landed,
// anything else is a marshalled §4.2 error. An empty reply is unambiguous
// because every Error the coordinator sends carries a Code, and a message with
// a Code is never zero bytes on the wire.
func (c *Coordinator) reply(m bus.Msg, err error) {
	if m.Reply == nil {
		return
	}
	if err == nil {
		m.Reply(nil)
		return
	}
	b, merr := proto.Marshal(c.wireError(err))
	if merr != nil {
		c.log.Error("fabric/sched: marshal error reply", "err", merr)
		return
	}
	m.Reply(b)
}

// wireError translates the store's plain sentinels into §4.2's vocabulary.
func (c *Coordinator) wireError(err error) *fabricv0.Error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrLeaseLost):
		return &fabricv0.Error{Code: "LEASE_LOST", Message: err.Error()}
	case errors.Is(err, store.ErrNotFound):
		return &fabricv0.Error{Code: "NOT_FOUND", Message: err.Error()}
	case errors.Is(err, errUnauthorized):
		// §9.4's UNAUTHORIZED: a denial the server should have made. The code
		// is the thirteenth vocabulary member's neighbour, not a store
		// failure, and it is deliberately not retryable — retrying a forged
		// statement is retrying the probe.
		return &fabricv0.Error{Code: "UNAUTHORIZED", Message: err.Error()}
	case errors.Is(err, errDelegateSchema):
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}
	case errors.Is(err, errDependencyUnsupported):
		// A dependency-park refusal is a runtime continuation-state outcome,
		// not a capability-contract mismatch: it must not ride SCHEMA_MISMATCH,
		// which placement/evidence consumers read as a worker/capability
		// contract disagreement (FNDW3-01). DEPENDENCY_UNSUPPORTED is
		// non-retryable — re-parking the same handler refuses the same way.
		return &fabricv0.Error{Code: apierror.ErrDependencyUnsupported.Code, Message: err.Error()}
	case errors.Is(err, store.ErrDependencyNotFound):
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}
	case errors.Is(err, store.ErrDependencyConflict):
		return &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}
	}
	// A store failure the worker cannot classify. TIMEOUT because from the
	// worker's side "the coordinator did not answer usefully" is exactly that,
	// and it is retryable: the next renew or complete may well land.
	return &fabricv0.Error{Code: "TIMEOUT", Retryable: true, Message: "coordinator: " + err.Error()}
}

// onRunAppend is §17 row 5's journal write: the worker's fenced RunAppend op
// lands in the task's task_events ledger through store.AppendRunEvent, under
// the same {task_id, lease_epoch, worker_id} fence as Start/Complete. The
// agentd event vocabulary and per-run dedupe keys ride the open type column
// and opaque payload_json (NORTHSTAR.md single truth).
func (c *Coordinator) onRunAppend(m bus.Msg) error {
	var msg fabricv0.RunAppend
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		return err
	}
	if err := c.checkWorker("runappend", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		return err
	}
	return c.st.AppendRunEvent(c.now(), msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(),
		msg.GetType(), msg.GetPayload(), msg.GetDedupeKey())
}

// onBlock is §14's handler-level approval gate: the lease holder parks its own
// task. Same fence as Start/Progress/Complete — a stale worker parking a live
// attempt would take a running task out of the fleet on the authority of a
// lease it no longer holds.
func (c *Coordinator) onBlock(m bus.Msg) error {
	var msg fabricv0.Block
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		return err
	}
	if err := c.checkWorker("block", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		return err
	}
	if child, ok := store.ParseDependencyBlockReason(msg.GetReason()); ok {
		// The prefix is only a wire hint, not authority to suspend. Require a
		// durable binding and a currently eligible parent capability: this lane
		// is for handlers that explicitly opted into checkpointed delegation,
		// not an alternate spelling of human approval.
		if err := c.dependencyEligible(msg.GetTaskId(), child); err != nil {
			return err
		}
		err := c.st.SuspendDependency(c.now(), msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(), child)
		if err == nil {
			// A dependency submission can nudge a cycle before this Block lands.
			// Nudge again after the parent reservation is released so a max-running
			// one queue does not wait for the next periodic tick.
			c.Nudge()
		}
		return err
	}
	err := c.st.Block(c.now(), msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(), msg.GetReason())
	if err == nil {
		c.Nudge()
	}
	return err
}

// dependencyEligible proves that a dependency block came from a capability
// that declared delegation authority. The dependency table proves the child
// was created through DelegateBytes; the live parent advert proves the
// currently running handler still has that policy. Both are needed because a
// reason string alone is forgeable and a stale binding alone must not grant a
// newly registered handler a checkpointing escape hatch.
func (c *Coordinator) dependencyEligible(parentID, childID string) error {
	deps, err := c.st.DependenciesForChild(childID)
	if err != nil {
		return err
	}
	var dep *store.Dependency
	for i := range deps {
		if deps[i].ParentID == parentID {
			dep = &deps[i]
			break
		}
	}
	if dep == nil {
		return store.ErrDependencyNotFound
	}
	parent, err := c.st.Get(parentID)
	if err != nil {
		return err
	}
	capability, err := c.leasedCapability(parent)
	if err != nil {
		return err
	}
	// The typed continuation marker, not a capability name: the live advert
	// proves the currently running handler still declares itself resumable.
	if !capability.GetResumable() {
		return errDependencyUnsupported
	}
	if !delegatesTo(capability, dep.Capability) {
		return errUnauthorized
	}
	return nil
}

// onDelegate is the scoped child-task lane.  The sender first proves the
// transport identity, then the active parent lease and run claim.  The child
// derives all scheduling and schema fields from a currently advertised target
// capability; a handler supplies only the capability name, constraints,
// request, and a parent-scoped semantic key.
func (c *Coordinator) onDelegate(m bus.Msg) {
	var msg fabricv0.Delegate
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		c.replyDelegate(m, &fabricv0.DelegateReply{Error: c.wireError(fmt.Errorf("%w: %v", errDelegateSchema, err))})
		return
	}
	if err := c.checkWorker("delegate", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		c.replyDelegate(m, &fabricv0.DelegateReply{Error: c.wireError(err)})
		return
	}
	var reply fabricv0.DelegateReply
	err := c.serial(func() error {
		return c.delegate(&msg, &reply)
	})
	if err != nil {
		reply = fabricv0.DelegateReply{Error: c.wireError(err)}
	}
	c.replyDelegate(m, &reply)
}

func (c *Coordinator) delegate(msg *fabricv0.Delegate, reply *fabricv0.DelegateReply) error {
	if msg.GetCapability() == "" || msg.GetSemanticKey() == "" || len(msg.GetRequest()) > object.MaxInline {
		return errDelegateSchema
	}
	parent, err := c.leaseHolder("delegate", msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId())
	if err != nil {
		return err
	}
	if msg.GetRunToken() == "" || msg.GetRunToken() != parent.RunToken {
		c.log.Error("fabric/sched: delegate run token denied", "task", msg.GetTaskId(), "worker", msg.GetWorkerId())
		return errUnauthorized
	}
	// The parent capability is the caller's authority boundary. Check it before
	// looking up a durable child so a replay with a different capability cannot
	// turn the dependency index into an oracle for an otherwise unauthorized
	// worker. The child provider itself is consulted only on a cache miss below.
	parentCap, err := c.leasedCapability(parent)
	if err != nil {
		return err
	}
	if !delegatesTo(parentCap, msg.GetCapability()) {
		c.log.Error("fabric/sched: delegate capability denied", "task", parent.ID,
			"parent_capability", parent.Capability, "requested_capability", msg.GetCapability())
		return errUnauthorized
	}
	// Resolve the parent-scoped child binding before consulting live providers.
	// A completed child is a durable result and must remain readable during a
	// provider outage; retrying placement first would turn recovery into a
	// dependency on the very worker that may have just disappeared.
	digest, err := delegationDigest(msg.GetCapability(), msg.GetAttrs(), msg.GetRequest())
	if err != nil {
		return err
	}
	key := "delegate/" + parent.ID + "/" + msg.GetSemanticKey()
	if d, found, err := c.st.LookupDependency(parent.ID, msg.GetSemanticKey()); err != nil {
		return err
	} else if found {
		if d.Digest != digest || d.Capability != msg.GetCapability() {
			return &store.DependencyConflict{ParentID: parent.ID, Semantic: msg.GetSemanticKey(),
				ChildID: d.ChildID, Existing: d.Digest, Requested: digest}
		}
		child, err := c.st.Get(d.ChildID)
		if err != nil {
			return err
		}
		fillDelegatedTaskReply(reply, child)
		return nil
	}
	// A coordinator may have crashed after Submit committed but before the
	// dependency row. Recover that orphan by tasks' existing queue/idempotency
	// uniqueness, then bind it without requiring a live target advert.
	if child, err := c.st.LookupTaskByIdempotency(parent.Queue, key); err == nil {
		if got, derr := delegationDigest(child.Capability, child.Attrs, child.Request); derr != nil {
			return derr
		} else if got != digest {
			return &store.DependencyConflict{ParentID: parent.ID, Semantic: msg.GetSemanticKey(),
				ChildID: child.ID, Existing: got, Requested: digest}
		}
		shared, err := c.childSharedWithLiveParent(child.ID, parent.ID)
		if err != nil {
			return err
		}
		if _, err := c.st.BindDependency(c.now(), delegateBinding(parent, msg.GetSemanticKey(),
			child.ID, child.Capability, digest, child.Attrs, shared)); err != nil {
			return err
		}
		fillDelegatedTaskReply(reply, child)
		return nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}

	// No durable child exists: this is the only path that needs the target's
	// live provider contract. A replaying parent already returned above.
	target, err := c.delegatedCapability(msg.GetCapability(), msg.GetAttrs())
	if err != nil {
		return err
	}

	// The parent id is generated by the store and contains no slash; that makes
	// this key an unambiguous parent+semantic-key namespace while retaining the
	// human-chosen suffix in the ledger.  Store.Submit's unique index is the
	// concurrency-safe dedupe mechanism.
	attempts := int64(3)
	if !target.GetIdempotent() {
		attempts = 1
	}
	id, existing, err := c.st.Submit(c.now(), store.Submission{
		Queue: parent.Queue, Capability: target.GetName(), Scope: parent.Scope,
		Attrs: cloneAttrs(msg.GetAttrs()), Requires: target.GetRequires().GetUnits(),
		RequestFP: target.GetRequestFp(), RequestType: target.GetRequestType(),
		ReplyFP: target.GetReplyFp(), ReplyType: target.GetReplyType(),
		ContractFP: capcontract.Fingerprint(target), CapabilityTimeoutMS: target.GetTimeoutMs(),
		Request: msg.GetRequest(), IdempotencyKey: key, Idempotent: target.GetIdempotent(),
		EstCostMicro: target.GetCost().GetPerCallMicro(), MaxAttempts: attempts,
		CoordEpoch: c.epoch, Parent: c.cell + "/" + parent.ID,
		SubmitterPrincipal: parent.Principal,
	})
	if err != nil {
		return err
	}
	if !existing {
		c.Nudge()
	}
	child, err := c.st.Get(id)
	if err != nil {
		return err
	}
	shared, err := c.childSharedWithLiveParent(child.ID, parent.ID)
	if err != nil {
		return err
	}
	if _, err := c.st.BindDependency(c.now(), delegateBinding(parent, msg.GetSemanticKey(),
		child.ID, child.Capability, digest, child.Attrs, shared)); err != nil {
		return err
	}
	fillDelegatedTaskReply(reply, child)
	return nil
}

// delegationDigest is the immutable input identity for a parent semantic key.
// encoding/json sorts map keys, and the request is represented as bytes (rather
// than interpreted JSON) so schema ownership remains with the child provider.
func delegationDigest(capability string, attrs map[string]string, request []byte) (string, error) {
	if attrs == nil {
		attrs = map[string]string{}
	}
	b, err := json.Marshal(struct {
		Capability string            `json:"capability"`
		Attrs      map[string]string `json:"attrs"`
		Request    []byte            `json:"request"`
	}{capability, attrs, request})
	if err != nil {
		return "", err
	}
	d := sha256.Sum256(b)
	return fmt.Sprintf("%x", d[:]), nil
}

func canonicalAttrs(attrs map[string]string) string {
	if attrs == nil {
		attrs = map[string]string{}
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// delegateBinding builds the durable parent→child binding for a delegated
// child with the §5 ownership semantics derived from the parent task's
// cancellation policy. An 'owned_descendants' parent owns the children it
// creates and records cancel_when_unreferenced, so a user cancel of the parent
// cascades to an unreferenced child; a 'detach' parent records leave_running
// and its cancel never touches the child (the pre-ownership behaviour). shared
// records that another live parent already binds the same durable child
// (FNDW4-03), so this binding is 'shared' — ownership then reflects reality
// and the cascade's shared belt applies. The binding is immutable, so the
// decision is frozen at creation and replayed identically after a crash.
func delegateBinding(parent *store.Task, semantic, childID, capability, digest string, attrs map[string]string, shared bool) store.Dependency {
	d := store.Dependency{ParentID: parent.ID, Semantic: semantic, ChildID: childID,
		Capability: capability, Digest: digest, AttrsJSON: canonicalAttrs(attrs),
		Ownership: store.BindingOwnershipOwned, CancelPolicy: store.BindingLeaveRunning}
	if shared {
		d.Ownership = store.BindingOwnershipShared
	}
	if parent.CancellationPolicy == store.TaskPolicyOwnedDescendants {
		d.CancelPolicy = store.BindingCancelWhenUnreferenced
	}
	return d
}

// childSharedWithLiveParent reports whether another LIVE parent already binds
// childID. delegate() records the new binding's ownership as 'shared' in that
// case. Today delegate() only ever mints a child under one parent, so this is
// the seam the deferred shared-child producer feeds; the moment two parents
// durably bind one child, the second binding carries the true ownership and
// the cascade's belt-and-braces ('shared' + live co-parent) never cancels the
// child under the first parent's cancel.
func (c *Coordinator) childSharedWithLiveParent(childID, parentID string) (bool, error) {
	deps, err := c.st.DependenciesForChild(childID)
	if err != nil {
		return false, err
	}
	for _, d := range deps {
		if d.ParentID == parentID {
			continue
		}
		other, err := c.st.Get(d.ParentID)
		if err != nil {
			return false, err
		}
		switch other.State {
		case "pending", "eligible", "leased", "running", "blocked":
			return true, nil
		}
	}
	return false, nil
}

// leasedCapability finds the exact advertised parent instance which the task
// lease is running.  taskCapabilityMatches keeps a current advert from
// silently widening a parent's delegation policy after it was submitted.
func (c *Coordinator) leasedCapability(parent *store.Task) (*fabricv0.Capability, error) {
	workers, err := c.st.Workers()
	if err != nil {
		return nil, err
	}
	for _, w := range workers {
		if w.ID != parent.LeaseOwner || w.Draining || c.now().Sub(w.LastHeartbeat) > WorkerDeadAfter {
			continue
		}
		for _, cap := range w.Advert.GetCaps() {
			if cap.GetName() == parent.Capability && AttrsMatch(cap.GetAttrs(), parent.Attrs) && taskCapabilityMatches(parent, cap) {
				return cap, nil
			}
		}
	}
	return nil, errUnauthorized
}

// delegatedCapability resolves the child contract across live providers.  A
// child must freeze one coherent contract just like Submit; otherwise a model
// attr could admit under one provider's schema and later be assigned to
// another's incompatible implementation.
func (c *Coordinator) delegatedCapability(name string, attrs map[string]string) (*fabricv0.Capability, error) {
	workers, err := c.st.Workers()
	if err != nil {
		return nil, err
	}
	var found *fabricv0.Capability
	for _, w := range workers {
		if w.Draining || c.now().Sub(w.LastHeartbeat) > WorkerDeadAfter {
			continue
		}
		cap := CapOf(w.Advert, name, attrs, nil)
		if cap == nil {
			continue
		}
		if found == nil {
			found = cap
			continue
		}
		if !capcontract.Equal(found, cap) {
			return nil, fmt.Errorf("%w: providers of %s disagree about the capability contract", errDelegateSchema, name)
		}
	}
	if found == nil {
		return nil, fmt.Errorf("fabric/sched: no worker provides delegated capability %s with attrs %v", name, attrs)
	}
	return found, nil
}

func delegatesTo(cap *fabricv0.Capability, name string) bool {
	for _, allowed := range cap.GetDelegates() {
		if allowed == name {
			return true
		}
	}
	return false
}

func cloneAttrs(attrs map[string]string) map[string]string {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]string, len(attrs))
	for k, v := range attrs {
		out[k] = v
	}
	return out
}

func fillDelegatedTaskReply(reply *fabricv0.DelegateReply, t *store.Task) {
	reply.ChildTaskId = t.ID
	switch t.State {
	case "succeeded":
		reply.Done, reply.Result, reply.ResultRef = true, t.Result, t.ResultRef
	case "failed", "cancelled":
		reply.Done = true
		if t.Error != nil {
			reply.Error = t.Error
		} else {
			reply.Error = &fabricv0.Error{Code: "TIMEOUT", Message: "delegated task " + t.State}
		}
	}
}

func (c *Coordinator) replyDelegate(m bus.Msg, reply *fabricv0.DelegateReply) {
	if m.Reply == nil {
		return
	}
	b, err := proto.Marshal(reply)
	if err != nil {
		c.log.Error("fabric/sched: marshal delegate reply", "err", err)
		return
	}
	m.Reply(b)
}

func (c *Coordinator) onStart(m bus.Msg) error {
	var msg fabricv0.Start
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		return err
	}
	if err := c.checkWorker("start", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		return err
	}
	// On-node session gate (journey-7A): the job may start only after its whole
	// declared I/O binding set holds fenced leases — partial activation never
	// happens. A refused Start leaves the job leased and unstarted; teardown
	// releases every hold that was taken.
	if sess, ok := c.sessionFor(msg.GetTaskId()); ok {
		if err := c.verifyBindingsHeld(c.now(), sess.manifest); err != nil {
			// Best-effort journal of the refusal (the job still holds its
			// lease, so the fenced append lands).
			if job, gerr := c.st.Get(msg.GetTaskId()); gerr == nil && job.LeaseOwner == msg.GetWorkerId() {
				payload, perr := store.CanonJSON(map[string]string{
					"session_id": sess.manifest.SessionID, "reason": err.Error(),
				})
				if perr == nil {
					_ = c.st.AppendRunEvent(c.now(), msg.GetTaskId(), job.LeaseEpoch, job.LeaseOwner,
						OnNodeRejectedEvent, payload, onNodeDedupePrefix+"reject:"+sess.manifest.SessionID)
				}
			}
			return err
		}
	}
	return c.st.Start(c.now(), msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId())
}

// onRenew is §5.3's per-worker RENEW: one message covering every lease the
// worker holds, one BEGIN IMMEDIATE, one RenewAck naming the leases whose
// fenced UPDATE hit 0 rows.
//
// A failure answers nothing at all, which is the one thing RenewAck cannot say.
// Its only field is `lost`, so an empty ack means "every lease you named was
// extended" — and the worker acts on it, pushing each attempt's local deadline
// forward by a full TTL. store.Renew runs the whole batch in one BEGIN
// IMMEDIATE and returns on the first error, so on that path not one row's
// lease_until moved: the reaper expires the leases and re-places the tasks
// while the worker's own expiry guard, the last one no fenced UPDATE can undo
// (Invariant XII), has been switched off by this reply. Silence lands in the
// worker's transport-failure branch instead, which is the semantics it already
// documents: nothing is aborted and nothing is extended, so the granted
// lease_until still expires on schedule. The reaper is the backstop either way.
// onRunRead answers §17 row 5's journal read: a task's task_events rows after
// a seq, as JSON, with the task's coordination state alongside. Serialized
// like every store op; the reply is a dedicated message because rows are data,
// not "it landed" (the RenewAck precedent).
//
// A read moves nothing, but a journal holds block reasons, tool arguments and
// the run's whole transcript, so it is authorized like the ops that do move
// something: the same {task_id, lease_epoch, worker_id} triple, and a worker
// reads only the task it currently holds. Two checks, because the mutating ops
// get the second one for free from their fenced statement and this one has no
// statement to get it from — checkWorker proves the sender is the worker it
// claims to be (§9.4 Tier 1), and leaseHolder proves that worker is this
// task's lease holder. Without the second, any enrolled worker could read
// every task in the cell over its own legitimate lane.
func (c *Coordinator) onRunRead(m bus.Msg) {
	var msg fabricv0.RunRead
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		c.log.Error("fabric/sched: runread decode", "err", err)
		return
	}
	var reply fabricv0.RunReadReply
	err := c.checkWorker("runread", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId())
	if err == nil {
		err = c.serial(func() error {
			t, err := c.leaseHolder("runread", msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId())
			if err != nil {
				return err
			}
			// Bound both dimensions of a journal response. The row limit is part
			// of the wire contract; the byte limit also protects us from a small
			// number of near-maximum payloads (and leaves headroom for JSON
			// escaping plus protobuf framing).
			limit := int(msg.GetLimit())
			if limit <= 0 || limit > store.DefaultEventPageLimit {
				limit = store.DefaultEventPageLimit
			}
			page, err := c.st.EventsPage(msg.GetTaskId(), msg.GetAfterSeq(), limit, 512<<10)
			if err != nil {
				return err
			}
			rows := make([]map[string]any, 0, len(page.Events))
			for _, e := range page.Events {
				rows = append(rows, map[string]any{
					"seq": e.Seq, "ts_ms": e.At.UnixMilli(), "type": e.Type,
					"payload": e.Payload, "key": e.DedupeKey,
				})
			}
			b, err := json.Marshal(rows)
			if err != nil {
				return err
			}
			reply.EventsJson = string(b)
			reply.TaskState, reply.BlockReason = t.State, t.BlockReason
			reply.NextSeq = page.NextSeq
			if len(page.Events) == 0 {
				reply.NextSeq = msg.GetAfterSeq()
			}
			reply.HasMore = page.More
			return nil
		})
	}
	if err != nil {
		b, merr := protojson.Marshal(c.wireError(err))
		if merr != nil {
			c.log.Error("fabric/sched: runread marshal error", "err", merr)
			return
		}
		reply.Error = string(b)
	}
	c.replyRunRead(m, &reply)
}

// replyRunRead is replyAck's twin for RunReadReply: the answer is data.
func (c *Coordinator) replyRunRead(m bus.Msg, reply *fabricv0.RunReadReply) {
	if m.Reply == nil {
		return
	}
	b, err := proto.Marshal(reply)
	if err != nil {
		c.log.Error("fabric/sched: marshal runread reply", "err", err)
		return
	}
	m.Reply(b)
}

func (c *Coordinator) onRenew(m bus.Msg) {
	var msg fabricv0.Renew
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		c.log.Error("fabric/sched: renew decode", "err", err)
		return
	}
	if len(msg.GetLeases()) > protocol.MaxRenewLeases {
		c.log.Error("fabric/sched: renew batch exceeds protocol bound",
			"worker", msg.GetWorkerId(), "leases", len(msg.GetLeases()), "max", protocol.MaxRenewLeases)
		return
	}
	seen := make(map[string]struct{}, len(msg.GetLeases()))
	for _, lease := range msg.GetLeases() {
		if lease.GetTaskId() == "" {
			c.log.Error("fabric/sched: renew contains an empty task id", "worker", msg.GetWorkerId())
			return
		}
		if _, duplicate := seen[lease.GetTaskId()]; duplicate {
			c.log.Error("fabric/sched: renew contains a duplicate task id",
				"worker", msg.GetWorkerId(), "task", lease.GetTaskId())
			return
		}
		seen[lease.GetTaskId()] = struct{}{}
	}
	// RENEW carries no task-level epoch of its own (its epochs are per lease),
	// so a denied renew journals one UNAUTHORIZED row per lease the message
	// names, under that lease's task and epoch. RenewAck has no error field;
	// a denied renew answers nothing, which the worker's transport-failure
	// branch treats as "nothing was extended" — the correct semantics for a
	// statement that must not be honoured.
	if sw, ok := bus.TaskOpWorker(c.cell, "renew", m.Subject); !ok || msg.GetWorkerId() == "" || sw != msg.GetWorkerId() {
		if !ok {
			sw = ""
		}
		c.log.Error("fabric/sched: renew identity mismatch; denied and journaled",
			"subject", m.Subject, "subject_worker", sw, "body_worker", msg.GetWorkerId())
		// One bounded audit record is enough for one denied message. Writing one
		// transaction per attacker-supplied LeaseRef lets a single packet
		// monopolize the writer; the first existing task provides the audit home.
		if len(msg.GetLeases()) > 0 {
			l := msg.GetLeases()[0]
			if err := c.journalUnauthorized(l.GetTaskId(), l.GetEpoch(), sw, msg.GetWorkerId(), "renew"); err != nil && !errors.Is(err, store.ErrNotFound) {
				c.log.Error("fabric/sched: journaling the denial", "err", err)
			}
		}
		return
	}
	var lost []string
	err := c.serial(func() error {
		leases := make([]store.LeaseRef, 0, len(msg.GetLeases()))
		for _, l := range msg.GetLeases() {
			leases = append(leases, store.LeaseRef{TaskID: l.GetTaskId(), Epoch: l.GetEpoch()})
		}
		now := c.now()
		var err error
		lost, err = c.st.Renew(now, msg.GetWorkerId(), leases, now.Add(LeaseTTL))
		return err
	})
	if err != nil {
		c.log.Error("fabric/sched: renew", "worker", msg.GetWorkerId(), "err", err)
		return
	}
	c.replyAck(m, lost)
}

func (c *Coordinator) replyAck(m bus.Msg, lost []string) {
	if m.Reply == nil {
		return
	}
	b, err := proto.Marshal(&fabricv0.RenewAck{Lost: lost})
	if err != nil {
		c.log.Error("fabric/sched: marshal renew ack", "err", err)
		return
	}
	m.Reply(b)
}

func (c *Coordinator) onProgress(m bus.Msg) error {
	var msg fabricv0.Progress
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		return err
	}
	if err := c.checkWorker("progress", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		return err
	}
	payload, err := store.CanonJSON(&msg)
	if err != nil {
		return err
	}
	return c.st.Progress(c.now(), msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(), payload)
}

// onComplete is the fenced terminal write. A worker reporting a retryable
// failure sends the error, not the decision: whether there is an attempt left
// is the coordinator's to know, because only it has max_attempts.
func (c *Coordinator) onComplete(m bus.Msg) error {
	var msg fabricv0.Complete
	if err := proto.Unmarshal(m.Data, &msg); err != nil {
		return err
	}
	if err := c.checkWorker("complete", m, msg.GetWorkerId(), msg.GetEpoch(), msg.GetTaskId()); err != nil {
		return err
	}
	now := c.now()
	// A Complete has to say what happened. Without this the success branch
	// below treats "no outcome at all" as a zero-byte result and writes
	// state='succeeded', result=NULL — a caller's Await gets an empty message
	// for work whose answer was never reported, which is worse than a failure
	// because nothing looks wrong (Invariant VIII: a remote failure is visible).
	if msg.Outcome == nil {
		return fmt.Errorf("fabric/sched: complete for %s at epoch %d carries no outcome",
			msg.GetTaskId(), msg.GetEpoch())
	}
	if werr := msg.GetError(); werr != nil {
		// A worker reporting LEASE_LOST is reporting that it has nothing to
		// report: it dropped the attempt because its own lease_until passed
		// (worker.go's holds check), which the coordinator's clock has not
		// reached yet. Writing that as the attempt's failure spends an attempt
		// on a fence the coordinator still considers valid, and — because the
		// worker sends it without Retryable — finalizes an idempotent task that
		// §5.3 says must go back to pending. Leave the row alone and let the
		// reaper apply the three-way rule when the coordinator's own clock
		// agrees the lease is gone. The sentinel still answers the worker with
		// code LEASE_LOST, which is the truth from its side.
		if werr.GetCode() == "LEASE_LOST" {
			c.log.Warn("fabric/sched: worker dropped an attempt whose lease it no longer holds",
				"task", msg.GetTaskId(), "epoch", msg.GetEpoch(), "worker", msg.GetWorkerId())
			return store.ErrLeaseLost
		}
		t, err := c.st.Get(msg.GetTaskId())
		if err != nil {
			return err
		}
		if err := c.st.Fail(now, msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(), werr,
			werr.GetRetryable(), store.Backoff(t.Attempt)); err != nil {
			return err
		}
		c.completed(msg.GetWorkerId())
		if child, err := c.st.Get(msg.GetTaskId()); err != nil {
			return err
		} else if child.State == "failed" {
			if _, err := c.st.WakeDependencies(now, child.ID); err != nil {
				return err
			}
			c.Nudge()
		}
		// After the fence, never before it. A Complete that failed the fence is
		// the late answer of an attempt the reaper already took away — which is
		// the flap itself, not evidence against it — and clearing on one lets a
		// node absolve itself of every expiry simply by finishing afterwards.
		c.metrics.completed.add(outcomeFailed, 1)
		return nil
	}
	if len(msg.GetResult()) > object.MaxInline {
		return fmt.Errorf("fabric/sched: complete for %s carries %d inline result bytes (max %d)",
			msg.GetTaskId(), len(msg.GetResult()), object.MaxInline)
	}
	if ref := msg.GetResultRef(); ref != "" && !object.Valid(ref) {
		return fmt.Errorf("fabric/sched: complete for %s carries invalid result_ref %q", msg.GetTaskId(), ref)
	}
	t, err := c.st.Get(msg.GetTaskId())
	if err != nil {
		return err
	}
	if len(t.ReplyFP) > 0 && (!bytes.Equal(msg.GetSchemaFp(), t.ReplyFP) || msg.GetTypeName() != t.ReplyType) {
		return fmt.Errorf("fabric/sched: complete for %s carries reply %s (%x), want %s (%x)",
			msg.GetTaskId(), msg.GetTypeName(), msg.GetSchemaFp(), t.ReplyType, t.ReplyFP)
	}
	if msg.CostMicro != nil && msg.GetCostMicro() < 0 {
		return fmt.Errorf("fabric/sched: complete for %s reports negative cost %d", msg.GetTaskId(), msg.GetCostMicro())
	}
	// CostMicro is read as a pointer, not through GetCostMicro: explicit
	// presence (§8.5) is the whole point of the field, and an adapter that
	// reported nothing must leave the queue's spend at the estimate rather
	// than correct it to zero.
	if err := c.st.Commit(now, msg.GetTaskId(), msg.GetEpoch(), msg.GetWorkerId(),
		msg.GetResult(), msg.GetResultRef(), msg.CostMicro); err != nil {
		return err
	}
	c.completed(msg.GetWorkerId())
	if _, err := c.st.WakeDependencies(now, msg.GetTaskId()); err != nil {
		return err
	}
	c.Nudge()
	c.metrics.completed.add(outcomeSucceeded, 1)
	return nil
}
