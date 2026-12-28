// Package cell is BLUEPRINT §13: a named single-writer with a mailbox and an
// epoch-fenced lease in FABRIC_CELLS.
//
// The lease is the whole point. `viznode-fleet-smoke.timer` stealing controller
// leases from fleethub every 30 minutes (§13) is what happens without one: two
// controllers on one resource, both convinced they hold it. Here the CAS in
// bus.KV decides, and the epoch it hands out rides on every reply, so a holder
// that was paused past its lease cannot have its answer mistaken for the
// current holder's.
//
// §13.1's coordinator lease is the same mechanism on the key `coord.<cell>`:
// Claim and Renew below are what fabricd uses, with the epoch it gets becoming
// the coord_epoch on every Assign.
package cell

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/oklog/ulid/v2"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/apierror"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// LeaseTTL and RenewEvery are §16's lease numbers: a cell lease and a task
// lease answer the same question ("is the holder still there?"), so they are
// the same two numbers, renewing at a third of the lease so two round trips
// can fail without losing it.
//
// Written out rather than aliased to sched.LeaseTTL / worker.RenewEvery, which
// is what they were: that made every Cell host link sched -> store ->
// modernc.org/sqlite for two durations, so a Pi running §13's fleet controller
// carried a SQLite engine it never opens and registered its driver at init.
// TestCellAndTaskLeasesAgree is the compile-time assert that keeps the four
// numbers in step; it lives in the test binary, where the import costs nothing.
const (
	LeaseTTL   = 30 * time.Second
	RenewEvery = 10 * time.Second
)

// releaseTimeout keeps best-effort lease hand-back from turning shutdown into
// an unbounded wait when the KV transport is unreachable. It is a variable so
// the timeout path can be tested without sleeping for seconds.
var releaseTimeout = 5 * time.Second

// ErrHeld says someone else holds the lease and it has not expired.
//
// It is not a §4.2 code because it never crosses the wire: §13 rule 1 says
// losers watch the key and retry, which is a local control-flow answer, not a
// failure to report to a caller.
var ErrHeld = errors.New("fabric/cell: lease held by another owner")

// Lease is a held cell lease. Its Epoch is monotonic across holders: every
// takeover writes prev+1, which is what makes a stale holder detectable rather
// than merely late.
type Lease struct {
	kv    bus.KV
	key   string
	owner string
	ttl   time.Duration
	now   func() time.Time

	mu sync.Mutex
	// renewMu serializes every CAS renewal, including the public Renew method
	// and the Cell's automatic loop. Without it two callers can both read the
	// same revision, one can advance the key, and the other's conflict path can
	// race the follow-up read/adopt with a third renewal and incorrectly report
	// LEASE_LOST (or overwrite a newer until value).
	renewMu  sync.Mutex
	epoch    uint64
	rev      uint64
	until    time.Time
	released bool
}

// Claim takes the lease at key, or reports ErrHeld.
//
// An expired lease is taken over by CAS on the revision that was read, not by a
// blind write: two challengers noticing the same expiry at the same moment both
// pass the `until` check, and only the revision decides which of them actually
// takes it. That is the difference between one new holder and two.
func Claim(ctx context.Context, kv bus.KV, key, owner string, ttl time.Duration, now func() time.Time) (*Lease, error) {
	l := &Lease{kv: kv, key: key, owner: owner, ttl: ttl, now: now}
	e, err := kv.Get(ctx, key)
	if errors.Is(err, bus.ErrKeyNotFound) {
		val, until := l.encode(1)
		rev, err := kv.Create(ctx, key, val)
		if errors.Is(err, bus.ErrConflict) {
			return nil, ErrHeld
		}
		if err != nil {
			return nil, err
		}
		l.epoch, l.rev, l.until = 1, rev, until
		return l, nil
	}
	if errors.Is(err, bus.ErrKeyDeleted) {
		// Fail closed, but say how to get out. A tombstoned key had an epoch
		// that is now unreadable, and creating epoch 1 over it would hand a
		// fenced worker a number it has already refused (Invariant XV) — so
		// every fabricd start on this bucket fails from here on, and the only
		// exit is an operator writing the record back. Naming the command is
		// the difference between a fail-closed design and a wedge.
		return nil, fmt.Errorf("fabric/cell: %s: restore it above every epoch a worker has seen "+
			`(nats kv put FABRIC_CELLS %s '{"owner":"","epoch":<n>,"until":"1970-01-01T00:00:00Z"}'): %w`,
			key, key, err)
	}
	if err != nil {
		return nil, err
	}
	var cur bus.CellRecord
	if err := json.Unmarshal(e.Value, &cur); err != nil {
		return nil, err
	}
	// A holder that is still inside its lease keeps it — including this same
	// owner after a restart. Letting an owner reclaim its own key early would
	// hand the epoch back to a process whose predecessor's in-flight replies
	// are still on the wire carrying the identical number.
	//
	// ponytail: `until` was written by the previous holder's wall clock and is
	// judged here against the challenger's, so the two hosts have to agree on
	// the time to within much less than the TTL — on a Tailscale fleet whose
	// nodes run NTP that is milliseconds against 30 s. A challenger whose clock
	// is a minute fast would take a live holder's lease (the CAS still keeps it
	// to *one* new holder, and the old one learns on its next renew). Closing
	// that needs the entry's server-assigned write time — jetstream's
	// KeyValueEntry.Created() — which means a Created field on bus.Entry and a
	// server clock inproc does not have. Add it when a node outside NTP's reach
	// joins, or when §13.1's standby runs somewhere the desk clock is not.
	if now().Before(cur.Until) {
		return nil, ErrHeld
	}
	val, until := l.encode(cur.Epoch + 1)
	rev, err := kv.Update(ctx, key, val, e.Revision)
	if errors.Is(err, bus.ErrConflict) {
		return nil, ErrHeld
	}
	if err != nil {
		return nil, err
	}
	l.epoch, l.rev, l.until = cur.Epoch+1, rev, until
	return l, nil
}

func (l *Lease) encode(epoch uint64) ([]byte, time.Time) {
	until := l.now().Add(l.ttl)
	b, _ := json.Marshal(bus.CellRecord{Owner: l.owner, Epoch: epoch, Until: until})
	return b, until
}

func (l *Lease) Epoch() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

// Until is when this lease stops being valid unless it is renewed. A holder
// reads it to answer the question nobody else can answer for it: §13's mailbox
// has no queue group, so a holder that has slept past its own expiry while a
// successor took over would otherwise keep handling messages beside it.
func (l *Lease) Until() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.until
}

// Renew extends the lease against the revision this holder last wrote.
//
// A conflict is not by itself LEASE_LOST. The key is read back before that is
// concluded, because "my revision is stale" has two causes and only one of them
// is a takeover: a JetStream Update is a publish with an expected last
// sequence, so a lost ack (reconnect, slow server) leaves the write *stored*
// while the client sees an error. Reporting LEASE_LOST there would tear down a
// fabricd that still legitimately owns coord.home, and — because the stale
// revision never heals — it would do so on every renew from then on. If the
// record still names this owner and epoch, the lease is ours: adopt the
// revision the server actually has and write once more. Only an owner or epoch
// that has moved is a takeover.
func (l *Lease) Renew(ctx context.Context) error {
	l.renewMu.Lock()
	defer l.renewMu.Unlock()
	l.mu.Lock()
	released := l.released
	expired := !l.now().Before(l.until)
	if expired {
		// Once this handle observes a lapse it is terminal. Continuing at the
		// same epoch would resurrect a fencing token whose authority had a gap;
		// the owner must Claim again and receive the next epoch.
		l.released = true
	}
	l.mu.Unlock()
	if released || expired {
		return l.lost()
	}
	if err := l.update(ctx); !errors.Is(err, bus.ErrConflict) {
		return err
	}
	e, err := l.kv.Get(ctx, l.key)
	switch {
	case errors.Is(err, bus.ErrKeyNotFound), errors.Is(err, bus.ErrKeyDeleted):
		return l.lost() // the record this lease rests on is gone; there is nothing to hold
	case err != nil:
		// "I could not read the key" is not "somebody took the key", and the
		// two arrive together: the conflict above is most often a lost ack on
		// a reconnect, and a bus that just dropped an ack is the one most
		// likely to fail the follow-up Get. Reporting LEASE_LOST here spends
		// §16's whole timing margin on the first failed round trip — fabricd
		// exits on the code, and Fatal below is written to spend that margin
		// instead. Unwrapped and uncoded so it falls through to the retry.
		return fmt.Errorf("fabric/cell: reading %s after a conflict: %w", l.key, err)
	}
	var cur bus.CellRecord
	if err := json.Unmarshal(e.Value, &cur); err != nil {
		return err
	}
	l.mu.Lock()
	mine := cur.Owner == l.owner && cur.Epoch == l.epoch
	if mine {
		l.rev = e.Revision
	}
	l.mu.Unlock()
	if !mine {
		return l.lost()
	}
	if err := l.update(ctx); errors.Is(err, bus.ErrConflict) {
		return l.lost()
	} else if err != nil {
		return err
	}
	return nil
}

// Fatal decides whether a failed renewal ends this holder. A takeover does,
// immediately: somebody else holds the key and every reply this holder sends
// carries a superseded epoch. A transient failure does not, until the lease it
// still holds has actually run out — which is the only reason §16 renews at a
// third of the TTL. Both the renew loop here and fabricd's leadership loop ask
// this one question, so they answer it the same way (Rule 7).
func Fatal(err error, until, now time.Time) bool {
	return errors.Is(err, apierror.ErrLeaseLost) || !now.Before(until)
}

func (l *Lease) lost() error {
	return &apierror.Error{Code: "LEASE_LOST", Message: "fabric/cell: " + l.key + " was taken over"}
}

// update is one CAS write of the current epoch at the revision this holder
// believes it has.
func (l *Lease) update(ctx context.Context) error {
	l.mu.Lock()
	epoch, rev, released := l.epoch, l.rev, l.released
	l.mu.Unlock()
	if released {
		return l.lost()
	}
	val, until := l.encode(epoch)
	next, err := l.kv.Update(ctx, l.key, val, rev)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.rev, l.until = next, until
	l.mu.Unlock()
	return nil
}

// Release expires this holder's own key so the next claimant does not have to
// wait the lease out. FABRIC_CELLS has no TTL by design (§21), so a holder that
// simply exits leaves a record with a live `until` that refuses every challenger
// for a full TTL — including its own restart, which is a different owner and is
// therefore refused with ErrHeld. That turns an ordinary redeploy of the
// coordinator into a 30 s outage in which every supervised restart exits 1.
//
// Best effort, and monotonic: the epoch is written back unchanged, so the next
// Claim still reads it and writes prev+1. A lost CAS means somebody already took
// the key, which is the outcome this call was asking for anyway.
func (l *Lease) Release(ctx context.Context) error {
	l.renewMu.Lock()
	defer l.renewMu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return nil
	}
	epoch, rev := l.epoch, l.rev
	l.mu.Unlock()
	until := l.now().Add(-time.Second)
	past, err := json.Marshal(bus.CellRecord{Owner: l.owner, Epoch: epoch, Until: until})
	if err != nil {
		return err
	}
	next, err := l.kv.Update(ctx, l.key, past, rev)
	if err != nil && !errors.Is(err, bus.ErrConflict) {
		return err
	}
	// Release is a terminal operation for this Lease object. On a successful
	// write retain the revision and expired timestamp locally; on conflict the
	// record has already moved, which is terminal just the same. In either case
	// a later Renew must not read back our expired record and resurrect it.
	l.mu.Lock()
	l.released = true
	l.until = until
	if err == nil {
		l.rev = next
	}
	l.mu.Unlock()
	return nil
}

// Handler runs one message. Only one runs at a time (§13's single writer), so
// the state it closes over needs no lock of its own. A handler must not call
// its own Cell.Close synchronously: Close is a quiescence barrier and therefore
// waits for that handler. Signal the owning goroutine (or start Close in a new
// goroutine) when a handler decides the cell should stop.
type Handler func(ctx context.Context, req *fabricv0.Envelope) ([]byte, error)

type Config struct {
	Bus   bus.Bus
	KV    bus.KV
	Cell  string // §9.2 cell, "home"
	Name  string // cell name; the mailbox is fabric.<cell>.cell.<name>
	Owner string // worker_id or node name of the holder
	TTL   time.Duration
	// Interval drives renewal; anything <= 0 means RenewEvery.
	Interval time.Duration
	Now      func() time.Time
	Log      *slog.Logger
}

// Cell is a spawned mailbox: the lease, the subscription, and the renew loop.
type Cell struct {
	cfg          Config
	l            *Lease
	sub          bus.Sub
	h            Handler
	log          *slog.Logger
	stopHandlers context.CancelFunc
	stopRenew    context.CancelFunc
	done         chan struct{}
	loopDone     chan struct{}

	// err is why the renew loop stopped, read through Err after Done closes.
	errMu    sync.Mutex
	err      error
	closeErr error

	// ctx is what every handler runs under. It is cancelled when the lease is
	// lost and when the Cell is closed, for the reason §13 gives for having an
	// epoch at all: a controller that was paused past its lease must not still
	// be issuing scene.present after a new controller took over. Fencing the
	// reply only catches the answer — the handler's own writes to the device
	// keep going unless something stops them.
	hctx context.Context

	// life gates callback admission against shutdown. Add happens while life is
	// held and shutdown sets closing while holding the same lock, so Wait can
	// never race a late Add selected by the transport before Unsubscribe.
	life      sync.Mutex
	closing   bool
	callbacks sync.WaitGroup
	quiesce   sync.Once
	finish    sync.Once

	// write serialises handler calls. It is what "single writer" means in one
	// process: NATS delivers on its own goroutines, so without it two messages
	// to one cell would race on the state the handler owns.
	write sync.Mutex
}

// Spawn claims the lease and starts serving the mailbox (§13 rule 1). It
// returns ErrHeld if another holder is live; the caller retries when the key
// expires.
//
// ponytail: no snapshot/restore (§13 rule 3). State lives in the handler's
// closure and a takeover starts from whatever the new holder was constructed
// with. Snapshots need a place to put them — the object store is right there —
// and a cadence, and neither the coordinator lease nor phase 2's tests have
// state to lose. Add both when a Cell holds something a restart must not drop.
func Spawn(ctx context.Context, cfg Config, h Handler) (*Cell, error) {
	if cfg.Bus == nil || cfg.KV == nil {
		return nil, errors.New("fabric/cell: Bus and KV are required")
	}
	if h == nil {
		return nil, errors.New("fabric/cell: nil Handler")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.TTL == 0 {
		cfg.TTL = LeaseTTL
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = RenewEvery
	}
	for _, token := range []struct{ what, value string }{
		{"cell", cfg.Cell}, {"cell name", cfg.Name}, {"cell owner", cfg.Owner},
	} {
		if err := bus.CheckToken(token.what, token.value); err != nil {
			return nil, fmt.Errorf("fabric/cell: %w", err)
		}
	}
	// coord.<cell> is §13.1's reserved name: it is the key fabricd holds its
	// leadership on, in the same bucket under the same CAS rule, so a Cell
	// spawned under that name would either take leadership from the running
	// coordinator or be refused by it. Reserved here rather than by a second
	// bucket, because the shared bucket is what makes them the same mechanism.
	if strings.HasPrefix(cfg.Name, "coord.") {
		return nil, errors.New("fabric/cell: " + cfg.Name + " is reserved for §13.1's coordinator lease")
	}
	l, err := Claim(ctx, cfg.KV, bus.KeyCell(cfg.Cell, cfg.Name), cfg.Owner, cfg.TTL, cfg.Now)
	if err != nil {
		return nil, err
	}
	c := &Cell{cfg: cfg, l: l, h: h, log: cfg.Log, done: make(chan struct{}), loopDone: make(chan struct{})}
	base := context.WithoutCancel(ctx)
	c.hctx, c.stopHandlers = context.WithCancel(base)
	renewCtx, stopRenew := context.WithCancel(base)
	c.stopRenew = stopRenew
	sub, err := cfg.Bus.Subscribe(bus.SubjCell(cfg.Cell, cfg.Name), "", c.serve)
	if err != nil {
		// Hand the lease back rather than sitting on it. FABRIC_CELLS has no
		// TTL by design (§21), so a key left at this epoch with a live `until`
		// refuses every other claimant for a full TTL while nobody is serving
		// the mailbox — a transient subscribe failure would become a 30 s
		// outage of the cell.
		c.stopHandlers()
		c.stopRenew()
		c.release(ctx)
		return nil, err
	}
	c.sub = sub
	go c.renewLoop(renewCtx, cfg.Interval)
	// The caller context owns the spawned cell just as it owns Worker.Serve and
	// Coordinator.Start. Close, rather than direct cancellation, preserves the
	// quiescence rule: the lease keeps renewing until selected callbacks have
	// stopped, then it is handed back.
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = c.Close()
			case <-c.done:
			}
		}()
	}
	return c, nil
}

// release hands the lease back on a failed Spawn. Best effort: if it fails, the
// `until` is the backstop.
func (c *Cell) release(ctx context.Context) {
	if err := c.l.Release(ctx); err != nil {
		c.log.Warn("fabric/cell: releasing the lease", "cell", c.cfg.Name, "err", err)
	}
}

func (c *Cell) Epoch() uint64 { return c.l.Epoch() }
func (c *Cell) Renew(ctx context.Context) error {
	c.life.Lock()
	closing := c.closing
	c.life.Unlock()
	if closing {
		return c.l.lost()
	}
	return c.l.Renew(ctx)
}
func (c *Cell) Name() string { return c.cfg.Name }

// Done closes when this holder stops serving, and Err says why. §13 rule 1's
// "losers watch and retry" needs a way to *become* a loser that the owner can
// see: without it a host process keeps running beside a cell that answers
// nothing, and the only symptom is callers timing out.
func (c *Cell) Done() <-chan struct{} { return c.done }

func (c *Cell) Err() error {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return c.err
}

func (c *Cell) renewLoop(ctx context.Context, every time.Duration) {
	defer close(c.loopDone)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := c.l.Renew(ctx)
			if err == nil {
				continue
			}
			if !Fatal(err, c.l.Until(), c.cfg.Now()) {
				// A reconnect or a JetStream timeout is not a takeover, and
				// tearing the mailbox down on one would cancel every in-flight
				// handler over a hiccup the margin exists to absorb.
				c.log.Warn("fabric/cell: renew failed, lease still held",
					"cell", c.cfg.Name, "err", err, "until", c.l.Until())
				continue
			}
			// A lost lease is terminal for this holder: it stops answering
			// rather than keep replying with an epoch the callers have already
			// seen superseded, and it cancels whatever is running so an
			// in-flight handler stops writing to the thing the new holder now
			// owns.
			c.log.Error("fabric/cell: lease lost", "cell", c.cfg.Name, "err", err)
			c.errMu.Lock()
			c.err = err
			c.errMu.Unlock()
			c.quiesceCallbacks()
			c.finishShutdown(false)
			return
		}
	}
}

// Close stops serving and hands the lease back, so the next holder — including
// this same host restarted, which is a different owner — does not wait out a
// full TTL. FABRIC_CELLS has no TTL by design (§21), so without the release an
// ordinary redeploy of a Cell is a LeaseTTL outage during which every Spawn
// gets ErrHeld. Skipped when the lease is already gone: Err() non-nil means the
// renew loop stopped because somebody else holds the key, and writing an
// expired `until` over their record is not this holder's to do.
func (c *Cell) Close() error {
	// Stop accepting work and wait for every callback already selected by the
	// transport while the lease is still renewed. Releasing first would let a
	// successor claim the same device while an uncooperative old handler was
	// still performing side effects.
	c.quiesceCallbacks()
	if c.stopRenew != nil {
		c.stopRenew()
		<-c.loopDone
	}
	c.finishShutdown(c.Err() == nil)
	<-c.done
	c.errMu.Lock()
	err := c.closeErr
	c.errMu.Unlock()
	return err
}

func (c *Cell) quiesceCallbacks() {
	c.quiesce.Do(func() {
		c.life.Lock()
		c.closing = true
		c.life.Unlock()
		err := c.sub.Unsubscribe()
		if c.stopHandlers != nil {
			c.stopHandlers()
		}
		c.callbacks.Wait()
		c.errMu.Lock()
		c.closeErr = err
		c.errMu.Unlock()
	})
}

func (c *Cell) finishShutdown(release bool) {
	c.finish.Do(func() {
		if release {
			c.release(context.Background())
		}
		close(c.done)
	})
}

func (c *Cell) beginCallback() bool {
	c.life.Lock()
	defer c.life.Unlock()
	if c.closing {
		return false
	}
	c.callbacks.Add(1)
	return true
}

func (c *Cell) isClosing() bool {
	c.life.Lock()
	defer c.life.Unlock()
	return c.closing
}

// serve runs one message and replies with the epoch it ran under.
func (c *Cell) serve(m bus.Msg) {
	if !c.beginCallback() {
		return
	}
	defer c.callbacks.Done()
	var env fabricv0.Envelope
	if err := proto.Unmarshal(m.Data, &env); err != nil {
		c.reply(m, "", &fabricv0.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}, nil)
		return
	}
	// A holder past its own `until` stops executing, before the handler runs
	// and whether or not anyone has noticed. §9.2's cell mailbox has no queue
	// group, so an expired holder that keeps serving is a second live
	// subscriber beside the successor that legitimately claimed the key —
	// Invariant IV, and the `viznode-fleet-smoke` incident exactly. The renew
	// loop is the fast path out; this is the one that does not depend on a
	// renew having been attempted.
	if c.isClosing() || !c.cfg.Now().Before(c.l.Until()) {
		// Dropped, not answered. Every subscriber on this subject gets every
		// message, so a reply from here races the live holder's — and it is the
		// faster one, because it skips the handler. Answering LEASE_LOST would
		// therefore turn a perfectly healthy cell's Asks into failures at
		// whatever rate a forgotten holder is still subscribed at. Silence lets
		// the request be served by whoever legitimately holds the key; if
		// nobody does, the caller's own timeout says so.
		c.log.Warn("fabric/cell: dropping a message on an expired lease",
			"cell", c.cfg.Name, "epoch", c.Epoch(), "until", c.l.Until())
		return
	}
	c.write.Lock()
	// A queued callback can pass the fast expiry check above and then wait for
	// the single-writer lock while the lease expires. Re-check after acquiring
	// serialization: executing it now would perform a side effect after a
	// successor has taken the cell, even though this holder's renew loop has not
	// observed the takeover yet. A stale invocation is suppressed without a
	// reply, matching the pre-lock expiry path and allowing the live holder to
	// answer a request on transports that fan out to both subscribers.
	if c.isClosing() || !c.cfg.Now().Before(c.l.Until()) {
		c.write.Unlock()
		c.log.Warn("fabric/cell: dropping a queued message on an expired lease",
			"cell", c.cfg.Name, "epoch", c.Epoch(), "until", c.l.Until())
		return
	}
	out, err := c.h(c.hctx, &env)
	c.write.Unlock()
	// Shutdown may have begun while the handler was running. The lease remains
	// held until this callback returns, but a caller closing the holder has
	// withdrawn its authority to answer; a deposed holder's stale reply must
	// likewise not race its successor.
	if c.isClosing() || !c.cfg.Now().Before(c.l.Until()) {
		return
	}
	if err != nil {
		c.reply(m, env.GetId(), errProto(err), nil)
		return
	}
	c.reply(m, env.GetId(), nil, out)
}

// reply reuses Complete rather than adding a cell-specific message: it already
// carries {id, epoch, result-or-error}, which is exactly §13 rule 2's "every
// reply carries the responding epoch", and a new message would move §10's
// frozen wire for a shape that already exists.
func (c *Cell) reply(m bus.Msg, id string, e *fabricv0.Error, out []byte) {
	if m.Reply == nil {
		return // Tell: nothing is waiting
	}
	rep := &fabricv0.Complete{TaskId: id, Epoch: c.Epoch(), WorkerId: c.cfg.Owner}
	if e != nil {
		rep.Outcome = &fabricv0.Complete_Error{Error: e}
	} else {
		rep.Outcome = &fabricv0.Complete_Result{Result: out}
	}
	b, err := proto.Marshal(rep)
	if err != nil {
		c.log.Error("fabric/cell: reply marshal", "cell", c.cfg.Name, "err", err)
		return
	}
	m.Reply(b)
}

// errProto names a handler failure in §4.2's vocabulary (Invariant VIII: a
// remote failure is never a bare Go error). It is worker.WireErr's rule applied
// to the same question — an uncoded failure is retryable and keeps its text —
// written here rather than called, so a Cell host does not link the worker
// runtime to answer it.
//
// WORKER_LOST is the code because it is the one of the thirteen that means
// "this attempt produced no result and the caller may try again"; the code it
// replaced, INTERRUPTED_NON_IDEMPOTENT, says a side effect may have half-landed
// and routes to `blocked` and human review (§14), which is not what
// fmt.Errorf("bad note") means.
func errProto(err error) *fabricv0.Error {
	var coded interface{ Proto() *fabricv0.Error }
	if errors.As(err, &coded) {
		return coded.Proto()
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

// ---- client --------------------------------------------------------------

// Client sends to cells and enforces §13 rule 2: a reply whose epoch is lower
// than one already seen from that cell is an answer from a superseded holder,
// and the caller is told LEASE_LOST rather than handed a stale result.
type Client struct {
	b      bus.Bus
	cell   string
	caller string

	mu   sync.Mutex
	seen map[string]uint64
}

func NewClient(b bus.Bus, cell, caller string) *Client {
	return &Client{b: b, cell: cell, caller: caller, seen: map[string]uint64{}}
}

// Tell is fire-and-forget. There is no epoch check because there is no reply to
// carry one: a caller that needs the fence uses Ask.
func (c *Client) Tell(ctx context.Context, name string, msg proto.Message) error {
	b, err := c.envelope(name, fabricv0.Kind_COMMAND, msg)
	if err != nil {
		return err
	}
	return c.b.Publish(ctx, bus.SubjCell(c.cell, name), b)
}

// Ask sends and waits for the holder's reply.
func (c *Client) Ask(ctx context.Context, name string, msg proto.Message, timeout time.Duration) ([]byte, error) {
	b, err := c.envelope(name, fabricv0.Kind_QUERY, msg)
	if err != nil {
		return nil, err
	}
	raw, err := c.b.Request(ctx, bus.SubjCell(c.cell, name), b, timeout)
	switch {
	case errors.Is(err, bus.ErrNoResponders):
		return nil, &apierror.Error{Code: "NOT_FOUND", Retryable: true,
			Message: "fabric/cell: no holder for " + name}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, bus.ErrNoReply):
		// ErrNoReply is folded in rather than surfaced: it is inproc-only (a
		// holder past its lease drops the message instead of answering it), and
		// over NATS the same silence is a deadline. Two codes for one event
		// would make the transports behave differently to the caller.
		return nil, &apierror.Error{Code: "TIMEOUT", Retryable: true, Message: "fabric/cell: " + name}
	case err != nil:
		return nil, err
	}
	var rep fabricv0.Complete
	if err := proto.Unmarshal(raw, &rep); err != nil {
		return nil, &apierror.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}
	}
	if err := c.observe(name, rep.GetEpoch()); err != nil {
		return nil, err
	}
	if e := apierror.ErrorFromProto(rep.GetError()); e != nil {
		return nil, e
	}
	return rep.GetResult(), nil
}

// observe is the high-water mark. Equal epochs pass — that is the same holder
// answering twice — and only a lower one is a ghost.
func (c *Client) observe(name string, epoch uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hi := c.seen[name]; epoch < hi {
		return &apierror.Error{Code: "LEASE_LOST", Message: "fabric/cell: " + name +
			" replied at epoch " + strconv.FormatUint(epoch, 10) +
			", already saw " + strconv.FormatUint(hi, 10)}
	}
	c.seen[name] = epoch
	return nil
}

func (c *Client) envelope(name string, kind fabricv0.Kind, msg proto.Message) ([]byte, error) {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	return proto.Marshal(&fabricv0.Envelope{
		Id:         ulid.MustNewDefault(now).String(),
		Kind:       kind,
		Capability: name,
		TypeName:   string(msg.ProtoReflect().Descriptor().FullName()),
		Payload:    payload,
		Caller:     c.caller,
		SentAt:     timestamppb.New(now),
	})
}
