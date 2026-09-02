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
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/oklog/ulid/v2"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/worker"
)

// LeaseTTL and RenewEvery are §16's lease numbers, reused rather than invented:
// a cell lease and a task lease answer the same question ("is the holder still
// there?") against the same 15 s worker-liveness rule, and a second pair of
// numbers would be a second thing to keep in step.
//
// They are aliases of the task lease's own constants, not copies of the two
// numbers: written out again, changing §16's lease to 45 s would silently move
// the task lease and leave the cell lease behind.
const (
	LeaseTTL   = sched.LeaseTTL
	RenewEvery = worker.RenewEvery
)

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

	mu    sync.Mutex
	epoch uint64
	rev   uint64
	until time.Time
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
	if err := l.update(ctx); !errors.Is(err, bus.ErrConflict) {
		return err
	}
	e, err := l.kv.Get(ctx, l.key)
	if err != nil {
		return l.lost() // the key is gone or unreadable; this holder cannot claim it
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

func (l *Lease) lost() error {
	return &fabric.Error{Code: "LEASE_LOST", Message: "fabric/cell: " + l.key + " was taken over"}
}

// update is one CAS write of the current epoch at the revision this holder
// believes it has.
func (l *Lease) update(ctx context.Context) error {
	l.mu.Lock()
	epoch, rev := l.epoch, l.rev
	l.mu.Unlock()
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
	l.mu.Lock()
	epoch, rev := l.epoch, l.rev
	l.mu.Unlock()
	past, err := json.Marshal(bus.CellRecord{Owner: l.owner, Epoch: epoch, Until: l.now().Add(-time.Second)})
	if err != nil {
		return err
	}
	if _, err := l.kv.Update(ctx, l.key, past, rev); err != nil && !errors.Is(err, bus.ErrConflict) {
		return err
	}
	return nil
}

// Handler runs one message. Only one runs at a time (§13's single writer), so
// the state it closes over needs no lock of its own.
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
	cfg  Config
	l    *Lease
	sub  bus.Sub
	h    Handler
	log  *slog.Logger
	stop context.CancelFunc
	done chan struct{}

	// err is why the renew loop stopped, read through Err after Done closes.
	errMu sync.Mutex
	err   error

	// ctx is what every handler runs under. It is cancelled when the lease is
	// lost and when the Cell is closed, for the reason §13 gives for having an
	// epoch at all: a controller that was paused past its lease must not still
	// be issuing scene.present after a new controller took over. Fencing the
	// reply only catches the answer — the handler's own writes to the device
	// keep going unless something stops them.
	hctx context.Context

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
	c := &Cell{cfg: cfg, l: l, h: h, log: cfg.Log, done: make(chan struct{})}
	c.hctx, c.stop = context.WithCancel(context.WithoutCancel(ctx))
	sub, err := cfg.Bus.Subscribe(bus.SubjCell(cfg.Cell, cfg.Name), "", c.serve)
	if err != nil {
		// Hand the lease back rather than sitting on it. FABRIC_CELLS has no
		// TTL by design (§21), so a key left at this epoch with a live `until`
		// refuses every other claimant for a full TTL while nobody is serving
		// the mailbox — a transient subscribe failure would become a 30 s
		// outage of the cell.
		c.stop()
		c.release(ctx)
		return nil, err
	}
	c.sub = sub
	go c.renewLoop(c.hctx, cfg.Interval)
	return c, nil
}

// release hands the lease back on a failed Spawn. Best effort: if it fails, the
// `until` is the backstop.
func (c *Cell) release(ctx context.Context) {
	if err := c.l.Release(ctx); err != nil {
		c.log.Warn("fabric/cell: releasing the lease", "cell", c.cfg.Name, "err", err)
	}
}

func (c *Cell) Epoch() uint64                   { return c.l.Epoch() }
func (c *Cell) Renew(ctx context.Context) error { return c.l.Renew(ctx) }
func (c *Cell) Name() string                    { return c.cfg.Name }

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
	defer close(c.done)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.l.Renew(ctx); err != nil {
				// A lost lease is terminal for this holder: it stops answering
				// rather than keep replying with an epoch the callers have
				// already seen superseded, and it cancels whatever is running
				// so an in-flight handler stops writing to the thing the new
				// holder now owns.
				c.log.Error("fabric/cell: lease lost", "cell", c.cfg.Name, "err", err)
				c.errMu.Lock()
				c.err = err
				c.errMu.Unlock()
				_ = c.sub.Unsubscribe()
				c.stop()
				return
			}
		}
	}
}

func (c *Cell) Close() error {
	if c.stop != nil {
		c.stop()
		<-c.done
	}
	return c.sub.Unsubscribe()
}

// serve runs one message and replies with the epoch it ran under.
func (c *Cell) serve(m bus.Msg) {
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
	if !c.cfg.Now().Before(c.l.Until()) {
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
	out, err := c.h(c.hctx, &env)
	c.write.Unlock()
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

// errProto is worker.WireErr, not a second mapping. §4.2 has one vocabulary and
// this used to hand every uncoded handler error INTERRUPTED_NON_IDEMPOTENT —
// the code §5.3 reserves for a non-idempotent attempt whose lease expired
// mid-side-effect, which routes to `blocked` and human review (§14). A cell
// handler returning fmt.Errorf("bad note") told its caller a side effect may
// have half-landed, and told it non-retryably. WireErr is the mapping the
// worker already applies to exactly this question.
func errProto(err error) *fabricv0.Error { return worker.WireErr(err) }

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
		return nil, &fabric.Error{Code: "NOT_FOUND", Retryable: true,
			Message: "fabric/cell: no holder for " + name}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, bus.ErrNoReply):
		// ErrNoReply is folded in rather than surfaced: it is inproc-only (a
		// holder past its lease drops the message instead of answering it), and
		// over NATS the same silence is a deadline. Two codes for one event
		// would make the transports behave differently to the caller.
		return nil, &fabric.Error{Code: "TIMEOUT", Retryable: true, Message: "fabric/cell: " + name}
	case err != nil:
		return nil, err
	}
	var rep fabricv0.Complete
	if err := proto.Unmarshal(raw, &rep); err != nil {
		return nil, &fabric.Error{Code: "SCHEMA_MISMATCH", Message: err.Error()}
	}
	if err := c.observe(name, rep.GetEpoch()); err != nil {
		return nil, err
	}
	if e := fabric.ErrorFromProto(rep.GetError()); e != nil {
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
		return &fabric.Error{Code: "LEASE_LOST", Message: "fabric/cell: " + name +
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
