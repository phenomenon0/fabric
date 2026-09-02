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
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// LeaseTTL and RenewEvery are §16's lease numbers, reused rather than invented:
// a cell lease and a task lease answer the same question ("is the holder still
// there?") against the same 15 s worker-liveness rule, and a second pair of
// numbers would be a second thing to keep in step.
const (
	LeaseTTL   = 30 * time.Second
	RenewEvery = 10 * time.Second
)

// ErrHeld says someone else holds the lease and it has not expired.
//
// It is not a §4.2 code because it never crosses the wire: §13 rule 1 says
// losers watch the key and retry, which is a local control-flow answer, not a
// failure to report to a caller.
var ErrHeld = errors.New("fabric/cell: lease held by another owner")

// record is the FABRIC_CELLS value, §13's {owner, epoch, until}.
//
// JSON, not proto: adding a message for it would move proto/frozen.binpb (§10)
// for a value only this package reads, and `nats kv get FABRIC_CELLS coord.home`
// printing something legible is worth more here than four bytes.
type record struct {
	Owner string    `json:"owner"`
	Epoch uint64    `json:"epoch"`
	Until time.Time `json:"until"`
}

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
		rev, err := kv.Create(ctx, key, l.encode(1))
		if errors.Is(err, bus.ErrConflict) {
			return nil, ErrHeld
		}
		if err != nil {
			return nil, err
		}
		l.epoch, l.rev = 1, rev
		return l, nil
	}
	if err != nil {
		return nil, err
	}
	var cur record
	if err := json.Unmarshal(e.Value, &cur); err != nil {
		return nil, err
	}
	// A holder that is still inside its lease keeps it — including this same
	// owner after a restart. Letting an owner reclaim its own key early would
	// hand the epoch back to a process whose predecessor's in-flight replies
	// are still on the wire carrying the identical number.
	if now().Before(cur.Until) {
		return nil, ErrHeld
	}
	rev, err := kv.Update(ctx, key, l.encode(cur.Epoch+1), e.Revision)
	if errors.Is(err, bus.ErrConflict) {
		return nil, ErrHeld
	}
	if err != nil {
		return nil, err
	}
	l.epoch, l.rev = cur.Epoch+1, rev
	return l, nil
}

func (l *Lease) encode(epoch uint64) []byte {
	b, _ := json.Marshal(record{Owner: l.owner, Epoch: epoch, Until: l.now().Add(l.ttl)})
	return b
}

func (l *Lease) Epoch() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

// Renew extends the lease against the revision this holder last wrote. A
// conflict means someone else already took over, which is LEASE_LOST and not a
// retryable write: the epoch has moved and this holder's is now stale.
func (l *Lease) Renew(ctx context.Context) error {
	l.mu.Lock()
	epoch, rev := l.epoch, l.rev
	l.mu.Unlock()
	next, err := l.kv.Update(ctx, l.key, l.encode(epoch), rev)
	if errors.Is(err, bus.ErrConflict) {
		return &fabric.Error{Code: "LEASE_LOST", Message: "fabric/cell: " + l.key + " was taken over"}
	}
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.rev = next
	l.mu.Unlock()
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
	// Interval drives renewal. 0 means the caller drives it with Renew, which
	// is how a test expires a lease without waiting 30 real seconds.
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
	l, err := Claim(ctx, cfg.KV, bus.KeyCell(cfg.Cell, cfg.Name), cfg.Owner, cfg.TTL, cfg.Now)
	if err != nil {
		return nil, err
	}
	c := &Cell{cfg: cfg, l: l, h: h, log: cfg.Log, done: make(chan struct{})}
	sub, err := cfg.Bus.Subscribe(bus.SubjCell(cfg.Cell, cfg.Name), "", c.serve)
	if err != nil {
		return nil, err
	}
	c.sub = sub
	if cfg.Interval > 0 {
		var loop context.Context
		loop, c.stop = context.WithCancel(context.WithoutCancel(ctx))
		go c.renewLoop(loop, cfg.Interval)
	} else {
		close(c.done)
	}
	return c, nil
}

func (c *Cell) Epoch() uint64                   { return c.l.Epoch() }
func (c *Cell) Renew(ctx context.Context) error { return c.l.Renew(ctx) }
func (c *Cell) Name() string                    { return c.cfg.Name }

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
				// already seen superseded.
				c.log.Error("fabric/cell: lease lost", "cell", c.cfg.Name, "err", err)
				_ = c.sub.Unsubscribe()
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
	c.write.Lock()
	out, err := c.h(context.Background(), &env)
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

func errProto(err error) *fabricv0.Error {
	var fe *fabric.Error
	if errors.As(err, &fe) {
		return fe.Proto()
	}
	return &fabricv0.Error{Code: "INTERRUPTED_NON_IDEMPOTENT", Message: err.Error()}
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
		return nil, &fabric.Error{Code: "NOT_FOUND", Retryable: true,
			Message: "fabric/cell: no holder for " + name}
	case errors.Is(err, context.DeadlineExceeded):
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
		Id:         store.NewID(now),
		Kind:       kind,
		Capability: name,
		TypeName:   string(msg.ProtoReflect().Descriptor().FullName()),
		Payload:    payload,
		Caller:     c.caller,
		SentAt:     timestamppb.New(now),
	})
}
