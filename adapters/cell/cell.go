// Package cell is BLUEPRINT §13.2's federation bridge: "a cell is a worker to
// its parent". Register builds one synthetic worker.Worker on the PARENT
// cell's bus that advertises the child cell's capabilities as its own and
// relays each assigned task down into the child, so the parent's coordinator
// leases work to a whole cell exactly as it would to any single node.
//
// Invariant XIII forbids a radio-exclusive device from holding membership in
// two cells at once — and this bridge is deliberately exactly that: one
// worker.Worker serving the parent's Assign/Cancel lanes while cfg.Child is
// itself a full Fabric leading (or Attach'd to) the child's own cell. There is
// no code enforcement available for XIII here; a bridge process is an
// operator constraint (run it only for a device with no such exclusivity, or
// accept the tradeoff knowingly), not something this package can check.
//
// Config carries no StallTimeout, and Register never sets one on the
// worker.Config it builds (worker/worker.go:217-230, fabric.go:40-43): a
// relay handler's only activity, for however long the child takes, is
// blocking inside fabric.AwaitBytes — it reports no progress a stall timeout
// could observe, so a non-zero one would time out every federated task, not
// just wedged ones.
package cell

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// Config is what Register needs to stand up the bridge. Bus and Cell/Parent
// name the PARENT side (see package doc, D3 in the federation task): the
// child side is already live in Child, an *fabric.Fabric Attach'd to the
// child's own led cell by the caller.
type Config struct {
	Parent, Cell, Node string
	Bus                bus.Bus          // the PARENT-cell bus (see D3)
	Child              *fabric.Fabric   // Attach'd to the child's own led cell
	Resources          fabric.Resources // the §13.2 envelope, operator-set
	MaxConcurrency     int
	Log                *slog.Logger
}

// recomputeEvery reuses §6's own heartbeat period rather than inventing a
// second cadence: a merged capability published slower than the worker's own
// heartbeat would just sit stale between heartbeats for no benefit, and
// faster buys nothing because the parent cannot see it until the next
// heartbeat anyway.
const recomputeEvery = worker.HeartbeatEvery

// orphanDeadline bounds how long a relayed task may sit un-placed in the
// child before it is finalized as failed. store.ExpireDeadlines only acts on
// pending/eligible/blocked rows (store/tasks.go), never a running one, so this
// can only reclaim a delegation nobody in the child could ever pick up — an
// attempt that is actually running is left to its own lease, exactly as D2
// intends.
//
// ponytail: a fixed 24h rather than derived from the parent's own deadline or
// lease. Config has nowhere to carry one through (the §13.2 SHAPE has no such
// field) and a day is generous enough that it is not yet load-bearing. Add a
// Deadline option to Config the day an operator needs a tighter bound.
const orphanDeadline = 24 * time.Hour

// riskRank duplicates worker.riskRank (worker/worker.go:353), which is
// unexported. It is used only to pick which member's (risk, side_effect) pair
// becomes the merged capability's — worker.NeedsApproval (below) is what
// actually decides whether the merged capability is gated, and that stays the
// single source of truth for §14.
var riskRank = map[string]int{
	"read_only": 0, "low_write": 1, "medium_write": 2,
	"high_write": 3, "sensitive": 4, "dangerous": 5,
}

// Register builds the parent-facing worker, populates its first advert from
// the child's current members, starts serving, and returns the worker so the
// caller controls its lifetime (Drain/Close) the same way it would any other.
func Register(ctx context.Context, cfg Config) (*worker.Worker, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	boot := store.NewID(time.Now())
	// ID is "<cell>.<boot>", not "<node>.<boot>": fabric.go:169-186 explains
	// why the separator has to be a dot (a NATS wildcard needs the boot in its
	// own token), and Node is the CELL name rather than a hostname because
	// this worker is not a machine — advertising a real hostname here would
	// let a virtual worker collide with an actual node's advert key in
	// FABRIC_WORKERS.
	w := worker.New(worker.Config{
		Bus: cfg.Bus, Cell: cfg.Parent, ID: cfg.Cell + "." + boot, Node: cfg.Cell,
		BootID: boot, Total: cfg.Resources, MaxConcurrency: uint32(cfg.MaxConcurrency),
		Interval: worker.HeartbeatEvery, Log: cfg.Log,
	})
	b := &bridge{cfg: cfg, w: w, log: cfg.Log}

	// recompute before Serve: Serve's own startup binds the Command lane for
	// whatever is already in w.caps and sends the first Heartbeat
	// (worker/worker.go:813-849), so doing this first means that very first
	// advert already carries the child's real capabilities instead of an
	// empty one that only self-corrects on the next tick.
	if err := b.recompute(ctx); err != nil {
		cfg.Log.Warn("fabric/cell: initial advert", "cell", cfg.Cell, "parent", cfg.Parent, "node", cfg.Node, "err", err)
	}
	if err := w.Serve(ctx); err != nil {
		return nil, err
	}
	go b.poll(ctx)
	return w, nil
}

// bridge is Register's state: the worker being kept advertised, and the set
// of capability names currently registered so a name whose last member drops
// out gets its advert cleared instead of left stale.
type bridge struct {
	cfg   Config
	w     *worker.Worker
	log   *slog.Logger
	names map[string]bool
}

// poll is the advert-refresh ticker, split from tick the same way
// adapters/llamaswap does (adapters/llamaswap/llamaswap.go) so the retry
// behaviour is testable without waiting out real ticks.
func (b *bridge) poll(ctx context.Context) {
	t := time.NewTicker(recomputeEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := b.recompute(ctx); err != nil {
				b.log.Warn("fabric/cell: recompute", "cell", b.cfg.Cell, "parent", b.cfg.Parent, "node", b.cfg.Node, "err", err)
			}
		}
	}
}

// group is one (name, attrs) key's fold over every child member that offers
// it — D5's "sums conservatively".
type group struct {
	cap        *fabricv0.Capability // the highest-risk-ranked member, verbatim (Requires/fingerprints/Cost/TimeoutMs never touched again)
	rank       int
	idempotent bool
	gated      bool
}

// recompute reads the child's current members and republishes the parent
// advert to match, once per capability name (worker.RegisterAll's own unit).
func (b *bridge) recompute(ctx context.Context) error {
	workers, err := b.cfg.Child.Workers()
	if err != nil {
		return err
	}

	// name -> attrsKey -> the fold over every member offering that pair.
	groups := map[string]map[string]*group{}
	for _, wk := range workers {
		for _, c := range wk.Advert.GetCaps() {
			byAttrs := groups[c.GetName()]
			if byAttrs == nil {
				byAttrs = map[string]*group{}
				groups[c.GetName()] = byAttrs
			}
			key := attrsKey(c.GetAttrs())
			g := byAttrs[key]
			if g == nil {
				g = &group{rank: -1, idempotent: true}
				byAttrs[key] = g
			}
			g.idempotent = g.idempotent && c.GetIdempotent()
			if worker.NeedsApproval(c.GetRisk(), c.GetSideEffect()) {
				// §14's double-gate: the parent's task was already approved
				// once to reach this bridge, and re-blocking it on the same
				// classification inside the child cannot be resolved by any
				// human looking at either queue alone. Dropping the whole
				// (name, attrs) group here, not just this one instance, is
				// what "any member gates it" (federation task spec) means.
				g.gated = true
			}
			if rank := riskRank[c.GetRisk()]; rank > g.rank {
				g.rank, g.cap = rank, c
			}
		}
	}

	byName := map[string][]*fabricv0.Capability{}
	for name, byAttrs := range groups {
		for _, g := range byAttrs {
			if g.gated {
				continue
			}
			// A capability the child could never actually run under this
			// bridge's declared envelope would otherwise sit `eligible`
			// forever with no error_json to explain why (the ponytail at
			// sched/place.go documents there is no NO_WORKER row) — refuse to
			// advertise it instead.
			if !b.cfg.Resources.Fits(fabric.Resources(g.cap.GetRequires().GetUnits())) {
				continue
			}
			merged := proto.Clone(g.cap).(*fabricv0.Capability)
			merged.Idempotent = g.idempotent
			if merged.Attrs == nil {
				merged.Attrs = map[string]string{}
			}
			// Overwritten, not preserved: the advert always names the
			// nearest hop. Combined with RegisterAll replacing rather than
			// accumulating each tick, an accidental A->B->A federation cycle
			// churns two bounded, flat adverts instead of growing one
			// forever, and sched.AttrsMatch (sched/place.go:493) never sees
			// "cell" in a normal caller's want, so this costs nothing on the
			// path that matters.
			merged.Attrs["cell"] = b.cfg.Cell
			byName[name] = append(byName[name], merged)
		}
	}

	next := make(map[string]bool, len(byName))
	for name := range byName {
		next[name] = true
	}
	prev := b.names
	b.names = next

	for name, caps := range byName {
		if err := b.w.RegisterAll(name, caps, b.relay(name)); err != nil {
			return err
		}
	}
	for name := range prev {
		if next[name] {
			continue
		}
		// Every member that offered this name is now gone, gated, or out of
		// the envelope: clear it rather than leave the parent routing to a
		// child that can no longer take the work.
		if err := b.w.RegisterAll(name, nil, b.relay(name)); err != nil {
			return err
		}
	}
	return nil
}

// attrsKey canonicalizes a capability's attrs into a map key so D5's fold
// groups members offering the identical (name, attrs) pair — e.g. three child
// nodes all reporting model=X loaded=true fold into one merged instance,
// while model=X loaded=false (a real distinction the parent's own §8 scoring
// uses, same as adapters/llamaswap's own advert) stays a second one.
func attrsKey(attrs map[string]string) string {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	for _, k := range keys {
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(attrs[k])
		sb.WriteByte('\x00')
	}
	return sb.String()
}

// relay is the handler RegisterAll binds for one capability name: it forwards
// the parent's task down into the child cell and waits for the child's
// answer. One closure per name (not per instance) because RegisterAll takes
// exactly one Handler for every instance registered under that name.
func (b *bridge) relay(name string) worker.Handler {
	return func(ctx context.Context, req []byte) ([]byte, error) {
		// attrs is the merged instance's own attrs (this bridge's Attrs, set
		// above) — "cell" is this bridge's loop-guard tag and means nothing to
		// the child; "loaded"/"swap_cost_s" are this recompute cycle's
		// snapshot of the child's OWN residency and are stale by the time this
		// handler runs (recompute ticks on the same §6 period as any node's
		// heartbeat). Forwarding either as a placement filter into the child
		// would pin the child's placement to a snapshot instead of letting the
		// child's own coordinator place on what is actually resident now.
		attrs := worker.Placed(ctx)
		opts := make([]fabric.TaskOption, 0, len(attrs)+3)
		for k, v := range attrs {
			switch k {
			case "cell", "loaded", "swap_cost_s":
				continue
			}
			opts = append(opts, fabric.Attr(k, v))
		}

		parentTask := worker.CallID(ctx)
		// D1: "parent:" + parentCell + "/" + assignTaskID, no epoch. A lease
		// blip and a real parent Cancel are indistinguishable to this handler
		// (see below), so an epoch-suffixed key would mint a fresh child task
		// on every blip instead of colliding with the row a retry is meant to
		// resume.
		opts = append(opts,
			fabric.Idempotency("parent:"+b.cfg.Parent+"/"+parentTask),
			fabric.Parent(b.cfg.Parent+"/"+parentTask),
			fabric.Deadline(time.Now().Add(orphanDeadline)),
		)

		// D2: deliberately no `defer cancel child on ctx.Done()`. Both
		// RenewAll's lease-lost path (worker/worker.go:1055) and onCancel
		// (worker/worker.go:1107) fall into the identical abort(id, epoch) ->
		// a.cancel(), so this handler has no way to tell a genuine parent
		// Cancel from this bridge simply losing its lease for a tick. Racing
		// a Cancel into the child on either would throw away exactly the work
		// D1's idempotency key is about to let the parent's retry resume.
		// fabric.SubmitRaw/AwaitBytes already return CANCELLED/TIMEOUT to the
		// caller on ctx.Done() with no Cancel of ours required.
		// queue is the constant "batch", not name: SubmitRaw's own doc
		// requires a constant or a pure function of cap so a retried
		// delegation collides with the same row, but it also has to be a
		// queue that exists -- store.DefaultQueues only seeds
		// interactive/agents/batch/background (store/store.go:163), and an
		// arbitrary capability name is none of those. backpressure()
		// (fabric.go:931) turned that into NOT_FOUND for every relayed
		// task before this was "batch".
		id, err := fabric.SubmitRaw(ctx, b.cfg.Child, name, "batch", req, opts...)
		if err != nil {
			return nil, err
		}
		return fabric.AwaitBytes(ctx, b.cfg.Child, id)
	}
}
