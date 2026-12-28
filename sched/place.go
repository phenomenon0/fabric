package sched

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/internal/res"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

const placementScanLimit = 64

// place is §8: PICK (§7) → filter → score → the ACK round-trip → LEASE, one
// task at a time. The coordinator chooses and the worker's ACK is the
// reservation (Invariant II): a worker that self-claimed could not know about
// residency on another node, and a coordinator that assigned without an ACK
// could not know the worker's ledger still had room.
// newPass gathers the per-cycle view placement decides against: who is alive,
// what every worker and node already has booked, and what each queue may spend.
//
// It is a function rather than inline in place because Explain answers "where
// would this go" against the same numbers — and a dry run built from a second,
// hand-rolled gather is a dry run that drifts from the placement it predicts.
func newPass(st *store.Store, now time.Time) (*pass, error) {
	workers, err := st.Workers()
	if err != nil {
		return nil, err
	}
	// Both maps are rebuilt here, per cycle, from leased/running rows — never
	// carried across cycles (§8, K8s #106361).
	reserved, err := st.ReservedByWorker()
	if err != nil {
		return nil, err
	}
	reservedNodes, err := st.ReservedByNode()
	if err != nil {
		return nil, err
	}
	running, err := st.RunningByWorker()
	if err != nil {
		return nil, err
	}
	// §7's quota, enforced here as well as in admission, because this is the
	// only place the number is known. Admission charges the task's own
	// requires_json; LEASE books res.Max(requires, chosen instance), and for
	// the adverts §8.2 publishes — one name, N models, different vram_bytes —
	// those are routinely different numbers. Charging the estimate and booking
	// the instance let two 4 GiB submits reserve 40 GiB against a 24 GiB quota
	// with no ADMISSION_REJECTED anywhere, which is §17 row 4a's headline
	// criterion unreachable. Admission stays the cheap pre-filter; this is the
	// fence.
	p := &pass{workers: workers, reserved: reserved, nodeReserved: reservedNodes,
		nodeTotal: resourcesByNode(now, workers), nodeAdvertisedFree: freeByNode(now, workers), running: running,
		quotas: map[string]map[string]int64{}}
	queues, err := st.Queues()
	if err != nil {
		return nil, err
	}
	for _, q := range queues {
		if q.Quota != nil {
			p.quotas[q.ID] = q.Quota
		}
	}
	return p, nil
}

func (c *Coordinator) place(ctx context.Context, now time.Time) error {
	p, err := newPass(c.st, now)
	if err != nil {
		return err
	}
	p.sick = c.quarantined
	p.draining = c.drainingNode
	// Phase 7: arm the evidence engine once the operator gate is set and at
	// least one real placement has recorded a comparison window.
	if c.pe != nil {
		c.pe.maybeActivate()
	}
	// Wall clock, not c.now(): this bounds how long the single cycle goroutine
	// is unavailable to workers, which is real elapsed time. The injectable
	// clock is frozen in tests and jumped by hand, so budgeting on it would be
	// budgeting on nothing.
	deadline := time.Now().Add(placeBudget)

	skip := map[string]bool{}
	for {
		if !time.Now().Before(deadline) {
			// Out of budget. The rest of the queue is placed next cycle rather
			// than holding the goroutine every worker's RENEW is waiting on.
			c.metrics.budgetOut.Add(1)
			c.log.Warn("fabric/sched: placement budget spent, deferring to next cycle", "budget", placeBudget)
			return nil
		}
		q, err := c.st.Pick(skip)
		if err != nil {
			return err
		}
		if q == "" {
			return nil
		}
		ts, err := c.st.Eligible(q, placementScanLimit)
		if err != nil {
			return err
		}
		if len(ts) == 0 {
			skip[q] = true
			continue
		}
		placedAny := false
		for _, task := range ts {
			if !time.Now().Before(deadline) {
				return nil
			}
			placed, err := c.assign(ctx, now, deadline, task, p)
			if err != nil {
				return err
			}
			if !placed {
				continue
			}
			placedAny = true
			break
		}
		if !placedAny {
			// A capability-diverse queue must not be head-of-line blocked by
			// one task no current worker can run. The scan is bounded so a
			// pathological backlog cannot monopolize the coordinator.
			skip[q] = true
			continue
		}
		if err := c.st.Promote(q, 1); err != nil {
			return err
		}
	}
}

// errSuperseded ends a placement pass in which a worker refused this
// coordinator as stale. It is not a §4.2 code because it never leaves the
// process: it is the pass telling cycle() to stop, not an answer to a caller.
var errSuperseded = errors.New("fabric/sched: a worker refused this coordinator as superseded")

// pass is one placement pass's view of the cell: the workers, what is already
// booked on each of them, and §7's quotas. Every map is rebuilt at the top of
// the cycle from the table and mutated as the pass books, never carried across
// cycles (§8, K8s #106361).
type pass struct {
	workers            []*store.Worker
	reserved           map[string]map[string]int64
	nodeReserved       map[string]map[string]int64
	nodeTotal          map[string]map[string]int64
	nodeAdvertisedFree map[string]map[string]int64
	running            map[string]int64
	quotas             map[string]map[string]int64
	// sick reports a quarantined node. place fills it from c.quarantined; nil
	// means "no grudges known", the state a freshly elected leader is in.
	//
	// ponytail: Explain leaves it nil, because quarantine lives in coordinator
	// memory and is deliberately not persisted (quarantine.go) while Explain
	// holds a store and no coordinator. Persist the counters, or hand Explain a
	// coordinator, if a dry run that silently lists a passed-over node costs
	// somebody an afternoon.
	sick func(node string, now time.Time) bool

	// draining is the Phase-8 node-drain fence: a node the operator has asked
	// the coordinator to drain takes NO new work, even when it is the only
	// candidate — the drain is why it is being skipped, and a fence that
	// quietly placed anyway would be admitting work to a node whose operator
	// was about to take it down. place fills it from c.drainingNode; Explain
	// leaves it nil because Explain holds a store and no coordinator (same
	// caveat as sick).
	draining func(node string) bool
}

type candidate struct {
	w  *store.Worker
	cp *fabricv0.Capability
	// need is what placing this task on THIS instance costs: the task's own
	// Requires (frozen at Submit, and the caller's floor when it named one)
	// raised to whatever the chosen instance advertises. cp is a choice — a
	// worker may advertise one capability name per model — so the number that
	// is filtered, reserved on the wire and written to reserved_json has to
	// come from the instance that was scored, not from the one Submit happened
	// to resolve a cycle earlier (Invariant XI).
	need map[string]int64
	// sick is this candidate's node being quarantined. Carried rather than
	// filtered on the spot because whether it disqualifies depends on the rest
	// of the field — see assign.
	sick  bool
	score float64
}

// noteFn receives every worker rank drops, with the reason it was dropped.
// Explain passes one; assign passes nil, so the hot path allocates nothing and
// formats no strings.
type noteFn func(w *store.Worker, why string)

// resStr renders a resource map for a human, keys sorted so two runs of the
// same explanation read the same.
func resStr(r map[string]int64) string {
	if len(r) == 0 {
		return "nothing"
	}
	keys := make([]string, 0, len(r))
	for k := range r {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+strconv.FormatInt(r[k], 10))
	}
	return strings.Join(parts, " ")
}

func attrSuffix(attrs map[string]string) string {
	if len(attrs) == 0 {
		return ""
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+attrs[k])
	}
	return " with " + strings.Join(parts, " ")
}

// rank is the half of assign that decides, split from the half that acts.
//
// Explain calls it to answer "where would this go" without granting anything,
// and assign calls it and then goes on to grant. They share it so a dry run
// cannot drift from the placement it predicts: every filter below — liveness,
// the contract fingerprints, worker and node headroom, the queue's quota — is
// a reason a candidate is absent, and an explanation that applied a different
// set of them would be a confident lie about why nothing moved.
func rank(now time.Time, t *store.Task, p *pass, note noteFn) ([]candidate, bool) {
	if note == nil {
		note = func(*store.Worker, string) {}
	}
	// A hard source-node pin (journey 7A, CT14): the task's durable scope
	// carries "required-node:<node>" when the submitter demanded execution on
	// one host (fabric.Node). That pin is a fence, not the +20 scope
	// preference below — a job bound to the sensor's node must never move to a
	// remote provider because that provider has spare capacity, and the only
	// candidates are workers whose physical node is the required one.
	requiredNode, pinned := requiredNodeOfScope(t.Scope)
	quota := p.quotas[t.Queue]
	var cands []candidate
	var maxCost float64
	quotaBlocked := false
	for _, w := range p.workers {
		if w.Draining {
			note(w, "draining")
			continue
		}
		if p.draining != nil && p.draining(w.Node) {
			note(w, "node draining (Phase-8 drain fence)")
			continue
		}
		if pinned && w.Node != requiredNode {
			note(w, "job pinned to node "+requiredNode+"; this worker is on node "+w.Node)
			continue
		}
		if age := now.Sub(w.LastHeartbeat); age > WorkerDeadAfter {
			note(w, "no heartbeat for "+age.Round(time.Second).String()+" (dead after "+WorkerDeadAfter.String()+")")
			continue
		}
		// The whole filter is CapOf's predicate, not a check applied after it.
		// A worker may advertise one name per model (§8.2), so choosing an
		// instance before asking whether it fits threw away the worker whenever
		// the preferred instance was the one with no room — and on omen, where
		// the resident model is often the biggest, that is the normal case: the
		// task stayed eligible with error_json NULL and nobody was told why.
		free := res.Sub(w.Total, p.reserved[w.ID])
		nodeID := workerNode(w)
		nodeFree := res.Sub(p.nodeTotal[nodeID], p.nodeReserved[nodeID])
		nodeFree = conservativeFree(nodeFree, p.nodeAdvertisedFree[nodeID])
		// saidWhy records whether any filter below has already explained this
		// worker. CapOf returning nil is not itself a reason: the predicate may
		// have refused every instance and said which filter did it, or the name
		// may never have been advertised at all, in which case the predicate was
		// never called and only the loop below can say so.
		saidWhy := false
		say := func(msg string) { saidWhy = true; note(w, msg) }
		cp := CapOf(w.Advert, t.Capability, t.Attrs, func(c *fabricv0.Capability) bool {
			// A fingerprint mismatch is not a near miss: the two sides disagree
			// about the shape of the request, and sending it anyway is how a
			// silent field-number reuse becomes a wrong answer (§10).
			if !taskCapabilityMatches(t, c) {
				say("provides " + t.Capability + " under a different contract")
				return false
			}
			need := res.Max(t.Requires, c.GetRequires().GetUnits())
			if !res.Fits(free, need) {
				say("worker has no room for " + resStr(need))
				return false
			}
			if !res.Fits(nodeFree, need) {
				say("node " + nodeID + " has no room for " + resStr(need))
				return false
			}
			if !underQuota(quota, p.nodeReserved[nodeID], need) {
				quotaBlocked = true
				say("queue " + t.Queue + " is at its quota on node " + nodeID)
				return false
			}
			return true
		})
		if cp == nil {
			if !saidWhy {
				note(w, "does not advertise "+t.Capability+attrSuffix(t.Attrs))
			}
			continue
		}
		need := res.Max(t.Requires, cp.GetRequires().GetUnits())
		cands = append(cands, candidate{w: w, cp: cp, need: need, sick: p.sick != nil && p.sick(w.Node, now)})
	}
	// A quarantined node is passed over only when something else can take the
	// task. Quarantine is a preference, not a fence: this fabric spends most of
	// its life as a one-node cell, and a fence there would stall every task in
	// the cell for quarantineFor because the only machine that serves the
	// capability had a bad run. Declining to place is better than placing on a
	// suspect node only when there is another node.
	var healthy []candidate
	for _, cd := range cands {
		if !cd.sick {
			healthy = append(healthy, cd)
		}
	}
	if len(healthy) > 0 {
		cands = healthy
	}
	// maxCost normalises the price term below, so it is taken over the field as
	// it will actually be scored — after the filter, not before.
	for _, cd := range cands {
		if x := price(cd.cp); x > maxCost {
			maxCost = x
		}
	}
	for i := range cands {
		cands[i].score = score(t, cands[i], p.reserved, p.running, maxCost)
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	// ponytail: strict best-first. Ray picks randomly among the top-k to avoid
	// herding; add that when there are more than three interchangeable nodes.
	return cands, quotaBlocked
}

func (c *Coordinator) assign(ctx context.Context, now, deadline time.Time, t *store.Task,
	p *pass) (bool, error) {

	cands, quotaBlocked := rank(now, t, p, nil)
	// Phase 7: compute the shadow ranking over the post-filter candidates and
	// adopt the proposed order only after activation. While inactive (the
	// production default) cands is returned unchanged, so shadow never
	// applies.
	var shadow *evidence.ShadowResult
	if c.pe != nil {
		cands, shadow = c.pe.shadowFor(now, t, cands)
	}
	if len(cands) == 0 {
		if quotaBlocked {
			if err := c.st.HoldEligible(now, t.ID, &fabricv0.Error{
				Code: "ADMISSION_REJECTED", Retryable: true,
				RetryAfterMs: retryAfterMs,
				Message:      "queue " + t.Queue + " has no room on a candidate node within its quota",
			}); err != nil {
				return false, err
			}
		}
		// ponytail: no NO_WORKER row is written. The task stays eligible and
		// the next cycle retries; writing the reason every 5 s would be the
		// journal's dominant content. Surface it when Watch needs to say why
		// an eligible task is not moving.
		return false, nil
	}

	for _, cd := range cands {
		// The wire grant is dated immediately before this request. The durable
		// lease is re-dated after the ACK below, so a slow round trip cannot
		// shorten the worker's authority window.
		grant := c.now()
		epoch := t.LeaseEpoch + 1
		b, err := proto.Marshal(&fabricv0.Assign{
			TaskId:     t.ID,
			Epoch:      epoch,
			LeaseUntil: timestamppb.New(grant.Add(LeaseTTL)),
			// The same grant the worker actually measures with: an instant is
			// this coordinator's clock and the worker's deadline has to be on
			// the worker's (§10 Assign.lease_ms). lease_until stays because it
			// is what this ledger reaps against and what an operator reads.
			LeaseMs: uint64(LeaseTTL / time.Millisecond),
			Task: &fabricv0.Envelope{
				Id:         t.ID,
				Kind:       fabricv0.Kind_TASK,
				Capability: t.Capability,
				Scope:      t.Scope,
				SchemaFp:   t.RequestFP,
				TypeName:   t.RequestType,
				// §10's carrier, put back on the wire from the row Submit
				// wrote it into: this is where the submitter's trace crosses
				// to the node that will run the work.
				Trace:      t.Trace,
				Payload:    t.Request,
				PayloadRef: t.RequestRef,
				SentAt:     timestamppb.New(grant),
			},
			// Reserve and cap_attrs describe ONE instance. The worker runs the
			// model in cap_attrs, so the VRAM in Reserve has to be that model's
			// — sending the task's Submit-time estimate instead is a 30 GiB
			// load against a 4 GiB booking, which is the whole of Invariant XI.
			Reserve:             &fabricv0.Resources{Units: cd.need},
			CapAttrs:            cd.cp.GetAttrs(),
			CoordEpoch:          c.epoch,
			ReplyFp:             t.ReplyFP,
			RequestType:         t.RequestType,
			ReplyType:           t.ReplyType,
			CapabilityTimeoutMs: t.CapabilityTimeoutMS,
			ContractFp:          t.ContractFP,
			RunToken:            t.RunToken,
			// The advert generation this grant was placed against (the chosen
			// worker advert's boot id). The worker records it and rechecks its
			// own current generation before an effectful send, so a worker
			// reboot between placement and send cannot act under a stale
			// grant (advert-generation carry into assign).
			WorkerGeneration: cd.w.BootID,
		})
		if err != nil {
			return false, err
		}
		// Never wait past the pass's budget, however many candidates are left:
		// the point is a ceiling on the whole pass, and one blackholed worker
		// per queue would otherwise still add assignTimeout apiece.
		timeout := min(assignTimeout, time.Until(deadline))
		if timeout <= 0 {
			return false, nil
		}
		ackb, err := c.bus.Request(ctx, bus.SubjAssign(c.cell, cd.w.ID), b, timeout)
		if err != nil {
			// One bucket for every way the request itself failed: over NATS a
			// responder that answers nothing is indistinguishable from a slow
			// one (bus/bus.go on ErrNoReply), so splitting timeout from
			// no-responders here would report a difference the transport
			// cannot actually see.
			c.metrics.assigned.add(assignUnreachable, 1)
			c.log.Warn("fabric/sched: assign", "task", t.ID, "worker", cd.w.ID, "err", err)
			continue
		}
		var ack fabricv0.AssignAck
		if err := proto.Unmarshal(ackb, &ack); err != nil {
			c.metrics.assigned.add(assignMalformed, 1)
			c.log.Warn("fabric/sched: assign ack", "task", t.ID, "worker", cd.w.ID, "err", err)
			continue
		}
		if !ack.GetAccepted() || ack.GetTaskId() != t.ID {
			// The refusal carries a code (§10's AssignAck.error), so this is
			// the branch that says whether the worker's ledger was full, this
			// coordinator has been superseded, or the two disagree about the
			// capability. A full ledger and a fingerprint mismatch mean the
			// same thing here — try the next candidate.
			// ADMISSION_REJECTED is the designed race and not news: the
			// coordinator's view of a worker's ledger is one dispatch old, so
			// on a saturated fleet every candidate refuses once per task —
			// about one line per task in a batch — and the refusals that mean
			// something (a fingerprint mismatch, a superseded coordinator)
			// drown in them. Those keep Info.
			lvl := slog.LevelInfo
			if ack.GetError().GetCode() == "ADMISSION_REJECTED" {
				lvl = slog.LevelDebug
			}
			c.log.Log(ctx, lvl, "fabric/sched: assign refused", "task", t.ID, "worker", cd.w.ID,
				"code", ack.GetError().GetCode(), "reason", ack.GetReason())
			// The code, not the package sentinel: the root package imports
			// sched, so §4.2's vocabulary reaches here as a string, the same
			// way wireError writes it.
			if ack.GetError().GetCode() == "STALE_COORDINATOR" {
				c.metrics.assigned.add(assignStale, 1)
				// STALE_COORDINATOR does not. It is a worker asserting, from
				// the coord_epoch it read out of FABRIC_CELLS, that this
				// instance has been superseded (Invariant XV) — the strongest
				// signal placement can receive, and every other candidate will
				// refuse identically. Walking them costs the rest of the 2.5 s
				// budget to learn nothing.
				//
				// ponytail: the pass stops and cycle() logs it; nothing here
				// ends the process. Only the leadership lease can say whether
				// this coordinator is really deposed, and its renew loop
				// (§13.1) asks the KV that question on its own tick.
				return false, errSuperseded
			}
			// After the stale branch, not before it: a superseded coordinator
			// is one outcome, and counting it as a refusal too would make
			// fabric_assign_total sum to more than the attempts made.
			c.metrics.assigned.add(assignRefused, 1)
			continue
		}

		// LEASE only after the ACK, with the epoch the worker was told (§8).
		// Date the durable lease from the accepted ACK, not from the beginning
		// of the request round trip: a delayed worker would otherwise receive a
		// full worker-side TTL while the coordinator reaps it early. Persist the
		// selected physical node so node quotas survive worker-row expiry.
		bound := c.now()
		got, err := c.st.LeaseAt(bound, t.ID, cd.w.ID, cd.w.Node, bound.Add(LeaseTTL), cd.need)
		if errors.Is(err, store.ErrLeaseLost) {
			// The row moved between Eligible and here — a cancel. The worker
			// has already reserved, so it has to be told to let go.
			c.cancel(ctx, cd.w.ID, t.ID, epoch, "lease not granted")
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if got != epoch {
			// Unreachable with one writer and one cycle goroutine. If it ever
			// happens the worker is holding an epoch that fails every fenced
			// write, so say so and let the reaper clean up in one lease.
			c.log.Error("fabric/sched: epoch drift", "task", t.ID, "told", epoch, "granted", got)
			c.cancel(ctx, cd.w.ID, t.ID, epoch, "epoch drift")
			// Not placed: the worker holds an epoch that fails every fenced
			// write, so counting it against this worker's capacity would
			// reserve for an attempt that cannot commit.
			return false, nil
		}
		if p.reserved[cd.w.ID] == nil {
			p.reserved[cd.w.ID] = map[string]int64{}
		}
		res.Add(p.reserved[cd.w.ID], cd.need)
		nodeID := workerNode(cd.w)
		if p.nodeReserved[nodeID] == nil {
			p.nodeReserved[nodeID] = map[string]int64{}
		}
		res.Add(p.nodeReserved[nodeID], cd.need)
		p.running[cd.w.ID]++
		// Phase 7 decision side: one shadow-comparison window per real
		// placement, provider + contract chosen, baseline-only (scorer
		// version 0). Never re-ranks anything already leased.
		if c.pe != nil {
			c.pe.recordPlacement(bound, t.ID, t, cd, shadow)
		}
		c.metrics.assigned.add(assignPlaced, 1)
		return true, nil
	}
	return false, nil
}

func (c *Coordinator) cancel(ctx context.Context, worker, task string, epoch uint64, reason string) {
	b, err := proto.Marshal(&fabricv0.Cancel{
		TaskId: task, Epoch: epoch, Reason: reason, CoordEpoch: c.epoch,
	})
	if err != nil {
		return
	}
	if err := c.bus.Publish(ctx, bus.SubjCancel(c.cell, worker), b); err != nil {
		c.log.Warn("fabric/sched: cancel", "task", task, "worker", worker, "err", err)
	}
}

// score is §8's function. The terms are ordered by how much they cost when
// they are wrong: a cold model swap on omen is 40–60 s on a 5 s call, which is
// why residency dominates everything else put together.
func score(t *store.Task, cd candidate, reserved map[string]map[string]int64,
	running map[string]int64, maxCost float64) (s float64) {

	w := cd.w
	if cd.cp.GetAttrs()["loaded"] == "true" {
		s += 50
	} else if sec := swapCost(cd.cp); sec > 0 {
		// Cold is not one thing. §8.2 has the adapter advertise what evicting
		// costs precisely so the choice between two cold models is priced: a
		// 9 GB model that reloads in 10 s and a 40 GB one that takes 60 are
		// both "not resident", and scoring them equal sends a task to the
		// expensive one half the time. Capped at 15 so it can never invert
		// residency — a swap avoided always beats a cheaper swap taken.
		//
		// An instance that priced nothing takes unknownSwapCost and so
		// saturates this penalty, which is the honest reading of an advert
		// that did not say.
		s -= min(15*float64(sec)/60, 15)
	}
	s += 30 * localFrac(t.Inputs, w.Advert.GetCasBloom())
	if t.Scope != "" && strings.HasPrefix(t.Scope, w.Node) {
		s += 20
	}
	if mc := float64(w.Advert.GetMaxConcurrency()); mc > 0 {
		s -= 20 * float64(running[w.ID]) / mc
	}
	free := res.Sub(w.Total, reserved[w.ID])
	s -= 10 * (1 - res.Frac(free, w.Total, "vram_bytes"))
	if maxCost > 0 {
		s -= 25 * price(cd.cp) / maxCost
	}
	return s
}

// requiredNodeOfScope decodes the hard source-node pin a submitter encoded
// into a task's durable scope (worker.RequiredNodeScopePrefix + node, written
// by the root package's fabric.Node option). Any other scope value is the
// historical +20 preference and is not a pin; the mirror of this helper lives
// on the worker's assign side, and both reference the same exported prefix
// (FNDW5-02), so writer and parsers cannot drift.
func requiredNodeOfScope(scope string) (string, bool) {
	node, ok := strings.CutPrefix(scope, worker.RequiredNodeScopePrefix)
	if !ok || node == "" {
		return "", false
	}
	return node, true
}

// localFrac is §8's locality term: the fraction of a task's inputs the
// candidate already holds, read off the CAS summary in its advert (§11).
//
// A worker that publishes no summary scores 0 rather than 1: an old or
// object-less worker must not outrank one that actually holds the blobs. The
// filter's false positives cost one fetch and its guarantee is the one that
// matters — it never says no about something held — so a wrong answer here
// misplaces a task, it does not lose one.
func localFrac(inputs []string, bloom []byte) float64 {
	if len(inputs) == 0 || len(bloom) == 0 {
		return 0
	}
	var have int
	for _, a := range inputs {
		if object.BloomHas(bloom, a) {
			have++
		}
	}
	return float64(have) / float64(len(inputs))
}

// price is the candidate's advertised cost for this call, in micro-USD.
//
// ponytail: one call plus one unit. The task's own est_cost_micro is the same
// number for every candidate and so cannot order them, and the term only has
// to put free local hardware ahead of a metered API — the exact unit count
// would change the ranking only between two paid providers.
func price(c *fabricv0.Capability) float64 {
	return float64(c.GetCost().GetPerCallMicro() + c.GetCost().GetPerUnitMicro())
}

// CapOf is §8's w.cap: the capability with this exact name whose attributes
// satisfy the task's constraints. It is exported because the same predicate
// decides what Submit is allowed to submit against: a caller that asked for
// model=qwen3.6 and a placer that ignores attrs would disagree about which
// capability the task is for, and the task would be placed on a node that
// cannot serve it.
//
// A worker may advertise the same name several times — §15.1's mac offers two
// `llm.generate` models, and adapters/llamaswap offers one per model in
// llama-swap's config — so "the capability" is a choice, and a resident one is
// taken over a cold one. That is §8.1's rule applied where the entry is picked
// rather than after: score() reads `loaded` off whatever CapOf returned, so
// taking the first match made residency a function of the order the adapter
// happened to build its advert in, and a node with a resident model could score
// as cold and lose the placement to a node that has to swap for 40-60 s.
//
// When nothing matching is resident the cheapest reload wins, on the same
// advertised swap_cost_s score() prices a cold candidate with. assign() takes
// ONE instance per worker, so score() only ever compares across workers — and
// on omen every model is behind one llama-swap, which means the choice between
// two cold models is made here or nowhere. Config order was deciding a 60 s
// reload against a 10 s one.
//
// fits, when non-nil, is the caller's feasibility test, and it is applied
// BEFORE the preference rather than after: placement's filter is per instance
// (free capacity, the queue quota, the request fingerprint), so choosing the
// resident model and then discovering it does not fit discarded the worker
// along with the sibling instance that did.
//
// ponytail: `loaded` then `swap_cost_s`, over what fits. Scoring every matching
// entry needs the locality and load terms per entry, which is a rewrite of
// assign() for a case that does not exist yet.
func CapOf(ad *fabricv0.Advert, name string, want map[string]string,
	fits func(*fabricv0.Capability) bool) *fabricv0.Capability {

	var found *fabricv0.Capability
	for _, c := range ad.GetCaps() {
		if c.GetName() != name || !AttrsMatch(c.GetAttrs(), want) {
			continue
		}
		if fits != nil && !fits(c) {
			continue
		}
		if c.GetAttrs()["loaded"] == "true" {
			return c
		}
		if found == nil || swapCost(c) < swapCost(found) {
			found = c
		}
	}
	return found
}

// unknownSwapCost is what an instance that priced no reload is charged: §8.1's
// upper bound for a cold swap on omen, because "nobody told us" is not the same
// claim as "free". Reading it as 0 made the advert that gave placement the
// least information win every cold contest — on this machine llama-swap prices
// 4 of 7 models, so the three unpriced ones beat an honestly declared 10 s.
const unknownSwapCost = 60

// swapCost is the advertised seconds to make this instance resident.
func swapCost(c *fabricv0.Capability) int {
	sec, err := strconv.Atoi(c.GetAttrs()["swap_cost_s"])
	if err != nil || sec < 0 {
		return unknownSwapCost
	}
	return sec
}

// underQuota is §7's ceiling asked about one candidate instance: only the keys
// the quota names, because a quota_json that is silent about a key is unbounded
// on it (a `vram_bytes` ceiling must not read a reserved cpu_milli as an
// overdraft), and a nil quota is unbounded on everything.
func underQuota(quota, used, need map[string]int64) bool {
	for k, lim := range quota {
		if used[k] < 0 || need[k] < 0 || used[k] > lim || need[k] > lim-used[k] {
			return false
		}
	}
	return true
}

// AttrsMatch is "exact or >=" (§8): a string constraint must match exactly, a
// numeric one is a floor, which is what makes Needs("vram_gb","24") mean at
// least 24 rather than exactly 24.
func AttrsMatch(have, want map[string]string) bool {
	for k, v := range want {
		h, ok := have[k]
		if !ok {
			return false
		}
		if h == v {
			continue
		}
		hv, herr := strconv.ParseFloat(h, 64)
		wv, werr := strconv.ParseFloat(v, 64)
		if herr == nil && werr == nil && hv >= wv {
			continue
		}
		return false
	}
	return true
}
