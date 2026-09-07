package sched

// Node drain (Phase 8 seed): the operator half of maintenance. A drain asks
// that a node stop taking NEW work while what it already holds drains to a
// safe point — bounded completion (leases and deadlines do the bounding),
// checkpointed eligible runs (existing resume machinery), bounded on-node
// sessions closed with their binding leases released exactly once, and only
// CONFIRMED resources released (a lease is released only when ResolveLease
// still reports it held). Re-admission after a completed drain requires fresh
// observation: a worker process whose boot id was not present when the drain
// ran, i.e. the node actually restarted and re-observed itself.
//
// Where the fence lives, and why that is honest:
//
//   - The coordinator's ledger is memory, exactly like quarantine. Placement
//     consults it every cycle, so no new Assign reaches the node while the
//     drain stands.
//   - A worker that is told to drain (worker.Drain) writes Draining=true into
//     its own durable row; placement refuses draining rows from the table
//     alone, so a coordinator that restarts mid-drain re-derives that fence
//     from the store (reconcileDrains) — restart does not silently re-admit a
//     node whose workers are draining. The ledger is rebuilt for status and
//     completion.
//   - A coordinator-initiated drain fence is coordinator memory: a live worker
//     overwrites any coordinator-written row at its next heartbeat, so the
//     coordinator never forges a worker row. The runbook for coordinator
//     replacement re-issues drains (DrainNode is idempotent), and a real
//     maintenance drain couples the coordinator call with stopping the node's
//     workers — which is the durable half.

import (
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// ErrDrainNeedsFreshObservation is the rejoin gate's refusal: a drained node
// rejoins only after a worker process that was not present when the drain ran
// has observed the node afresh (a new boot id, non-draining).
var ErrDrainNeedsFreshObservation = errors.New("fabric/sched: node is drained; rejoin requires a fresh worker observation (new boot id after the drain)")

// ErrNodeNotDraining is returned when RejoinNode names a node the coordinator
// has no drain record for.
var ErrNodeNotDraining = errors.New("fabric/sched: node is not draining")

// DrainPhase is where a node drain stands.
type DrainPhase string

const (
	// DrainPhaseDraining means the fence is up and the coordinator is still
	// waiting on work the node held when the drain began (bounded by leases
	// and deadlines) or on sessions bound to the node.
	DrainPhaseDraining DrainPhase = "draining"
	// DrainPhaseDrained means the node holds no leased/running work and its
	// on-node sessions are closed; the fence stays until a fresh worker
	// observation rejoins the node.
	DrainPhaseDrained DrainPhase = "drained"
)

// NodeDrain is one node's drain record, as the status surface reads it.
type NodeDrain struct {
	Node     string
	Phase    DrainPhase
	Since    time.Time
	DoneAt   time.Time // zero until the drain completes
	Rejoined bool      // fresh observation seen; admission resumed
	// Boots is the set of worker boot ids present when the drain was
	// requested. Rejoin requires a worker whose boot is not in this set.
	Boots map[string]bool
	// SessionsClosed and LeasesReleased are the drain's own totals, so an
	// operator can see that closure happened exactly once.
	SessionsClosed int
	LeasesReleased int
}

type drainEntry struct {
	node           string
	since          time.Time
	doneAt         time.Time
	rejoined       bool
	boots          map[string]bool
	sessionsClosed int
	leasesReleased int
	// rowless marks an entry re-derived from the workers table (all workers
	// draining) rather than from a durable operator marker. Such entries are
	// re-derived from worker rows on every boot and are never persisted; the
	// durable half of the all-workers-draining fence is the workers table.
	rowless bool
}

// drainsMu guards the coordinator's drain ledger. The ledger is read by the
// placement fence on the cycle goroutine and written by the operator surface
// off it, so unlike quarantine (cycle-only) it takes a lock.
type drainLedger struct {
	mu      sync.Mutex
	entries map[string]*drainEntry
}

// DrainNode asks the coordinator to drain one node. Idempotent: a second call
// for the same node returns the existing record. It fences the node's workers
// in the placement pass and lets bounded completion run; drainStep in the
// cycle moves the record to drained once the node holds nothing. A node with
// no live workers and no held work drains immediately (offline drain completes
// without stuck state).
func (c *Coordinator) DrainNode(now time.Time, node string) (NodeDrain, error) {
	if node == "" {
		return NodeDrain{}, errors.New("fabric/sched: drain needs a node")
	}
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	if e, ok := c.drains.entries[node]; ok && !e.rejoined {
		return c.drainViewLocked(e), nil
	}
	e := &drainEntry{node: node, since: now, boots: map[string]bool{}}
	ws, err := c.st.Workers()
	if err != nil {
		return NodeDrain{}, err
	}
	for _, w := range ws {
		if store.NodeOf(w.ID) != node && w.Node != node {
			continue
		}
		e.boots[w.BootID] = true
	}
	// Persist the operator drain BEFORE fencing in memory: an operator drain
	// whose marker cannot be written durably must fail rather than look fenced
	// and silently disappear on a coordinator restart (FNDW11-01).
	if err := c.persistDrainLocked(now, e); err != nil {
		return NodeDrain{}, err
	}
	c.drains.entries[node] = e
	c.drainAdvanceLocked(now, e, nil)
	return c.drainViewLocked(e), nil
}

// persistDrainLocked journals the entry's durable marker row (state draining,
// drained once doneAt is set, rejoined once a fresh observation cleared the
// fence). Rowless (worker-derived) entries are never persisted — their
// durable half is the workers table itself.
func (c *Coordinator) persistDrainLocked(now time.Time, e *drainEntry) error {
	if e.rowless {
		return nil
	}
	state := store.NodeDrainStateDraining
	if e.rejoined {
		state = store.NodeDrainStateRejoined
	} else if !e.doneAt.IsZero() {
		state = store.NodeDrainStateDrained
	}
	boots := make([]string, 0, len(e.boots))
	for b := range e.boots {
		boots = append(boots, b)
	}
	sort.Strings(boots)
	var doneMS int64
	if !e.doneAt.IsZero() {
		doneMS = e.doneAt.UnixMilli()
	}
	return c.st.UpsertNodeDrain(now, e.node, state, e.since.UnixMilli(), doneMS,
		boots, e.sessionsClosed, e.leasesReleased)
}

// restoreDrains re-fences nodes whose OPERATOR drain marker survived a
// coordinator restart: every journaled node_drains row becomes a ledger entry
// (unless one already exists in this lifetime — memory is authoritative once
// a drain is live). Called before placement so a restarted coordinator cannot
// re-admit an operator-drained node on the first cycle (FNDW11-01). Rowless
// worker-derived fences need no restore: reconcileDrains re-derives them from
// the workers table each boot.
func (c *Coordinator) restoreDrains(now time.Time) {
	rows, err := c.st.ListNodeDrains()
	if err != nil {
		// Fail closed for the fence: leave placement as the only protection
		// (worker Draining rows still fence the all-workers case). Logging
		// without fencing operator drains would silently re-admit them, so the
		// coordinator refuses to place nothing here — restore is retried next
		// cycle, and while the store is broken no new Assign can be durable
		// either. Log loudly.
		c.log.Error("fabric/sched: restore drains: read failed", "err", err)
		return
	}
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	for _, r := range rows {
		if _, ok := c.drains.entries[r.Node]; ok {
			continue // live entry is authoritative
		}
		e := &drainEntry{
			node:           r.Node,
			since:          time.UnixMilli(r.SinceMS),
			boots:          map[string]bool{},
			sessionsClosed: r.SessionsClosed,
			leasesReleased: r.LeasesReleased,
		}
		if r.DoneMS != 0 {
			e.doneAt = time.UnixMilli(r.DoneMS)
		}
		if r.State == store.NodeDrainStateRejoined {
			e.rejoined = true
		}
		for _, b := range r.Boots {
			e.boots[b] = true
		}
		c.drains.entries[r.Node] = e
	}
}

// drainStep advances every drain record. Called from the cycle after
// placement, so the fence has already been consulted this pass. A node is
// drained when no leased/running task is attributed to it and every on-node
// session bound to it is closed (its job terminal or gone). Draining never
// cancels: running work finishes or is reaped by the normal machinery; the
// node simply is not offered anything new meanwhile. Completed drains are
// re-checked here for a fresh observation, so a node that restarted after
// draining rejoins on the same cycle the new worker is seen.
func (c *Coordinator) drainStep(now time.Time) {
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	// One read of the workers table for the whole step, and only when a
	// completed-not-rejoined drain exists or a drain may complete this pass.
	needWorkers := false
	for _, e := range c.drains.entries {
		if !e.rejoined && (!e.doneAt.IsZero() || !c.nodeStillHoldsWorkLocked(e.node)) {
			needWorkers = true
			break
		}
	}
	var ws []*store.Worker
	if needWorkers {
		if list, err := c.st.Workers(); err == nil {
			ws = list
		}
	}
	for _, e := range c.drains.entries {
		if e.rejoined {
			continue
		}
		c.drainAdvanceLocked(now, e, ws)
	}
}

// drainAdvanceLocked moves one drain forward. When the node no longer holds
// leased/running work, its on-node sessions are closed (each binding lease
// released exactly once), the drain completes, and a fresh non-draining worker
// boot (if one already exists) rejoins immediately.
func (c *Coordinator) drainAdvanceLocked(now time.Time, e *drainEntry, ws []*store.Worker) {
	if c.nodeStillHoldsWorkLocked(e.node) {
		return
	}
	// Work is gone. Close every on-node session bound to this node; the
	// teardown releases each binding lease exactly once (already-released
	// leases are skipped by the store authority) and journals TEARDOWN rows.
	for _, sid := range c.sessionsOnNodeLocked(e.node) {
		released, err := c.TeardownOnNodeSession(now, sid)
		if err != nil {
			if errors.Is(err, ErrOnNodeNotBound) {
				continue
			}
			// Leave the drain in progress; the next cycle retries. Teardown is
			// idempotent per binding lease, so a retry is safe.
			return
		}
		e.leasesReleased += released
		e.sessionsClosed++
	}
	if e.doneAt.IsZero() {
		e.doneAt = now
	}
	// Persist the completed (drained) marker before rejoin evaluation, so a
	// crash between completion and rejoin still restores a drained fence.
	if err := c.persistDrainLocked(now, e); err != nil {
		// The fence stands in memory; persistence is retried next cycle. A
		// completed-but-unpersisted drain loses only its durable drained
		// marker on a crash — the node was already empty, so re-running the
		// drain after restart is safe (idempotent teardown).
		c.log.Error("fabric/sched: persist drained marker", "node", e.node, "err", err)
	}
	// Fresh observation present already (a node that drained while its
	// replacement worker was coming up): rejoin.
	c.maybeRejoinFromLocked(now, e, ws)
}

// nodeStillHoldsWorkLocked reports whether any leased/running task is
// attributed to the node. ReservedByNode keys leased/running rows by the
// durable lease_node, which survives worker-row pruning — the authoritative
// "where did this run" answer. The node key is present exactly when a
// leased/running row with a reserved set is attributed to it, so presence
// alone means the drain must wait.
func (c *Coordinator) nodeStillHoldsWorkLocked(node string) bool {
	byNode, err := c.st.ReservedByNode()
	if err != nil {
		return true // on a read error, do not declare the node drained
	}
	_, ok := byNode[node]
	return ok
}

// sessionsOnNodeLocked lists session ids whose manifest is bound to this node:
// the on-node source is the drained node, or a binding entity lives on it.
func (c *Coordinator) sessionsOnNodeLocked(node string) []string {
	var out []string
	for _, s := range c.allSessions() {
		m := s.manifest
		if m.SourceNode == node {
			out = append(out, m.SessionID)
			continue
		}
		for _, b := range m.Bindings {
			if b.EntityID == node || (len(b.EntityID) > len(node) && b.EntityID[:len(node)+1] == node+".") {
				out = append(out, m.SessionID)
				break
			}
		}
	}
	return out
}

// maybeRejoinLocked clears the fence when the node now presents a worker whose
// boot id was not draining at drain time and who is not itself draining — a
// restart is a fresh process that re-observed the node.
func (c *Coordinator) maybeRejoinFromLocked(now time.Time, e *drainEntry, ws []*store.Worker) {
	if e.rejoined || e.doneAt.IsZero() {
		return
	}
	if ws == nil {
		if list, err := c.st.Workers(); err == nil {
			ws = list
		} else {
			return
		}
	}
	for _, w := range ws {
		if store.NodeOf(w.ID) != e.node && w.Node != e.node {
			continue
		}
		if !e.boots[w.BootID] && !w.Draining {
			e.rejoined = true
			// Journal the rejoined marker so a restart does not re-fence a
			// node the operator already cleared. Best-effort: a failure only
			// leaves the stale marker, which restoreDrains recreates as
			// drained; a fresh rejoin observation then clears it again.
			if err := c.persistDrainLocked(now, e); err != nil {
				c.log.Error("fabric/sched: persist rejoin", "node", e.node, "err", err)
			}
			return
		}
	}
}

// RejoinNode rejoins a drained node once a fresh observation exists: the
// node's current workers must include a non-draining boot id that was NOT
// present when the drain ran. It exists for the operator who wants to verify
// the rejoin decision by hand; drainStep already rejoins automatically when
// the fresh worker is observed.
func (c *Coordinator) RejoinNode(now time.Time, node string) (NodeDrain, error) {
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	e, ok := c.drains.entries[node]
	if !ok {
		return NodeDrain{}, ErrNodeNotDraining
	}
	if e.rejoined {
		return c.drainViewLocked(e), nil
	}
	if e.doneAt.IsZero() {
		return c.drainViewLocked(e), ErrDrainNeedsFreshObservation
	}
	c.maybeRejoinFromLocked(now, e, nil)
	if !e.rejoined {
		return c.drainViewLocked(e), ErrDrainNeedsFreshObservation
	}
	return c.drainViewLocked(e), nil
}

// drainingNode is the placement fence: true when a node's drain has not been
// rejoined. Called by the cycle's placement pass.
func (c *Coordinator) drainingNode(node string) bool {
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	e := c.drains.entries[node]
	return e != nil && !e.rejoined
}

// reconcileDrains re-derives the ledger from the durable workers table: a node
// whose live worker rows are ALL draining is recorded as draining, so a
// coordinator that restarted mid-drain keeps the node fenced and can finish
// closing its sessions. A single draining worker is a worker leaving, not a
// node leaving — the row-level w.Draining skip already handles that, and
// fencing the whole node on one worker's shutdown would strand the node's
// other workers for a drain the operator never asked for. It never downgrades
// a completed drain.
func (c *Coordinator) reconcileDrains(now time.Time) {
	ws, err := c.st.Workers()
	if err != nil {
		return
	}
	draining := map[string]int{}
	healthy := map[string]bool{}
	for _, w := range ws {
		node := w.Node
		if node == "" {
			node = store.NodeOf(w.ID)
		}
		if node == "" {
			continue
		}
		if w.Draining {
			draining[node]++
		} else {
			healthy[node] = true
		}
	}
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	for node, n := range draining {
		if n == 0 || healthy[node] {
			continue
		}
		if _, ok := c.drains.entries[node]; ok {
			// An existing entry is authoritative: an operator drain (durable
			// marker, boots snapshot from drain time) must not have its boots
			// or phase overwritten by worker-row derivation, and a worker-
			// derived entry from an earlier cycle is already current.
			continue
		}
		e := &drainEntry{node: node, since: now, boots: map[string]bool{}, rowless: true}
		c.drains.entries[node] = e
		for _, w := range ws {
			n := w.Node
			if n == "" {
				n = store.NodeOf(w.ID)
			}
			if n == node {
				e.boots[w.BootID] = true
			}
		}
		if !c.nodeStillHoldsWorkLocked(node) {
			e.doneAt = now
		}
	}
}

func (c *Coordinator) drainViewLocked(e *drainEntry) NodeDrain {
	v := NodeDrain{
		Node: e.node, Phase: DrainPhaseDraining, Since: e.since,
		DoneAt: e.doneAt, Rejoined: e.rejoined, Boots: e.boots,
		SessionsClosed: e.sessionsClosed, LeasesReleased: e.leasesReleased,
	}
	if !e.doneAt.IsZero() {
		v.Phase = DrainPhaseDrained
	}
	return v
}

// DrainStatus returns every node drain record, for the Phase-8 status surface.
func (c *Coordinator) DrainStatus() []NodeDrain {
	c.drains.mu.Lock()
	defer c.drains.mu.Unlock()
	out := make([]NodeDrain, 0, len(c.drains.entries))
	for _, e := range c.drains.entries {
		out = append(out, c.drainViewLocked(e))
	}
	return out
}

// NodeDrained reports whether node is currently fenced by a drain (draining or
// drained but not yet rejoined).
func (c *Coordinator) NodeDrained(node string) bool { return c.drainingNode(node) }
