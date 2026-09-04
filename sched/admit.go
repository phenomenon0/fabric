package sched

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/phenomenon0/fabric/internal/res"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// admitBatch is how many pending tasks one queue is offered per cycle. The
// cycle runs every 5 s and each admitted task still has to survive placement,
// so a bigger batch only makes one queue's admission hold the goroutine longer.
const admitBatch = 64

// retryAfterMs is what an ADMISSION_REJECTED tells the caller to wait: one
// admission cycle. Unlike BUDGET_EXCEEDED, whose window reset is a time the
// store can name, "max_running" and "quota exhausted" are released by another
// task finishing, which nothing can predict — so the honest answer is "ask
// again when admission next runs", and admission next runs on the tick.
const retryAfterMs = uint32(CycleEvery / time.Millisecond)

// admit is §5.1's pending → eligible edge: the queue's own gate, before any
// worker is involved. A task that does not pass keeps its reason in error_json
// while it waits (Invariant VIII — a task stuck for a policy reason says which
// one), and ADMIT clears that reason when it finally goes through.
//
// A task whose §4 Deadline has already passed is finalized before any of that,
// because admitting it would spend budget and a placement round trip on work
// whose answer is already too late to use.
//
// One queue's failure does not stop the others: the queues are independent
// policy domains (§7), and a store error while admitting `batch` is no reason
// for `interactive` to stop admitting for the rest of the process's life.
func (c *Coordinator) admit(now time.Time) error {
	if ids, err := c.st.ExpireDeadlines(now); err != nil {
		c.log.Error("fabric/sched: expire deadlines", "err", err)
	} else if len(ids) > 0 {
		c.log.Info("fabric/sched: deadline expired", "n", len(ids))
	}
	queues, err := c.st.Queues()
	if err != nil {
		return err
	}
	workers, err := c.st.Workers()
	if err != nil {
		return err
	}
	reserved, err := c.st.ReservedByWorker()
	if err != nil {
		return err
	}
	reservedNodes, err := c.st.ReservedByNode()
	if err != nil {
		return err
	}
	view := &admissionView{
		workers: workers, workerReserved: reserved, nodeReserved: reservedNodes,
		nodeTotal: resourcesByNode(now, workers), nodeAdvertisedFree: freeByNode(now, workers),
		unplaced: map[string]map[string]int64{}, seeded: map[string]bool{}, blocked: map[string]bool{},
	}
	// Seed every queue before admitting any of them. Otherwise an existing
	// eligible task in a queue with no new pending rows would disappear from a
	// later queue's view of the same physical node for this cycle.
	for _, q := range queues {
		if q.Quota == nil {
			continue
		}
		_, eligible, _, err := c.st.Counts(q.ID)
		if err != nil {
			return err
		}
		if err := c.seedEligible(now, q, eligible, view); err != nil {
			return err
		}
	}
	var firstErr error
	for _, q := range queues {
		if err := c.admitQueue(now, q, view); err != nil {
			c.log.Error("fabric/sched: admit queue", "queue", q.ID, "err", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// admissionView is the cycle's per-node resource picture. It starts with the
// ledger's real leased/running reservations and gains a provisional booking
// for each task admitted earlier in this pass. The provisional booking keeps a
// queue's head from being overtaken before placement while avoiding the old
// fleet-wide sum that made an idle second GPU unusable.
type admissionView struct {
	workers            []*store.Worker
	workerReserved     map[string]map[string]int64
	nodeReserved       map[string]map[string]int64
	nodeTotal          map[string]map[string]int64
	nodeAdvertisedFree map[string]map[string]int64
	unplaced           map[string]map[string]int64
	seeded             map[string]bool
	blocked            map[string]bool
}

// admitQueue offers one queue's pending head to §7's gates. A queue quota is
// checked against every compatible candidate node, using the same selected
// capability instance and res.Max(task, instance) reservation as placement.
// Reservations from every queue count on that node because they draw from the
// same physical resource; reservations on another node do not.
func (c *Coordinator) admitQueue(now time.Time, q store.Queue, view *admissionView) error {
	active, eligible, pending, err := c.st.Counts(q.ID)
	if err != nil || pending == 0 {
		return err
	}
	cands, err := c.st.Pending(now, q.ID, admitBatch)
	if err != nil || len(cands) == 0 {
		return err
	}
	if q.Quota != nil {
		if err := c.seedEligible(now, q, eligible, view); err != nil {
			return err
		}
	}

	slots := int64(len(cands))
	if q.MaxRunning != nil {
		slots = *q.MaxRunning - active - eligible
	}
	quotaHeadHeld := view.blocked[q.ID]
	for _, t := range cands {
		// Rows from before the contract columns existed are resolved against a
		// live advert below. A row with only some of the new fields is neither a
		// safe legacy row nor a current row, so keep it visible with a permanent
		// schema refusal instead of admitting work placement can never dispatch.
		if !taskContractFieldsValid(t) {
			if err := c.st.Hold(now, t.ID, &fabricv0.Error{
				Code: "SCHEMA_MISMATCH", Retryable: false,
				Message: "task capability contract is partially populated; resubmit it against a current provider",
			}); err != nil {
				return err
			}
			continue
		}
		var reservationWorker string
		var reservationNode string
		var reservationNeed map[string]int64
		reservationUnplaced := false
		if slots <= 0 {
			// Every held task gets its reason, not just the first one over the
			// line: Invariant VIII is "a task stuck for a policy reason says
			// which one", and returning here left the rest of the batch
			// pending with an empty error_json and nothing to explain them.
			if err := c.st.Hold(now, t.ID, &fabricv0.Error{
				Code: "ADMISSION_REJECTED", Retryable: true,
				RetryAfterMs: retryAfterMs,
				Message:      "queue " + q.ID + " is at max_running",
			}); err != nil {
				return err
			}
			continue
		}
		if q.Quota != nil {
			if quotaHeadHeld {
				if err := c.st.Hold(now, t.ID, &fabricv0.Error{
					Code: "ADMISSION_REJECTED", Retryable: true,
					RetryAfterMs: retryAfterMs,
					Message:      "an older task in queue " + q.ID + " is waiting for quota",
				}); err != nil {
					return err
				}
				continue
			}
			impossible := false
			for _, k := range sortedResourceKeys(q.Quota) {
				lim := q.Quota[k]
				if t.Requires[k] > lim {
					if err := c.st.Hold(now, t.ID, &fabricv0.Error{
						Code: "ADMISSION_REJECTED", Retryable: false,
						Message: "task requirement exceeds queue quota on " + k,
					}); err != nil {
						return err
					}
					impossible = true
					break
				}
			}
			if impossible {
				quotaHeadHeld = true
				continue
			}
			possible, workerID, node, need, blockedKey, err := c.quotaCandidate(now, t, q.Quota, view)
			if err != nil {
				return err
			}
			if possible && node == "" {
				if blockedKey == "" {
					blockedKey = "declared resources"
				}
				if err := c.st.Hold(now, t.ID, &fabricv0.Error{
					Code: "ADMISSION_REJECTED", Retryable: true,
					RetryAfterMs: retryAfterMs,
					Message:      "queue " + q.ID + " has no candidate node within its quota on " + blockedKey,
				}); err != nil {
					return err
				}
				quotaHeadHeld = true
				continue
			}
			// With no currently compatible worker this is not a quota refusal.
			// It still owns a provisional slice of this queue's quota, so an
			// absent provider cannot turn an unbounded backlog eligible.
			if !possible {
				need = t.Requires
				if !underQuota(q.Quota, view.unplaced[q.ID], need) {
					blockedKey = exceededQuotaKey(q.Quota, view.unplaced[q.ID], need)
					if err := c.st.Hold(now, t.ID, &fabricv0.Error{
						Code: "ADMISSION_REJECTED", Retryable: true,
						RetryAfterMs: retryAfterMs,
						Message:      "queue " + q.ID + " has no room in its unplaced quota on " + blockedKey,
					}); err != nil {
						return err
					}
					quotaHeadHeld = true
					continue
				}
				reservationUnplaced = true
			} else {
				reservationWorker = workerID
				reservationNode = node
			}
			reservationNeed = need
		}
		// Budget last: it is the only check that mutates, and a task rejected
		// by an earlier check must not have spent anything.
		//
		// Charged once per task, on its first admission. A retry re-enters
		// through pending (§5.1) so max_running and the quota apply to it
		// again — those are about what is in flight right now — but the money
		// is not: §8.5 is a budget for work, and a task that failed and came
		// back is the same work. Charging per attempt let three attempts of one
		// task exhaust a window sized for three tasks, and the correction from
		// Complete.cost_micro subtracts one estimate, not three.
		if t.Attempt == 0 {
			ok, retryAfter, err := c.st.SpendTask(now, t.ID)
			if err != nil {
				return err
			}
			if !ok {
				if err := c.st.Hold(now, t.ID, &fabricv0.Error{
					Code: "BUDGET_EXCEEDED", Retryable: true,
					RetryAfterMs: uint32(retryAfter.Milliseconds()),
					Message:      "queue " + q.ID + " budget exhausted for this window",
				}); err != nil {
					return err
				}
				continue
			}
		}
		admitted, err := c.st.Admit(now, t.ID)
		if err != nil {
			return err
		}
		if !admitted {
			// The row moved after Pending read it — cancelled, or its deadline
			// expired in the statement above. Give the estimate back: nothing
			// will run, so nothing should be billed.
			if t.Attempt == 0 {
				if err := c.st.RefundTask(t.ID); err != nil {
					return err
				}
			}
			continue
		}
		if q.Quota != nil {
			if reservationNode != "" {
				if err := reserveAdmission(view.workerReserved, reservationWorker, reservationNeed); err != nil {
					return err
				}
				if err := reserveAdmission(view.nodeReserved, reservationNode, reservationNeed); err != nil {
					return err
				}
			} else if reservationUnplaced {
				if err := reserveAdmission(view.unplaced, q.ID, reservationNeed); err != nil {
					return err
				}
			}
		}
		slots--
	}
	return nil
}

// seedEligible gives tasks admitted by an earlier cycle provisional homes
// before considering newer pending work. If an older eligible task no longer
// fits any candidate's quota, it holds the queue head for this pass.
func (c *Coordinator) seedEligible(now time.Time, q store.Queue, eligible int64, view *admissionView) error {
	if view.seeded[q.ID] {
		return nil
	}
	view.seeded[q.ID] = true
	limit := admitBatch
	if eligible < int64(limit) {
		limit = int(eligible)
	}
	if limit <= 0 {
		return nil
	}
	tasks, err := c.st.Eligible(q.ID, limit)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if !taskContractFieldsValid(t) {
			if err := c.st.HoldEligible(now, t.ID, &fabricv0.Error{
				Code: "SCHEMA_MISMATCH", Retryable: false,
				Message: "task capability contract is partially populated; resubmit it against a current provider",
			}); err != nil {
				return err
			}
			view.blocked[q.ID] = true
			continue
		}
		possible, workerID, node, need, _, err := c.quotaCandidate(now, t, q.Quota, view)
		if err != nil {
			return err
		}
		switch {
		case possible && node == "":
			view.blocked[q.ID] = true
			return nil
		case node != "":
			if err := reserveAdmission(view.workerReserved, workerID, need); err != nil {
				return err
			}
			if err := reserveAdmission(view.nodeReserved, node, need); err != nil {
				return err
			}
		default:
			need = t.Requires
			if !underQuota(q.Quota, view.unplaced[q.ID], need) {
				view.blocked[q.ID] = true
				return nil
			}
			if err := reserveAdmission(view.unplaced, q.ID, need); err != nil {
				return err
			}
		}
	}
	// Eligible() is deliberately bounded, so a very deep queue cannot turn one
	// admission cycle into an unbounded scan. When rows remain beyond that
	// bound, conservatively hold newer pending work: those unseen older rows
	// already own the queue's place, and ignoring them could overbook its quota.
	if eligible > int64(len(tasks)) {
		view.blocked[q.ID] = true
	}
	return nil
}

// quotaCandidate returns whether any live worker has a compatible capability,
// and, when one fits, the node and exact reservation to book provisionally.
// Preference is given to a node with physical room now; a quota-fitting full
// node remains a valid reservation because the eligible head owns its place
// until existing work releases capacity.
func (c *Coordinator) quotaCandidate(now time.Time, t *store.Task, quota map[string]int64,
	view *admissionView) (possible bool, workerID, node string, need map[string]int64, blockedKey string, err error) {
	var fallbackWorker string
	var fallbackNode string
	var fallbackNeed map[string]int64
	for _, w := range view.workers {
		if w.Draining || now.Sub(w.LastHeartbeat) > WorkerDeadAfter {
			continue
		}
		contractOK := func(cp *fabricv0.Capability) bool {
			return taskCapabilityMatches(t, cp)
		}
		if CapOf(w.Advert, t.Capability, t.Attrs, contractOK) == nil {
			continue
		}
		possible = true
		nodeID := workerNode(w)
		cp := CapOf(w.Advert, t.Capability, t.Attrs, func(cp *fabricv0.Capability) bool {
			if !contractOK(cp) {
				return false
			}
			candidateNeed := res.Max(t.Requires, cp.GetRequires().GetUnits())
			if !underQuota(quota, view.nodeReserved[nodeID], candidateNeed) {
				if blockedKey == "" {
					blockedKey = exceededQuotaKey(quota, view.nodeReserved[nodeID], candidateNeed)
				}
				return false
			}
			return true
		})
		if cp == nil {
			continue
		}
		candidateNeed := res.Max(t.Requires, cp.GetRequires().GetUnits())
		if err := canReserveAdmission(view.workerReserved[w.ID], candidateNeed); err != nil {
			return false, "", "", nil, "", err
		}
		if err := canReserveAdmission(view.nodeReserved[nodeID], candidateNeed); err != nil {
			return false, "", "", nil, "", err
		}
		if fallbackNode == "" {
			fallbackWorker, fallbackNode, fallbackNeed = w.ID, nodeID, candidateNeed
		}
		workerFree := res.Sub(w.Total, view.workerReserved[w.ID])
		nodeFree := res.Sub(view.nodeTotal[nodeID], view.nodeReserved[nodeID])
		nodeFree = conservativeFree(nodeFree, view.nodeAdvertisedFree[nodeID])
		if res.Fits(workerFree, candidateNeed) && res.Fits(nodeFree, candidateNeed) {
			return true, w.ID, nodeID, candidateNeed, "", nil
		}
	}
	return possible, fallbackWorker, fallbackNode, fallbackNeed, blockedKey, nil
}

// workerNode is the physical quota domain. Older adverts may not have carried
// Node, so their worker identity is the only safe non-empty fallback.
func workerNode(w *store.Worker) string {
	if w.Node != "" {
		return w.Node
	}
	return w.ID
}

// resourcesByNode treats each worker's Total as a report of its physical
// node, not capacity created by starting another adapter process. Taking the
// per-key maximum preserves heterogeneous workers (one may report GPU, another
// CPU) while preventing two workers that both report the same 24 GiB GPU from
// turning it into 48 GiB in the coordinator's view.
func resourcesByNode(now time.Time, workers []*store.Worker) map[string]map[string]int64 {
	byNode := make(map[string]map[string]int64)
	for _, w := range workers {
		// Stale adverts are retained for diagnostics beyond WorkerDeadAfter, but
		// they cannot create physical capacity. A dead process that once reported
		// a larger GPU must not inflate the ceiling used by today's live workers.
		if w.Draining || now.Sub(w.LastHeartbeat) > WorkerDeadAfter {
			continue
		}
		node := workerNode(w)
		if byNode[node] == nil {
			byNode[node] = make(map[string]int64)
		}
		for k, n := range w.Total {
			if n > byNode[node][k] {
				byNode[node][k] = n
			}
		}
	}
	return byNode
}

// freeByNode is a conservative physical signal from independent worker
// processes sharing one machine. A reaped task disappears from the durable
// reservation ledger immediately, but an uncooperative handler remains in its
// worker's local ledger and heartbeat Free. Taking the per-key minimum keeps a
// sibling process from reusing that resource until the old process reports it
// free.
func freeByNode(now time.Time, workers []*store.Worker) map[string]map[string]int64 {
	byNode := make(map[string]map[string]int64)
	seen := make(map[string]map[string]bool)
	for _, w := range workers {
		if now.Sub(w.LastHeartbeat) > WorkerDeadAfter || w.Advert == nil {
			continue
		}
		node := workerNode(w)
		if byNode[node] == nil {
			byNode[node] = make(map[string]int64)
			seen[node] = make(map[string]bool)
		}
		free := w.Advert.GetFree().GetUnits()
		for key, total := range w.Total {
			available := total
			if w.Advert.GetFree() != nil {
				available = free[key]
			}
			if available < 0 {
				available = 0
			}
			if available > total {
				available = total
			}
			if !seen[node][key] || available < byNode[node][key] {
				byNode[node][key] = available
				seen[node][key] = true
			}
		}
	}
	return byNode
}

func conservativeFree(computed, advertised map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(computed))
	for key, available := range computed {
		if hint, ok := advertised[key]; ok && hint < available {
			available = hint
		}
		out[key] = available
	}
	return out
}

func sortedResourceKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func exceededQuotaKey(quota, used, need map[string]int64) string {
	for _, k := range sortedResourceKeys(quota) {
		lim := quota[k]
		if used[k] < 0 || need[k] < 0 || used[k] > lim || need[k] > lim-used[k] {
			return k
		}
	}
	return ""
}

func canReserveAdmission(used, need map[string]int64) error {
	for k, n := range need {
		if n < 0 || used[k] < 0 || n > math.MaxInt64-used[k] {
			return fmt.Errorf("fabric/sched: admission reservation overflows %s", k)
		}
	}
	return nil
}

func reserveAdmission(all map[string]map[string]int64, workerID string, need map[string]int64) error {
	if err := canReserveAdmission(all[workerID], need); err != nil {
		return err
	}
	if all[workerID] == nil {
		all[workerID] = map[string]int64{}
	}
	res.Add(all[workerID], need)
	return nil
}
