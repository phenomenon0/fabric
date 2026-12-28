package sched

// Placement evidence feed — Phase 7's decision side. place.go's assign()
// picks a provider under today's baseline scorer and then, when a coordinator
// is wired to the broker evidence engine, records the actual decision into the
// engine's shadow-comparison audit. The engine is READ-ONLY here: sched never
// calls Recommend or Record outcome rows; it only (a) computes the shadow
// ranking over the post-filter candidates, (b) feeds one comparison window per
// real placement, and (c) consumes the engine's applied order ONLY after the
// operator gate has armed and the engine has recorded a comparison window.
// Until then the candidate order — and therefore every placement — is
// byte-identical to the baseline path (shadow never applies).

import (
	"strconv"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
)

const (
	// decisionAuditCap bounds the coordinator's per-decision audit ring.
	decisionAuditCap = 256
	// baselineOnlyVersion marks decisions made under the un-armed baseline
	// scorer (evidence never applied to them).
	baselineOnlyVersion = 0
	// activateGateReason is the operator seam string passed to the engine when
	// -placement-evidence-activate arms the gate.
	activateGateReason = "operator placement-evidence-activate"
)

// placementDecision is one task's actual placement: which provider/contract
// won, at which post-filter baseline rank and score, and under which scorer
// version. Production decisions are baseline-only (version 0) until the gate
// arms.
type placementDecision struct {
	At            time.Time
	Task          string
	Provider      string
	Contract      evidence.Contract
	Baseline      float64
	Rank          int
	Candidates    int
	ScorerVersion int
}

// placementFeed is the coordinator-owned decision-side wiring. Placement runs
// on the single cycle goroutine, and the operator Status read is the only
// other toucher, so the audit ring is mutex-guarded; the engine has its own
// locks and is safe for concurrent use.
type placementFeed struct {
	engine   *evidence.Store
	activate bool // operator gate: arm after a recorded comparison window

	mu        sync.Mutex
	decisions []placementDecision // bounded ring, oldest first
}

// decisionView is the operator-visible row.
type decisionView struct {
	At            time.Time
	Task          string
	Provider      string
	Contract      string
	Baseline      float64
	Rank          int
	Candidates    int
	ScorerVersion int
}

// PlacementEvidenceStatus is what the coordinator Status surface exposes:
// engine switch state plus the sched-fed decision audit. Coordinator-truthful
// by construction — this coordinator only ever sees the keys it fed.
type PlacementEvidenceStatus struct {
	Enabled           bool
	Active            bool
	PolicyVersion     int
	Revision          int
	ComparisonWindows int
	Decisions         int
	Recent            []decisionView
}

// placementKey maps a post-filter candidate onto the evidence bucket key the
// decision feed speaks in: provider = the physical node, contract = the
// capability plus the model/version and ctx the advert advertised. ok is false
// when the candidate is not a model contract (no model attr) — such decisions
// are not evidence-feedable and the feed leaves them alone.
func placementKey(t *store.Task, cd candidate) (evidence.Key, bool) {
	attrs := cd.cp.GetAttrs()
	model := attrs["model"]
	if model == "" {
		return evidence.Key{}, false
	}
	// The ONE canonical key, shared with the worker's outcome recorder
	// (evidence.ModelKey): provider = the physical node, contract =
	// capability + model + ctx. The ctx attribute is what the worker's advert
	// published from its configured context length, so both sides derive the
	// same descriptor and decision→outcome windows join.
	ctxRaw, present := attrs["ctx"]
	if !present {
		// Missing ctx cannot be matched to the worker's ctx=0 records either;
		// a ctx-less key would silently bucket this candidate where outcomes
		// never land. Skip it exactly like a non-model capability.
		return evidence.Key{}, false
	}
	ctx, err := strconv.Atoi(ctxRaw)
	if err != nil {
		// A malformed ctx is a broken advert, not ctx=0: an empty runtime
		// descriptor never joins the worker's ctx=N rows, and the old code's
		// invalid "ctx=" descriptor was rejected. Non-feedable.
		return evidence.Key{}, false
	}
	// ctx = 0 explicit (numeric) stays feedable: the worker's model config
	// publishes ctx=0 the same way, so both sides build an empty runtime.
	return evidence.ModelKey(workerNode(cd.w), t.Capability, model, ctx), true
}

// shadowFor computes the shadow ranking over the post-filter candidates and
// returns the candidate order placement will actually try. While the engine is
// not active the order is the baseline order unchanged (shadow never applies);
// once the gate has armed and the engine has recorded comparison windows, the
// order is the engine's proposed order — a stable re-map of the same candidate
// set, never adding or removing one, so hard filters stay authoritative. The
// non-nil *ShadowResult (returned when the whole candidate list is feedable)
// is what a successful placement records as its comparison window.
func (f *placementFeed) shadowFor(now time.Time, t *store.Task, cands []candidate) ([]candidate, *evidence.ShadowResult) {
	if f == nil || len(cands) == 0 {
		return cands, nil
	}
	ecs := make([]evidence.Candidate, 0, len(cands))
	byKey := make(map[string]candidate, len(cands))
	for _, cd := range cands {
		key, ok := placementKey(t, cd)
		if !ok {
			// Not every candidate is a model contract; a partially re-ordered
			// list would silently change which instance of a mixed task wins.
			return cands, nil
		}
		if _, dup := byKey[key.String()]; dup {
			// Two indistinguishable instances of one contract: ordering them
			// by evidence is meaningless, keep the baseline order.
			return cands, nil
		}
		byKey[key.String()] = cd
		ecs = append(ecs, evidence.Candidate{Key: key, Baseline: cd.score})
	}
	sr := f.engine.Shadow(ecs, now)
	if !f.engine.Status().Active {
		return cands, &sr
	}
	out := make([]candidate, 0, len(cands))
	for _, k := range sr.ProposedOrder {
		if cd, ok := byKey[k]; ok {
			out = append(out, cd)
		}
	}
	if len(out) != len(cands) {
		// Defensive: never drop or duplicate a candidate. If the proposed
		// order cannot be re-mapped 1:1, stay on the baseline order.
		return cands, &sr
	}
	return out, &sr
}

// recordPlacement feeds one real decision into the engine's shadow-comparison
// audit and appends it to the coordinator's own decision ring. Called only
// after a placement succeeded, so every comparison window corresponds to a
// placement that actually happened under the baseline scorer.
func (f *placementFeed) recordPlacement(now time.Time, taskID string, t *store.Task, cd candidate, sr *evidence.ShadowResult) {
	if f == nil || sr == nil {
		return
	}
	key, ok := placementKey(t, cd)
	if !ok {
		return
	}
	rank := -1
	for i, k := range sr.BaselineOrder {
		if k == key.String() {
			rank = i
			break
		}
	}
	d := placementDecision{
		At: now, Task: taskID, Provider: key.Provider, Contract: key.Contract,
		Baseline: cd.score, Rank: rank, Candidates: len(sr.BaselineOrder),
		ScorerVersion: baselineOnlyVersion,
	}
	f.mu.Lock()
	f.decisions = append(f.decisions, d)
	if len(f.decisions) > decisionAuditCap {
		f.decisions = f.decisions[len(f.decisions)-decisionAuditCap:]
	}
	f.mu.Unlock()
	// One comparison window per real placement: baseline order (what sched
	// actually ranked) vs proposed order (what the engine would have ranked).
	f.engine.RecordComparison(sr.BaselineOrder, sr.ProposedOrder)
}

// maybeActivate arms the engine once the operator gate is set AND at least one
// comparison window has been recorded (the engine refuses otherwise). Called
// from the cycle goroutine; harmless every cycle until it succeeds.
func (f *placementFeed) maybeActivate() {
	if f == nil || !f.activate {
		return
	}
	if f.engine.Status().Active {
		return
	}
	_ = f.engine.Activate(activateGateReason) // ErrNoComparisonWindow until windows exist
}

// status returns the coordinator-truthful placement-evidence view.
func (f *placementFeed) status() PlacementEvidenceStatus {
	if f == nil {
		return PlacementEvidenceStatus{Enabled: false}
	}
	st := f.engine.Status()
	out := PlacementEvidenceStatus{
		Enabled: true, Active: st.Active, PolicyVersion: st.PolicyVersion,
		Revision: st.Revision, ComparisonWindows: st.Comparisons,
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Decisions = len(f.decisions)
	out.Recent = make([]decisionView, 0, len(f.decisions))
	for _, d := range f.decisions {
		out.Recent = append(out.Recent, decisionView{
			At: d.At, Task: d.Task, Provider: d.Provider, Contract: d.Contract.String(),
			Baseline: d.Baseline, Rank: d.Rank, Candidates: d.Candidates, ScorerVersion: d.ScorerVersion,
		})
	}
	return out
}

// explain exposes the engine's Explain for one candidate this coordinator can
// see. Coordinator-truthful: a key that was never fed reports no_evidence
// rather than borrowing another surface's rows.
func (f *placementFeed) explain(c evidence.Candidate, now time.Time) (evidence.Explanation, bool) {
	if f == nil {
		return evidence.Explanation{}, false
	}
	return f.engine.Explain(c, now), true
}

// PlacementEvidenceStatus is the operator-visible Phase-7 surface on the
// coordinator: whether the feed is enabled, whether the engine has armed, and
// the sched-fed decision audit. It reports only what this coordinator fed.
func (c *Coordinator) PlacementEvidenceStatus() PlacementEvidenceStatus {
	if c.pe == nil {
		return PlacementEvidenceStatus{Enabled: false}
	}
	return c.pe.status()
}

// PlacementExplain answers "why would/wouldn't evidence move this candidate"
// for one candidate this coordinator can see. ok is false when no engine is
// attached; the engine itself reports no_evidence for keys it was never fed.
func (c *Coordinator) PlacementExplain(cand evidence.Candidate, now time.Time) (evidence.Explanation, bool) {
	if c.pe == nil {
		return evidence.Explanation{}, false
	}
	return c.pe.explain(cand, now)
}
