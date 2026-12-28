package evidence

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// Policy is the versioned guardrail set that turns bucket statistics into a
// bounded score adjustment. Every recommendation row carries Policy.Version
// and the store revision, so an old row is never presented as if it were
// produced by the current policy.
//
// Version 1 (starting guardrails, not measured optima):
//   - at least MinSamples (20) valid outcomes in the bucket;
//   - the newest valid observation at most MaxAge (24h) old;
//   - exponentially weighted statistics (weight Alpha on the newest
//     observation) over the retained window;
//   - an adjustment clamped to ±MaxAdjustment (±10).
//
// The adjustment formula is deliberately small and monotone: good reliability
// and low latency move a candidate up to +10; failures move it down to −10;
// a mix near 50/50 is neutral.
type Policy struct {
	Version       int
	MinSamples    int
	MaxAge        time.Duration
	Alpha         float64
	MaxAdjustment float64
	LatencyScale  time.Duration // latency at/beyond this costs the full penalty
	RingCapacity  int
}

// DefaultPolicy is the Phase 7 starting policy (version 1).
func DefaultPolicy() Policy {
	return Policy{
		Version:       1,
		MinSamples:    20,
		MaxAge:        24 * time.Hour,
		Alpha:         0.5,
		MaxAdjustment: 10,
		LatencyScale:  5 * time.Second,
		RingCapacity:  defaultRingCapacity,
	}
}

func (p Policy) ewma(prev, sample float64) float64 {
	return (1-p.Alpha)*prev + p.Alpha*sample
}

// delta maps a summary onto the policy's score adjustment, in
// [-MaxAdjustment, MaxAdjustment]. A result closer to zero than one point is
// neutral (contradictory evidence must not move a score).
func (p Policy) delta(failEWMA float64, latencyEWMA time.Duration) float64 {
	latFrac := float64(latencyEWMA) / float64(p.LatencyScale)
	if latFrac > 1 {
		latFrac = 1
	}
	latPenalty := p.MaxAdjustment * latFrac
	d := p.MaxAdjustment - 2*p.MaxAdjustment*failEWMA - latPenalty
	if d > p.MaxAdjustment {
		d = p.MaxAdjustment
	} else if d < -p.MaxAdjustment {
		d = -p.MaxAdjustment
	}
	if d < 1 && d > -1 {
		return 0 // neutral: too close to noise to move a baseline
	}
	return math.Round(d*1000) / 1000
}

// Guardrail explains why a candidate fell back to its baseline score.
type Guardrail string

const (
	GuardrailOK            Guardrail = "ok"
	GuardrailNoEvidence    Guardrail = "no_evidence"
	GuardrailSparse        Guardrail = "sparse"
	GuardrailStale         Guardrail = "stale"
	GuardrailContradictory Guardrail = "contradictory"
)

// Candidate is one pre-filtered placement option. The caller has already
// applied compatibility, authority, liveness and resource filters and computed
// the baseline score exactly as today's sched/place.go ranking does; the
// scorer only ever adjusts such candidates, so evidence can never re-admit a
// candidate that failed a hard constraint.
type Candidate struct {
	Key      Key
	Baseline float64
}

// Recommendation is one candidate's evidence-informed row.
type Recommendation struct {
	Key           Key
	Baseline      float64
	Adjustment    float64
	Score         float64 // Baseline + Adjustment (the shadow score)
	Applied       bool    // true only while the policy is active and evidence is not neutral
	Guardrail     Guardrail
	SampleCount   int // all-time valid outcomes in the bucket
	Retained      int // observations in the retained window the EWMA used
	Provenance    Provenance
	PolicyVersion int
	Revision      int
}

// Explanation is the Explain surface for one candidate.
type Explanation struct {
	Key           Key
	Baseline      float64
	Adjustment    float64
	Score         float64
	Guardrail     Guardrail
	SampleCount   int
	Retained      int
	PolicyVersion int
	Revision      int
	Active        bool
	Provenance    Provenance
	FailEWMA      float64
	LatencyEWMA   time.Duration
	Note          string // human-readable reason; contains no raw payload data
	ArmNote       string // arm-state note, empty unless armed-before-restart and inactive
}

// ShadowResult is the side-by-side view Phase 7 asks for: the baseline ranking
// and the proposed (shadow) ranking computed from the same candidates. Nothing
// in this package applies ProposedOrder; the only consumer that may change a
// placement decision reads AppliedOrder, which is the baseline order until the
// policy is activated and the baseline order again the instant it is disabled.
type ShadowResult struct {
	Rows          []Recommendation
	BaselineOrder []string
	ProposedOrder []string
	AppliedOrder  []string
	PolicyVersion int
	Revision      int
	Active        bool
}

// Recommend computes one row per pre-filtered candidate. Guardrail fallbacks
// (no evidence, sparse, stale, contradictory) leave Baseline unchanged and
// report why. Applied is set only while the store is active and the evidence
// moved the score.
func (s *Store) Recommend(cands []Candidate, now time.Time) []Recommendation {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Recommendation, 0, len(cands))
	for _, c := range cands {
		out = append(out, s.recommendLocked(c, now))
	}
	return out
}

func (s *Store) recommendLocked(c Candidate, now time.Time) Recommendation {
	b := s.buckets[c.Key]
	rec := Recommendation{
		Key: c.Key, Baseline: c.Baseline, Score: c.Baseline,
		PolicyVersion: s.policy.Version, Revision: s.revision, Guardrail: GuardrailNoEvidence,
	}
	if b == nil {
		return rec // nothing recorded at all: missing evidence is neutral
	}
	sum := b.summarize(s.policy)
	rec.SampleCount = sum.TotalValid
	rec.Retained = sum.Valid
	rec.Provenance = Provenance{FromSeq: sum.FirstSeq, ToSeq: sum.LastSeq, Observations: sum.Valid, PolicyVersion: s.policy.Version}
	if sum.TotalValid < s.policy.MinSamples {
		// Recorded (maybe only cancellations/waits), but not enough provider
		// outcomes to judge the provider.
		rec.Guardrail = GuardrailSparse
		return rec
	}
	if now.Sub(sum.LatestAt) > s.policy.MaxAge {
		rec.Guardrail = GuardrailStale
		return rec
	}
	d := s.policy.delta(sum.FailEWMA, sum.LatencyEWMA)
	if d == 0 {
		rec.Guardrail = GuardrailContradictory
		return rec
	}
	rec.Adjustment = d
	rec.Score = c.Baseline + d
	rec.Guardrail = GuardrailOK
	if s.active {
		rec.Applied = true
	}
	return rec
}

// Shadow computes the baseline and proposed rankings over the pre-filtered
// candidates and returns them side by side with the full recommendation rows.
// It is pure: it records nothing, changes no state, and its outputs are
// identical whether or not the policy is active.
func (s *Store) Shadow(cands []Candidate, now time.Time) ShadowResult {
	rows := s.Recommend(cands, now)
	res := ShadowResult{
		Rows: rows, PolicyVersion: s.policy.Version, Revision: s.revision, Active: s.active,
	}
	byKey := make(map[string]Candidate, len(cands))
	for _, c := range cands {
		byKey[c.Key.String()] = c
	}
	baseline := make([]string, 0, len(cands))
	proposed := make([]string, 0, len(cands))
	for _, r := range rows {
		baseline = append(baseline, r.Key.String())
		proposed = append(proposed, r.Key.String())
	}
	sort.SliceStable(baseline, func(i, j int) bool {
		return candLess(byKey[baseline[i]], byKey[baseline[j]])
	})
	sort.SliceStable(proposed, func(i, j int) bool {
		return scoreLess(rowsScore(rows, proposed[i]), rowsScore(rows, proposed[j]), proposed[i], proposed[j])
	})
	res.BaselineOrder = baseline
	res.ProposedOrder = proposed
	if s.active {
		res.AppliedOrder = proposed
	} else {
		res.AppliedOrder = baseline
	}
	return res
}

func rowsScore(rows []Recommendation, key string) float64 {
	for _, r := range rows {
		if r.Key.String() == key {
			return r.Score
		}
	}
	return math.Inf(-1)
}

// candLess orders candidates by baseline score desc, then key asc.
func candLess(a, b Candidate) bool {
	if a.Baseline != b.Baseline {
		return a.Baseline > b.Baseline
	}
	return a.Key.String() < b.Key.String()
}

func scoreLess(aScore, bScore float64, a, b string) bool {
	if aScore != bScore {
		return aScore > bScore
	}
	return a < b
}

// Explain returns the full evidence story for one candidate: baseline score,
// adjustment, guardrail reason, sample counts, provenance cursor, policy
// version and revision, and whether the policy is active.
func (s *Store) Explain(c Candidate, now time.Time) Explanation {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.recommendLocked(c, now)
	e := Explanation{
		Key: rec.Key, Baseline: rec.Baseline, Adjustment: rec.Adjustment,
		Score: rec.Score, Guardrail: rec.Guardrail, SampleCount: rec.SampleCount,
		Retained: rec.Retained, PolicyVersion: rec.PolicyVersion, Revision: rec.Revision,
		Active: s.active, Provenance: rec.Provenance,
	}
	b := s.buckets[c.Key]
	if b != nil {
		sum := b.summarize(s.policy)
		e.FailEWMA = sum.FailEWMA
		e.LatencyEWMA = sum.LatencyEWMA
	}
	switch rec.Guardrail {
	case GuardrailOK:
		e.Note = fmt.Sprintf("baseline %.1f adjusted by %+.2f from %d valid observations (cursor %d..%d, policy v%d)", rec.Baseline, rec.Adjustment, rec.SampleCount, rec.Provenance.FromSeq, rec.Provenance.ToSeq, rec.PolicyVersion)
	case GuardrailSparse:
		e.Note = fmt.Sprintf("baseline %.1f unchanged: %d valid observations below the %d-sample floor", rec.Baseline, rec.SampleCount, s.policy.MinSamples)
	case GuardrailStale:
		e.Note = fmt.Sprintf("baseline %.1f unchanged: newest observation is older than %s", rec.Baseline, s.policy.MaxAge)
	case GuardrailContradictory:
		e.Note = "baseline unchanged: evidence is contradictory or within the neutral band"
	default:
		e.Note = "baseline unchanged: no evidence recorded for this provider/contract"
	}
	if s.armedBeforeRestart && !s.active {
		e.ArmNote = armNote()
	}
	return e
}

// RecordComparison is the controlled-comparison hook: an operator or the
// future e2e records a window of baseline-vs-proposed rankings, and activation
// is refused until at least one window has been recorded.
func (s *Store) RecordComparison(baseline, proposed []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compares++
}

// Activate arms the evidence adjustment after a controlled comparison has been
// recorded. It never re-runs a placement; it only flips the flag downstream
// consumers may read through AppliedOrder. The revision is bumped so every
// later row is distinguishable.
//
// When Config.ArmJournal is set, the arm transition is appended to the
// engine-owned arm journal BEFORE the in-memory flag flips, so the operator's
// arm intent survives a restart (the restarted engine reports
// "armed-before-restart, needs re-arm" in Status/Explain rather than silently
// showing a pristine inactive gate). A journal write failure fails the arm —
// an arm the engine cannot remember is an arm the operator cannot rely on.
func (s *Store) Activate(reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.compares == 0 {
		return fmt.Errorf("%w: reason %q", ErrNoComparisonWindow, reason)
	}
	if s.active {
		return nil
	}
	if err := s.appendArmMarkerLocked("arm", reason); err != nil {
		return fmt.Errorf("evidence: persisting the arm intent failed: %w", err)
	}
	s.active = true
	s.revision++
	return nil
}

// Deactivate is the immediate disable switch: active placement adjustments
// stop on the next call to any read path. No evaluation or comparison is
// required to disable. When Config.ArmJournal is set the disarm is appended
// (best-effort: disabling must never be able to fail), so a later restart
// does not re-report an arm the operator already cancelled.
func (s *Store) Deactivate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	was := s.active
	if s.armPath != "" {
		_ = s.appendArmMarkerLocked("disarm", "operator disable")
	}
	if !was {
		return
	}
	s.active = false
	s.revision++
}

// Status is the operator-visible switch state.
type Status struct {
	Active        bool
	Revision      int
	PolicyVersion int
	Comparisons   int
	Buckets       int
	// ArmJournaled reports that Config.ArmJournal was set (arms persist).
	ArmJournaled bool
	// ArmedBeforeRestart reports that the engine found a persisted arm marker
	// at construction but is inactive — the operator's arm predates a restart
	// and the gate silently disarmed.
	ArmedBeforeRestart bool
	// Note is the operator-facing explanation, empty when nothing needs saying.
	Note string
}

func (s *Store) Status() Status {
	out := Status{Active: s.active, Revision: s.revision, PolicyVersion: s.policy.Version,
		Comparisons: s.compares, Buckets: len(s.buckets),
		ArmJournaled: s.armPath != "", ArmedBeforeRestart: s.armedBeforeRestart}
	if s.armedBeforeRestart && !s.active {
		out.Note = armNote()
	}
	return out
}
