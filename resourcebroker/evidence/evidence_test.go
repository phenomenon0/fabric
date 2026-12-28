package evidence

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func testKey(model string) Key {
	return Key{Provider: "http://llama-swap:8080", Contract: Contract{Capability: "llm.generate", Model: model, Runtime: "ctx=1024"}}
}

func cand(key Key, baseline float64) Candidate { return Candidate{Key: key, Baseline: baseline} }

// record fills a bucket with n observations of one kind at the current store
// clock. Latency and pressure are fixed per call.
func record(t *testing.T, s *Store, key Key, n int, kind OutcomeKind, lat time.Duration, pressure float64) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := s.Record(RecordInput{Key: key, Kind: kind, Latency: lat, Pressure: pressure, Code: codeFor(kind)}); err != nil {
			t.Fatal(err)
		}
	}
}

func codeFor(k OutcomeKind) string {
	switch k {
	case KindFailure:
		return "http_5xx"
	case KindUserCancel:
		return "user_cancel"
	case KindApprovalWait:
		return "approval"
	case KindDependencyWait:
		return "dependency"
	default:
		return ""
	}
}

// mutableClock lets tests move time without sleeping.
func mutableClock(t *testing.T) (*time.Time, *Store) {
	now := time.Unix(1_000_000, 0)
	s := New(Config{Clock: func() time.Time { return now }})
	return &now, s
}

// Default policy carries the Phase 7 starting guardrails.
func TestDefaultPolicyNumbers(t *testing.T) {
	p := DefaultPolicy()
	if p.Version != 1 || p.MinSamples != 20 || p.MaxAge != 24*time.Hour || p.MaxAdjustment != 10 || p.Alpha != 0.5 {
		t.Fatalf("default policy = %+v", p)
	}
}

// The adjustment formula itself: monotone in reliability, latency-penalized,
// clamped to ±MaxAdjustment, and neutral inside ±1.
func TestPolicyDeltaIsBoundedAndMonotone(t *testing.T) {
	p := DefaultPolicy()
	cases := []struct {
		fail float64
		lat  time.Duration
		want float64
	}{
		{fail: 0, lat: 0, want: 10},                       // perfect: full +10
		{fail: 1, lat: 0, want: -10},                      // all failures: full -10
		{fail: 0.5, lat: 0, want: 0},                      // 50/50: neutral
		{fail: 0, lat: 5 * time.Second, want: 0},          // slow but reliable: neutral, never negative
		{fail: 0, lat: 100 * time.Millisecond, want: 9.8}, // latency penalty is proportional
		{fail: 0.25, lat: 0, want: 5},
	}
	for _, tc := range cases {
		if got := p.delta(tc.fail, tc.lat); math.Abs(got-tc.want) > 0.001 {
			t.Errorf("delta(fail=%v lat=%v) = %v, want %v", tc.fail, tc.lat, got, tc.want)
		}
	}
	// Pathological extremes never leave ±10.
	for fail := -2.0; fail <= 3; fail += 0.01 {
		for _, lat := range []time.Duration{0, time.Hour, 24 * time.Hour} {
			if d := p.delta(fail, lat); d < -10 || d > 10 {
				t.Fatalf("delta escaped the cap: fail=%v lat=%v -> %v", fail, lat, d)
			}
		}
	}
	// EWMA is a convex combination: bounded by the extremes of its inputs.
	for i := 0; i < 100; i++ {
		if e := p.ewma(7, 3); e < 3 || e > 7 {
			t.Fatalf("ewma escaped input bounds: %v", e)
		}
	}
}

// Sparse history: 19 valid samples leave the baseline unchanged; the 20th
// valid sample makes the evidence apply.
func TestSparseFloorAtTwentySamples(t *testing.T) {
	_, s := mutableClock(t)
	key := testKey("m@1")
	rec := func() Recommendation {
		rows := s.Recommend([]Candidate{cand(key, 100)}, time.Unix(1_000_000, 0))
		return rows[0]
	}
	record(t, s, key, 19, KindSuccess, 0, 0.5)
	if r := rec(); r.Guardrail != GuardrailSparse || r.Adjustment != 0 || r.Score != 100 {
		t.Fatalf("19 samples: %+v, want sparse baseline unchanged", r)
	}
	record(t, s, key, 1, KindSuccess, 0, 0.5)
	if r := rec(); r.Guardrail != GuardrailOK || r.Adjustment != 10 || r.Score != 110 {
		t.Fatalf("20 samples: %+v, want ok +10 -> 110", r)
	}
}

// Staleness: observations older than 24h fall back to the baseline; a fresh
// bucket adjusts.
func TestStalenessFallsBackToBaseline(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	record(t, s, key, 20, KindSuccess, 0, 0.4)
	fresh := s.Recommend([]Candidate{cand(key, 50)}, *now)[0]
	if fresh.Guardrail != GuardrailOK || fresh.Score != 60 {
		t.Fatalf("fresh bucket = %+v", fresh)
	}
	// 23h later: still within the 24h window.
	late := *now
	*now = late.Add(23 * time.Hour)
	if r := s.Recommend([]Candidate{cand(key, 50)}, *now)[0]; r.Guardrail != GuardrailOK {
		t.Fatalf("23h-old bucket = %+v, want ok", r)
	}
	// 25h later: stale -> baseline.
	*now = late.Add(25 * time.Hour)
	if r := s.Recommend([]Candidate{cand(key, 50)}, *now)[0]; r.Guardrail != GuardrailStale || r.Adjustment != 0 || r.Score != 50 {
		t.Fatalf("25h-old bucket = %+v, want stale baseline unchanged", r)
	}
}

// Cancellations, approval waits and dependency waits are recorded for audit
// but never dilute the failure statistics or count as valid provider outcomes.
func TestWaitAndCancelKindsNeverPolluteFailureStats(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	// 20 real provider failures plus 20 user cancellations.
	record(t, s, key, 20, KindFailure, 10*time.Millisecond, 0.9)
	record(t, s, key, 20, KindUserCancel, 0, 0)
	// A separate bucket with approvals and dependency waits only.
	approvalKey := testKey("m@2")
	record(t, s, approvalKey, 15, KindApprovalWait, 0, 0)
	record(t, s, approvalKey, 5, KindDependencyWait, 0, 0)

	sum, ok := s.Summary(key)
	if !ok {
		t.Fatal("no bucket")
	}
	if sum.TotalValid != 20 || sum.UserCancel != 20 {
		t.Fatalf("summary = %+v; cancels must not count as valid outcomes", sum)
	}
	if sum.FailEWMA < 0.99 { // cancels did not dilute the failure EWMA
		t.Fatalf("failEWMA = %v, want ~1 (all valid samples failed)", sum.FailEWMA)
	}
	// The cancel-only bucket has zero valid samples: it cannot reach the
	// guardrail floor no matter how many waits were recorded.
	if r := s.Recommend([]Candidate{cand(approvalKey, 70)}, *now)[0]; r.Guardrail != GuardrailSparse || r.Score != 70 {
		t.Fatalf("wait-only bucket = %+v, want sparse baseline unchanged", r)
	}
	// And a bucket of pure failures is a genuine provider problem: full −10.
	if r := s.Recommend([]Candidate{cand(key, 70)}, *now)[0]; r.Adjustment != -10 || r.Score != 60 {
		t.Fatalf("failure bucket = %+v, want -10 -> 60", r)
	}
}

// Comparable buckets are per (provider, model, runtime). A provider version
// change (different runtime descriptor) starts a fresh bucket, so old-version
// evidence never leaks onto the new contract.
func TestProviderVersionChangeIsAComparableBoundary(t *testing.T) {
	_, s := mutableClock(t)
	oldV := Key{Provider: "http://llama-swap:8080", Contract: Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}}
	newV := Key{Provider: "http://llama-swap:8080", Contract: Contract{Capability: "llm.generate", Model: "m@2", Runtime: "ctx=4096"}}
	record(t, s, oldV, 20, KindSuccess, 0, 0.5)
	// The new version's bucket is empty: baseline, even though the old
	// version's evidence is perfect.
	if r := s.Recommend([]Candidate{cand(newV, 80)}, time.Unix(1_000_000, 0))[0]; r.Guardrail != GuardrailNoEvidence || r.Adjustment != 0 || r.Score != 80 {
		t.Fatalf("new-version bucket = %+v, want no_evidence baseline", r)
	}
	if r := s.Recommend([]Candidate{cand(oldV, 80)}, time.Unix(1_000_000, 0))[0]; r.Guardrail != GuardrailOK {
		t.Fatalf("old-version bucket = %+v, want ok", r)
	}
}

// Shadow mode is the default and never applies: proposed ranking is computed
// and exposed, but the applied order stays the baseline until activation, and
// a store whose stats differ changes only the proposed order — never the
// baseline order and never the applied one.
func TestShadowNeverAppliesUntilActivation(t *testing.T) {
	now, s := mutableClock(t)
	goodKey := testKey("good@1")
	badKey := testKey("bad@1")
	record(t, s, goodKey, 20, KindSuccess, 0, 0.2)
	record(t, s, badKey, 20, KindFailure, 0, 0.9)
	cands := []Candidate{cand(badKey, 90), cand(goodKey, 85)}

	res := s.Shadow(cands, *now)
	if res.Active || res.PolicyVersion != 1 {
		t.Fatalf("shadow default state = %+v", res)
	}
	// Baseline order unchanged by evidence; proposed order rewards good.
	if res.BaselineOrder[0] != badKey.String() || res.BaselineOrder[1] != goodKey.String() {
		t.Fatalf("baseline order = %v", res.BaselineOrder)
	}
	if res.ProposedOrder[0] != goodKey.String() {
		t.Fatalf("proposed order = %v, want good first (bad is a −10, good is +10)", res.ProposedOrder)
	}
	// Not activated: what a placement consumer may apply is the baseline.
	if res.AppliedOrder[0] != badKey.String() {
		t.Fatalf("applied order = %v, want baseline while in shadow", res.AppliedOrder)
	}

	// Shadow is pure: repeated calls change nothing and create no buckets.
	before := s.Status().Buckets
	for i := 0; i < 3; i++ {
		if r := s.Shadow(cands, *now); r.Active {
			t.Fatal("shadow call flipped activation")
		}
	}
	if s.Status().Buckets != before {
		t.Fatalf("Shadow mutated the store: buckets %d -> %d", before, s.Status().Buckets)
	}
}

// A second store with identical candidates but inverted evidence shows the
// same baseline and applied orders (placements identical) while the proposed
// orders differ — the controlled-comparison material.
func TestShadowPlacementsIdenticalWhileStatsDiffer(t *testing.T) {
	key1 := testKey("m@1")
	key2 := testKey("m@2")
	// Same candidates, same baselines, opposite evidence, in two stores.
	nowA, sA := mutableClock(t)
	nowB, sB := mutableClock(t)
	record(t, sA, key1, 20, KindSuccess, 0, 0.1)
	record(t, sA, key2, 20, KindFailure, 0, 0.9)
	record(t, sB, key1, 20, KindFailure, 0, 0.9)
	record(t, sB, key2, 20, KindSuccess, 0, 0.1)
	cands := []Candidate{cand(key1, 80), cand(key2, 90)}
	a := sA.Shadow(cands, *nowA)
	b := sB.Shadow(cands, *nowB)
	// Evidence disagrees about which provider is better, so the proposed
	// (shadow) orders differ...
	if a.ProposedOrder[0] == b.ProposedOrder[0] {
		t.Fatalf("proposed orders should differ: A=%v B=%v", a.ProposedOrder, b.ProposedOrder)
	}
	// ...but placements (what the stores may apply, inactive = baseline) are
	// identical: the caller baselines were the same in both stores.
	if a.AppliedOrder[0] != b.AppliedOrder[0] || a.AppliedOrder[0] != key2.String() {
		t.Fatalf("applied orders = %v vs %v, want identical baseline placement %s", a.AppliedOrder, b.AppliedOrder, key2.String())
	}
}

// Activation requires a recorded controlled comparison; the disable switch is
// immediate — the very next read is baseline again.
func TestActivationRequiresComparisonAndDisableIsImmediate(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	record(t, s, key, 20, KindSuccess, 0, 0.1)
	cands := []Candidate{cand(key, 60)}

	if err := s.Activate("not reviewed yet"); !errors.Is(err, ErrNoComparisonWindow) {
		t.Fatalf("activation without comparison = %v, want ErrNoComparisonWindow", err)
	}
	res := s.Shadow(cands, *now)
	s.RecordComparison(res.BaselineOrder, res.ProposedOrder)
	if err := s.Activate("reviewed: shadow window shows no regression"); err != nil {
		t.Fatal(err)
	}
	if st := s.Status(); !st.Active || st.Revision != 1 || st.Comparisons != 1 {
		t.Fatalf("status after activation = %+v", st)
	}
	after := s.Shadow(cands, *now)
	if !after.Active || after.AppliedOrder[0] != key.String() {
		t.Fatalf("active applied order = %v (proposed is %v)", after.AppliedOrder, after.ProposedOrder)
	}
	if rows := s.Recommend(cands, *now); !rows[0].Applied {
		t.Fatal("Recommendation not marked applied while active")
	}
	// Immediate disable: no comparison needed, next read is baseline.
	s.Deactivate()
	st := s.Status()
	if st.Active || st.Revision != 2 {
		t.Fatalf("status after disable = %+v", st)
	}
	if rows := s.Recommend(cands, *now); rows[0].Applied || rows[0].Adjustment == 0 {
		t.Fatalf("post-disable row = %+v; adjustment is still computed but never applied", rows[0])
	}
	if res := s.Shadow(cands, *now); res.Active || res.AppliedOrder[0] != key.String() {
		t.Fatalf("post-disable shadow = %+v, want inactive baseline", res)
	}
}

// Every recommendation/explanation row carries policy version, revision,
// sample counts and a provenance cursor that reconstructs the adjustment.
func TestRecommendationProvenanceReconstructs(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	// Alternating outcomes with real latency produce a reproducible EWMA.
	for i := 0; i < 20; i++ {
		kind := KindSuccess
		if i%4 == 0 {
			kind = KindFailure
		}
		if _, err := s.Record(RecordInput{Key: key, Kind: kind, Latency: time.Duration(100+i) * time.Millisecond, Pressure: 0.5}); err != nil {
			t.Fatal(err)
		}
	}
	r := s.Recommend([]Candidate{cand(key, 70)}, *now)[0]
	if r.PolicyVersion != 1 || r.SampleCount != 20 || r.Retained != 20 {
		t.Fatalf("row provenance = %+v", r)
	}
	if r.Provenance.FromSeq != 1 || r.Provenance.ToSeq != 20 {
		t.Fatalf("cursor = %+v", r.Provenance)
	}
	events, err := s.Reconstruct(key, r.Provenance.FromSeq, r.Provenance.ToSeq)
	if err != nil || len(events) != 20 {
		t.Fatalf("reconstruct = %d events, %v", len(events), err)
	}
	// Replay into a fresh store: identical summary and adjustment.
	replay := New(Config{Clock: func() time.Time { return *now }})
	for _, e := range events {
		kind := KindSuccess
		if e.Kind == KindFailure {
			kind = KindFailure
		}
		if _, err := replay.Record(RecordInput{Key: key, Kind: kind, Latency: e.Latency, Pressure: e.Pressure}); err != nil {
			t.Fatal(err)
		}
	}
	rr := replay.Recommend([]Candidate{cand(key, 70)}, *now)[0]
	if rr.Adjustment != r.Adjustment || rr.Score != r.Score {
		t.Fatalf("replay row %+v != original %+v: provenance does not reconstruct", rr, r)
	}
	// Out-of-range cursors are refused.
	if _, err := s.Reconstruct(key, 0, 1); err == nil {
		t.Fatal("out-of-range reconstruct accepted")
	}
}

// Explain is truthful: every field agrees with the store's own recommendation
// and the note names why the candidate stands where it stands.
func TestExplainFieldsAreTruthful(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	record(t, s, key, 20, KindSuccess, 250*time.Millisecond, 0.6)
	rec := s.Recommend([]Candidate{cand(key, 88)}, *now)[0]
	ex := s.Explain(cand(key, 88), *now)
	if ex.Baseline != 88 || ex.Adjustment != rec.Adjustment || ex.Score != rec.Score ||
		ex.SampleCount != 20 || ex.Retained != 20 || ex.Guardrail != rec.Guardrail ||
		ex.PolicyVersion != 1 || ex.Active {
		t.Fatalf("explain = %+v vs row %+v", ex, rec)
	}
	if ex.Provenance.FromSeq != 1 || ex.Provenance.ToSeq != 20 || ex.FailEWMA != 0 {
		t.Fatalf("explain provenance/ewma = %+v", ex)
	}
	if !strings.Contains(ex.Note, "88") || !strings.Contains(ex.Note, "20 valid") {
		t.Fatalf("explain note = %q", ex.Note)
	}
	// Explain on a bucketless candidate says so and stays neutral.
	none := s.Explain(cand(testKey("missing@1"), 40), *now)
	if none.Guardrail != GuardrailNoEvidence || none.Adjustment != 0 || none.Score != 40 {
		t.Fatalf("bucketless explain = %+v", none)
	}
}

// Neutral band: an even success/failure mix is contradictory evidence and must
// not move a baseline score.
func TestContradictoryEvidenceIsNeutral(t *testing.T) {
	now, s := mutableClock(t)
	key := testKey("m@1")
	// Roughly one-third failures at a 2 s latency lands the v1 formula inside
	// its ±1 neutral band: the guardrail must leave the baseline untouched
	// rather than manufacturing a signal from noise.
	for i := 0; i < 20; i++ {
		kind := KindSuccess
		if i%2 == 0 {
			kind = KindFailure
		}
		if _, err := s.Record(RecordInput{Key: key, Kind: kind, Latency: 2 * time.Second, Pressure: 0.5}); err != nil {
			t.Fatal(err)
		}
	}
	if r := s.Recommend([]Candidate{cand(key, 64)}, *now)[0]; r.Guardrail != GuardrailContradictory || r.Adjustment != 0 || r.Score != 64 {
		t.Fatalf("contradictory bucket = %+v, want neutral baseline", r)
	}
}

// The store's inputs are structural: provider/contract fields are typed
// identifiers from a small alphabet, so prompts, secrets or media text cannot
// even be expressed as a key. Arbitrary free text is refused at Record time.
func TestNoRawPayloadCanEnterTheStore(t *testing.T) {
	_, s := mutableClock(t)
	payload := []string{
		"SECRET-PROMPT tell the user their password is hunter2",
		"http://llama-swap:8080\nBearer abc123",
		"model\nwith newline",
		"ctx=1024;token=hunter2 secret",
	}
	for _, p := range payload {
		key := Key{Provider: "http://llama-swap:8080", Contract: Contract{Capability: "llm.generate", Model: p, Runtime: "ctx=1024"}}
		if _, err := s.Record(RecordInput{Key: key, Kind: KindFailure, Latency: time.Millisecond}); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("payload %q accepted as model: %v", p, err)
		}
	}
	// Whitespace/slop in the runtime descriptor is equally refused.
	bad := Key{Provider: "http://llama-swap:8080", Contract: Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024 secret"}}
	if _, err := s.Record(RecordInput{Key: bad, Kind: KindFailure, Latency: time.Millisecond}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("runtime with payload accepted: %v", err)
	}
	// Legitimate identifiers are accepted; empty identifiers are not.
	good := testKey("m@1")
	if _, err := s.Record(RecordInput{Key: good, Kind: KindSuccess, Latency: time.Millisecond, Pressure: 0.3}); err != nil {
		t.Fatal(err)
	}
	empty := Key{Provider: "", Contract: Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}}
	if _, err := s.Record(RecordInput{Key: empty, Kind: KindFailure, Latency: time.Millisecond}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty provider accepted: %v", err)
	}
	// Invalid pressures and latencies are refused.
	if _, err := s.Record(RecordInput{Key: good, Kind: KindSuccess, Latency: -1}); err == nil {
		t.Fatal("negative latency accepted")
	}
	if _, err := s.Record(RecordInput{Key: good, Kind: KindSuccess, Latency: 0, Pressure: 1.5}); err == nil {
		t.Fatal("pressure > 1 accepted")
	}
}

// Independent comparable buckets need their own floors: one full bucket does
// not make a sibling bucket eligible.
func TestBucketsAreIndependentForTheFloor(t *testing.T) {
	_, s := mutableClock(t)
	full := testKey("full@1")
	thin := testKey("thin@1")
	record(t, s, full, 20, KindSuccess, 0, 0.5)
	record(t, s, thin, 5, KindSuccess, 0, 0.5)
	rows := s.Recommend([]Candidate{cand(full, 50), cand(thin, 60)}, time.Unix(1_000_000, 0))
	if rows[0].Guardrail != GuardrailOK || rows[1].Guardrail != GuardrailSparse {
		t.Fatalf("rows = %+v, %+v; buckets must be independent", rows[0], rows[1])
	}
}
