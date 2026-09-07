package sched

import (
	"errors"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
)

// Evidence engine seeds: bucket per node for contract llm.generate/m@1/ctx.
func seedKey(node string) evidence.Key {
	return evidence.Key{Provider: node, Contract: evidence.Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}}
}

func newSeedEngine(t *testing.T, badNode, goodNode string) *evidence.Store {
	t.Helper()
	ev := evidence.New(evidence.Config{})
	seed := func(key evidence.Key, n int, kind evidence.OutcomeKind) {
		for i := 0; i < n; i++ {
			if _, err := ev.Record(evidence.RecordInput{Key: key, Kind: kind, Latency: 0}); err != nil {
				t.Fatal(err)
			}
		}
	}
	seed(seedKey(badNode), 20, evidence.KindFailure)
	seed(seedKey(goodNode), 20, evidence.KindSuccess)
	return ev
}

func evidenceCands(t *testing.T, nodes ...string) ([]candidate, *store.Task) {
	t.Helper()
	task := &store.Task{ID: "t1", Capability: "llm.generate"}
	var out []candidate
	for _, n := range nodes {
		out = append(out, candidate{
			w:     &store.Worker{ID: n + ".boot", Node: n},
			cp:    &fabricv0.Capability{Name: "llm.generate", Attrs: map[string]string{"model": "m@1", "ctx": "1024"}},
			score: 60, // identical baselines: today's tie-break is the key order
		})
	}
	return out, task
}

func assertOrder(t *testing.T, got []candidate, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("order len = %d, want %v", len(got), want)
	}
	for i, n := range want {
		if got[i].w.Node != n {
			t.Fatalf("order[%d] = %q, want %q (got %v)", i, got[i].w.Node, n, nodeOrder(got))
		}
	}
}

func nodeOrder(cs []candidate) []string {
	out := make([]string, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.w.Node)
	}
	return out
}

// Shadow on (feed attached) but never activated: the engine's stats differ
// between two nodes, the shadow ranking flips them, yet the candidate order
// placement will try is the baseline order unchanged — shadow never applies.
func TestEvidenceFeedShadowNeverApplies(t *testing.T) {
	ev := newSeedEngine(t, "A", "B") // A fails, B succeeds => proposed B,A
	feed := &placementFeed{engine: ev}
	cands, task := evidenceCands(t, "A", "B")

	ordered, shadow := feed.shadowFor(time.Unix(1_000_000, 0), task, cands)
	if shadow == nil {
		t.Fatal("no shadow result while feed attached")
	}
	if shadow.ProposedOrder[0] != seedKey("B").String() {
		t.Fatalf("shadow proposed order = %v, want B first", shadow.ProposedOrder)
	}
	assertOrder(t, ordered, "A", "B") // placements identical to baseline
	if ev.Status().Active {
		t.Fatal("engine armed without the operator gate")
	}

	// Identical with no engine at all (pre-Phase-7 path: feed not attached).
	var nilFeed *placementFeed
	c2, s2 := nilFeed.shadowFor(time.Unix(1_000_000, 0), task, cands)
	if s2 != nil {
		t.Fatalf("nil-feed shadow = %v", s2)
	}
	assertOrder(t, c2, "A", "B")
}

// The sparse guardrail holds at the feed level too: 19 valid samples leave
// the baseline order unchanged even when the gate has armed.
func TestEvidenceFeedSparseHistoryKeepsBaseline(t *testing.T) {
	ev := evidence.New(evidence.Config{})
	key := seedKey("A")
	for i := 0; i < 19; i++ {
		if _, err := ev.Record(evidence.RecordInput{Key: key, Kind: evidence.KindFailure, Latency: 0}); err != nil {
			t.Fatal(err)
		}
	}
	// Arm the gate (a comparison window is required; record one artificially).
	if err := ev.Activate("test gate"); !errors.Is(err, evidence.ErrNoComparisonWindow) {
		t.Fatalf("activate before window = %v", err)
	}
	ev.RecordComparison([]string{"A"}, []string{"A"})
	if err := ev.Activate("test gate"); err != nil {
		t.Fatal(err)
	}
	cands, task := evidenceCands(t, "A", "B")
	ordered, shadow := feedFor(t, ev).shadowFor(time.Unix(1_000_000, 0), task, cands)
	if shadow.ProposedOrder[0] != shadow.BaselineOrder[0] {
		t.Fatalf("sparse evidence re-ranked: %v vs %v", shadow.BaselineOrder, shadow.ProposedOrder)
	}
	assertOrder(t, ordered, "A", "B")
}

func feedFor(t *testing.T, ev *evidence.Store) *placementFeed {
	t.Helper()
	return &placementFeed{engine: ev, activate: true}
}

// Activation refuses until a comparison window is recorded, then the applied
// order is the engine's proposed order and placement would try B first.
func TestEvidenceFeedActivationArmsAfterComparisonWindow(t *testing.T) {
	ev := newSeedEngine(t, "A", "B")
	feed := feedFor(t, ev)
	cands, task := evidenceCands(t, "A", "B")

	now := time.Unix(1_000_000, 0)
	// First placement happens on the baseline order (A) and records a window.
	ordered, shadow := feed.shadowFor(now, task, cands)
	assertOrder(t, ordered, "A", "B")
	feed.recordPlacement(now, "t1", task, cands[0], shadow)

	// The gate arms only after that window exists.
	feed.maybeActivate()
	if !ev.Status().Active {
		t.Fatal("engine did not arm after a recorded window")
	}
	ordered, _ = feed.shadowFor(now, task, cands)
	assertOrder(t, ordered, "B", "A") // applied order = proposed order

	// The decision audit is baseline-only (scorer version 0) and truthful.
	st := feed.status()
	if !st.Enabled || !st.Active || st.Decisions != 1 || st.ComparisonWindows != 1 {
		t.Fatalf("status = %+v", st)
	}
	d := st.Recent[0]
	if d.Provider != "A" || d.Contract != seedKey("A").Contract.String() ||
		d.Rank != 0 || d.Candidates != 2 || d.ScorerVersion != baselineOnlyVersion {
		t.Fatalf("decision view = %+v", d)
	}
}

// Coordinator-level explain exposure is truthful: an engine row only appears
// for the key sched could actually have fed; an unfed key says no_evidence.
func TestCoordinatorPlacementExplainIsTruthful(t *testing.T) {
	ev := newSeedEngine(t, "A", "B")
	co := &Coordinator{pe: &placementFeed{engine: ev}}
	now := time.Unix(1_000_000, 0)

	ex, ok := co.PlacementExplain(evidence.Candidate{Key: seedKey("A"), Baseline: 60}, now)
	if !ok || ex.Adjustment != -10 || ex.SampleCount != 20 {
		t.Fatalf("explain A = %+v ok=%v", ex, ok)
	}
	ex2, ok := co.PlacementExplain(evidence.Candidate{Key: seedKey("C"), Baseline: 60}, now)
	if !ok || ex2.Guardrail != evidence.GuardrailNoEvidence || ex2.Adjustment != 0 {
		t.Fatalf("unfed key explain = %+v ok=%v", ex2, ok)
	}
	if st := co.PlacementEvidenceStatus(); !st.Enabled || st.PolicyVersion != 1 {
		t.Fatalf("coordinator status = %+v", st)
	}
	plain := &Coordinator{}
	if plain.PlacementEvidenceStatus().Enabled {
		t.Fatal("nil-feed coordinator reported enabled")
	}
	if _, ok := plain.PlacementExplain(evidence.Candidate{Key: seedKey("A"), Baseline: 60}, time.Unix(1_000_000, 0)); ok {
		t.Fatal("nil-feed coordinator exposed an explanation")
	}
}

// Non-model capabilities are not feedable: the feed leaves their candidate
// order untouched and records nothing.
func TestEvidenceFeedSkipsNonModelContracts(t *testing.T) {
	ev := newSeedEngine(t, "A", "B")
	feed := feedFor(t, ev)
	task := &store.Task{ID: "t2", Capability: "probe.echo"}
	cands := []candidate{
		{w: &store.Worker{ID: "A.boot", Node: "A"}, cp: &fabricv0.Capability{Name: "probe.echo", Attrs: map[string]string{}}, score: 60},
	}
	ordered, shadow := feed.shadowFor(time.Unix(1_000_000, 0), task, cands)
	if shadow != nil || ordered[0].w.Node != "A" {
		t.Fatalf("non-model feed = shadow %v order %v", shadow, nodeOrder(ordered))
	}
}

// The decision feed's placementKey is the same canonical ModelKey the worker's
// outcome recorder builds: provider = node, contract = capability + model +
// ctx from the advert. Decision→outcome windows therefore join under one key.
func TestPlacementKeyIsTheCanonicalSharedKey(t *testing.T) {
	cands, task := evidenceCands(t, "A") // attrs model=m@1 ctx=1024
	key, ok := placementKey(task, cands[0])
	if !ok {
		t.Fatal("placement key not feedable")
	}
	want := evidence.ModelKey("A", "llm.generate", "m@1", 1024)
	if key != want || key.String() != "A/llm.generate:m@1:ctx=1024" {
		t.Fatalf("placement key = %+v (%s), want the canonical %+v", key, key.String(), want)
	}
	// A malformed or missing ctx attribute is a broken advert: the candidate is
	// NON-feedable (like a non-model capability), never silently keyed at an
	// empty runtime that cannot join the worker's ctx=N rows.
	for name, attrs := range map[string]map[string]string{
		"malformed": {"model": "m@1", "ctx": "not-a-number"},
		"missing":   {"model": "m@1"},
	} {
		bad := candidate{
			w:     &store.Worker{ID: "B.boot", Node: "B"},
			cp:    &fabricv0.Capability{Name: "llm.generate", Attrs: attrs},
			score: 60,
		}
		if k2, ok := placementKey(task, bad); ok {
			t.Fatalf("%s ctx candidate feedable with key %+v; must be non-feedable", name, k2)
		}
	}
	// An explicit numeric ctx=0 stays feedable: the worker's model config
	// publishes ctx=0 the same way, so both sides build an empty runtime and
	// join.
	zero := candidate{
		w:     &store.Worker{ID: "B.boot", Node: "B"},
		cp:    &fabricv0.Capability{Name: "llm.generate", Attrs: map[string]string{"model": "m@1", "ctx": "0"}},
		score: 60,
	}
	k3, ok := placementKey(task, zero)
	if !ok || k3.Provider != "B" || k3.Contract.Runtime != "" {
		t.Fatalf("ctx=0 placement key = %+v ok=%v, want feedable B with empty runtime", k3, ok)
	}
}
