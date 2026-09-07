package evidence

import (
	"testing"
	"time"
)

// ModelKey is the single canonical key the coordinator's decision feed and the
// worker's outcome recorder share: provider = physical node, contract =
// capability + model + canonical ctx runtime. Deterministic and identical from
// whichever side builds it.
func TestModelKeyIsCanonicalAndDeterministic(t *testing.T) {
	a := ModelKey("node-alpha", "llm.generate", "m@1", 1024)
	b := ModelKey("node-alpha", "llm.generate", "m@1", 1024)
	if a != b || a.String() != b.String() {
		t.Fatalf("ModelKey not deterministic: %+v vs %+v", a, b)
	}
	if a.Provider != "node-alpha" || a.Contract.Capability != "llm.generate" ||
		a.Contract.Model != "m@1" || a.Contract.Runtime != "ctx=1024" {
		t.Fatalf("canonical key shape = %+v", a)
	}
	if got := a.String(); got != "node-alpha/llm.generate:m@1:ctx=1024" {
		t.Fatalf("canonical key string = %q", got)
	}
	// ctx <= 0 leaves the runtime descriptor empty (no bogus "ctx=" token).
	if r := ModelKey("node-alpha", "llm.generate", "m@1", 0).Contract.Runtime; r != "" {
		t.Fatalf("runtime for ctx 0 = %q, want empty", r)
	}
	// Worker and coordinator sides agree when they advertise the same ctx.
	workerKey := ModelKey("node-alpha", "llm.generate", "m@1", 1024)
	coordKey := ModelKey("node-alpha", "llm.generate", "m@1", 1024)
	if workerKey != coordKey {
		t.Fatalf("worker key %+v != coordinator key %+v", workerKey, coordKey)
	}
}

// A decision-side candidate and an outcome Record under the same canonical key
// merge into one bucket: this is the join the sched feed's comparison windows
// depend on.
func TestDecisionAndOutcomeJoinUnderOneCanonicalKey(t *testing.T) {
	ev := New(Config{})
	key := ModelKey("node-alpha", "llm.generate", "m@1", 1024)
	for i := 0; i < 20; i++ {
		if _, err := ev.Record(RecordInput{Key: key, Kind: KindSuccess, Latency: 0}); err != nil {
			t.Fatal(err)
		}
	}
	sum, ok := ev.Summary(key)
	if !ok || sum.TotalValid != 20 {
		t.Fatalf("outcome bucket = %+v ok=%v", sum, ok)
	}
	// The coordinator's decision feed would build the same key; its shadow
	// rows then see the worker's outcomes in the same bucket.
	rec := ev.Recommend([]Candidate{{Key: key, Baseline: 60}}, time.Unix(1_000_000, 0))
	if rec[0].Key != key || rec[0].SampleCount != 20 {
		t.Fatalf("decision row = %+v, want the joined sample count", rec[0])
	}
}
