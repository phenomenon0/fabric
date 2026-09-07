package llamaswap

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// openNodeFabric is openFabric with a caller-chosen node, so an outcome can be
// asserted under the exact node the coordinator's placement feed would key.
func openNodeFabric(t *testing.T, node string) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: node, Objects: dir, Store: filepath.Join(dir, "fabric.db"), Log: quiet(),
		Resources: fabric.Resources{"vram_bytes": 24 << 30},
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	return f
}

// A real decision→outcome round trip: the coordinator places on node alpha
// (contract llm.generate/m@1/ctx=1024 — see the sched feed tests), and the
// worker's generation outcome is recorded under that SAME canonical key, so
// comparison windows join instead of seeing two different key spaces.
func TestWorkerOutcomeUsesTheCoordinatorDecisionKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	const node = "alpha"
	f := openNodeFabric(t, node)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	ev := evidence.New(evidence.Config{})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Evidence: ev}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if got := f.Advert().GetNode(); got != node {
		t.Fatalf("test fabric node = %q, want %q", got, node)
	}

	if _, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		Model:    "small",
	}); err != nil {
		t.Fatalf("generate: %v", err)
	}

	// Exactly one bucket, under the canonical key the coordinator would feed —
	// provider is the node, not the llama-swap URL.
	canon := evidence.ModelKey(node, "llm.generate", "small", 1024)
	if keys := ev.Keys(); len(keys) != 1 || keys[0] != canon {
		t.Fatalf("outcome keys = %v, want the one canonical key %s", keys, canon)
	}
	sum, ok := ev.Summary(canon)
	if !ok || sum.TotalValid != 1 || sum.Valid != 1 {
		t.Fatalf("canonical bucket summary = %+v ok=%v", sum, ok)
	}
	// The old transport-URL key shape does not appear in new records.
	oldURL := evidence.ModelKey(s.URL, "llm.generate", "small", 1024)
	if _, urlKeyed := ev.Summary(oldURL); urlKeyed {
		t.Fatalf("outcome still recorded under the URL key: %v", ev.Keys())
	}
	// A coordinator-style decision row (shadow candidate over the same key)
	// sees this worker outcome in its bucket: the join is by key equality.
	rows := ev.Recommend([]evidence.Candidate{{Key: canon, Baseline: 60}}, time.Now())
	if rows[0].Key != canon || rows[0].SampleCount != 1 {
		t.Fatalf("decision row = %+v, want the joined outcome count 1", rows[0])
	}
}
