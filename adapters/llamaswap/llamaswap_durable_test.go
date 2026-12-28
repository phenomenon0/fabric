package llamaswap

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// openDurableEvidence opens a journal-backed store (schema rev 4) and attaches
// it to a fresh evidence engine, the durable wiring cmd/fabric-worker will use.
func openDurableEvidence(t *testing.T) (*store.Store, *evidence.Store) {
	t.Helper()
	ctx := context.Background()
	l := transitionlog.NewMemory()
	h, err := l.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, transitionlog.Record{
		Version: 1, CommandID: store.NewID(time.Now()), Term: 1,
		ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm,
	}); err != nil {
		t.Fatal(err)
	}
	ds, err := store.OpenJournal(ctx, filepath.Join(t.TempDir(), "evidence.db"),
		store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ds.Close() })
	ev := evidence.New(evidence.Config{EvidenceStore: ds})
	return ds, ev
}

func durableKeyFor(url, model string) evidence.Key {
	return evidence.Key{Provider: strings.TrimRight(url, "/"),
		Contract: evidence.Contract{Capability: "llm.generate", Model: model, Runtime: "ctx=1024"}}
}

// With the durable backend attached through the same optional Config.Evidence
// shape, the exactly-one-outcome-per-backend-call invariant holds: each real
// generation writes exactly one typed row (nothing but typed fields), a
// restart rebuild reproduces the bucket, and the prompt secret never appears
// in any durable column.
func TestDurableGenerateExactlyOneOutcomePerCallAndNoLeakage(t *testing.T) {
	ds, ev := openDurableEvidence(t)
	conf := testConfig(t, model{"big", 4096})
	a, err := newAdapter(nil, Config{URL: "http://127.0.0.1:0", ConfigPath: conf, Log: quiet(), Evidence: ev})
	if err != nil {
		t.Fatal(err)
	}
	s := newSwap(t, "big")
	defer s.Close()
	a.cfg.URL = s.URL
	a.backendMu = backendLock(s.URL)

	const secret = "SECRET-TOKEN-7749"
	ask := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := a.generate(ctx, &fabricv0.GenerateRequest{
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "repeat " + secret}},
		})
		return err
	}
	if err := ask(); err != nil {
		t.Fatalf("successful generation: %v", err)
	}
	s.mu.Lock()
	s.status = http.StatusInternalServerError
	s.mu.Unlock()
	if err := ask(); err == nil {
		t.Fatal("500 generation unexpectedly succeeded")
	}

	key := durableKeyFor(s.URL, "big")
	sum, ok := ev.Summary(key)
	if !ok || sum.TotalValid != 2 || sum.Valid != 2 {
		t.Fatalf("in-memory summary = %+v ok=%v, want two valid outcomes", sum, ok)
	}
	// Exactly two durable rows, one per backend call.
	rows, err := ds.ReadEvidenceEvents(store.EvidenceKey{
		Provider: key.Provider, Capability: key.Contract.Capability,
		Model: key.Contract.Model, Runtime: key.Contract.Runtime,
	}, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows.Events) != 2 {
		t.Fatalf("durable rows = %d, want exactly one per backend call", len(rows.Events))
	}
	if rows.Events[0].Event.Kind != "success" || rows.Events[1].Event.Kind != "failure" {
		t.Fatalf("durable kinds = %q, %q", rows.Events[0].Event.Kind, rows.Events[1].Event.Kind)
	}
	if rows.Events[0].Event.PolicyVersion != 1 {
		t.Fatalf("durable policy version = %d", rows.Events[0].Event.PolicyVersion)
	}
	// No payload: scan every durable column for the prompt secret.
	for _, r := range rows.Events {
		e := r.Event
		fields := []string{e.Key.Provider, e.Key.Capability, e.Key.Model, e.Key.Runtime, e.Kind, e.Code}
		for _, f := range fields {
			if strings.Contains(f, secret) {
				t.Fatalf("durable evidence leaked the prompt secret through field %q", f)
			}
		}
	}

	// Restart: a fresh engine rebuilt from the same store reproduces the
	// bucket exactly.
	ev2 := evidence.New(evidence.Config{EvidenceStore: ds})
	if n, err := ev2.Rebuild(key); err != nil || n != 2 {
		t.Fatalf("rebuild = %d events, %v", n, err)
	}
	sum2, ok2 := ev2.Summary(key)
	if !ok2 || sum2.TotalValid != 2 || sum2.Valid != 2 || sum2.FailEWMA != sum.FailEWMA {
		t.Fatalf("rebuilt summary = %+v ok=%v vs original %+v", sum2, ok2, sum)
	}
	// Latency is stored in whole milliseconds, so a rebuilt sub-millisecond
	// real-world latency is floored to its millisecond value (never larger).
	if sum2.LatencyEWMA > sum.LatencyEWMA+time.Millisecond {
		t.Fatalf("rebuilt latency %v exceeds original %v by more than the ms quantization", sum2.LatencyEWMA, sum.LatencyEWMA)
	}
}
