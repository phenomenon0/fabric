package llamaswap

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// Phase 7 wiring at the adapter: every backend generation contributes exactly
// one provider-outcome record (kind, latency, resource pressure, short code)
// and never any payload. These tests drive the real generate handler against
// the fake swap.

func TestGenerateRecordsProviderOutcomesWithoutPayloadLeakage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	ev := evidence.New(evidence.Config{})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Evidence: ev}); err != nil {
		t.Fatalf("register: %v", err)
	}

	const secret = "SECRET-TOKEN-9471"
	ask := func(model string) error {
		_, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate", &fabricv0.GenerateRequest{
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "remember " + secret}},
			Model:    model,
		})
		return err
	}
	if err := ask("small"); err != nil {
		t.Fatalf("successful generation: %v", err)
	}
	// Provider failure: backend answers 500 on the next request.
	s.mu.Lock()
	s.status = http.StatusInternalServerError
	s.mu.Unlock()
	if err := ask("small"); err == nil {
		t.Fatal("500 generation unexpectedly succeeded")
	}

	// Outcomes are recorded under the canonical node+contract key — the node
	// this worker advertises — never the transport URL.
	key := evidence.ModelKey(f.Advert().GetNode(), "llm.generate", "small", 1024)
	sum, ok := ev.Summary(key)
	if !ok {
		t.Fatalf("no evidence bucket for %s; keys=%v", key, ev.Keys())
	}
	if _, urlKeyed := ev.Summary(evidence.ModelKey(strings.TrimRight(s.URL, "/"), "llm.generate", "small", 1024)); urlKeyed {
		t.Fatalf("outcome recorded under the transport URL key: %v", ev.Keys())
	}
	if sum.TotalValid != 2 || sum.Valid != 2 {
		t.Fatalf("summary = %+v, want two valid provider outcomes", sum)
	}
	// Latency and (unknown here) pressure recorded: latency is present, and
	// the failure carried a short classifier, never the HTTP error text.
	if sum.LatencyEWMA <= 0 {
		t.Fatalf("latency EWMA = %v, want positive", sum.LatencyEWMA)
	}
	if sum.FailEWMA != 0.5 { // one success then one failure with alpha 0.5
		t.Fatalf("failEWMA = %v, want 0.5", sum.FailEWMA)
	}

	// Payload leakage scan: nothing the store retains may contain the secret.
	blob := strings.Builder{}
	for _, k := range ev.Keys() {
		blob.WriteString(k.String())
	}
	if got := blob.String(); strings.Contains(got, secret) {
		t.Fatalf("evidence metadata leaked the prompt secret: %q", got)
	}
	// Only the typed key fields and short classifiers exist at all: there is
	// no field that could hold a message.
	recs, err := ev.Reconstruct(key, sum.FirstSeq, sum.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.Code != "" && r.Code != "error" {
			t.Fatalf("unexpected failure code %q", r.Code)
		}
		if strings.Contains(r.Code, "500") || strings.Contains(r.Code, "failed") {
			t.Fatalf("raw error text leaked into the code field: %q", r.Code)
		}
	}
}

// A generation cancelled by the caller while the provider was still answering
// is not a provider failure: it lands in the bucket as user_cancel and never
// counts toward the valid/EWMA statistics the scorer trusts. The generate
// handler is driven directly so the cancel is the handler's own context.
func TestGenerateCancelledIsNotAProviderFailure(t *testing.T) {
	conf := testConfig(t, model{"big", 4096})
	ev := evidence.New(evidence.Config{})
	a, err := newAdapter(nil, Config{URL: "http://127.0.0.1:0", ConfigPath: conf, Log: quiet(), Evidence: ev})
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(started) })
		// The provider never answers on its own: it waits for the client to
		// give up or for the test to release it (guaranteed cleanup).
		select {
		case <-r.Context().Done():
		case <-release:
		}
		http.Error(w, "canceled", 499)
	})
	swap := httptest.NewServer(mux)
	defer swap.Close()
	defer close(release) // LIFO: release the handler before Close waits on it
	a.cfg.URL = swap.URL
	a.backendMu = backendLock(swap.URL)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := a.generate(ctx, &fabricv0.GenerateRequest{
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("generation never reached the backend")
	}
	cancel() // the user gives up while the provider is still answering
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled generation hung")
	}

	key := evidence.Key{Provider: strings.TrimRight(swap.URL, "/"),
		Contract: evidence.Contract{Capability: "llm.generate", Model: "big", Runtime: "ctx=1024"}}
	sum, ok := ev.Summary(key)
	if !ok {
		t.Fatalf("no evidence bucket for %s", key)
	}
	if sum.UserCancel != 1 || sum.TotalValid != 0 {
		t.Fatalf("summary = %+v, want 1 user_cancel and zero valid provider outcomes", sum)
	}
	// The scorer sees no provider signal: sparse, baseline unchanged.
	rec := ev.Recommend([]evidence.Candidate{{Key: key, Baseline: 80}}, time.Now())[0]
	if rec.Guardrail != evidence.GuardrailSparse || rec.Score != 80 {
		t.Fatalf("recommendation = %+v, want sparse baseline 80", rec)
	}
}

// Evidence keys must be expressible from the adapter's own state only; a
// caller-supplied model name that would smuggle payload characters is refused
// by the store before it can be recorded.
func TestAdapterNeverRecordsUnsafeModelNames(t *testing.T) {
	_, err := evidence.New(evidence.Config{}).Record(evidence.RecordInput{
		Key: evidence.Key{Provider: "http://swap", Contract: evidence.Contract{
			Capability: "llm.generate", Model: "prompt\nSECRET", Runtime: "ctx=1024"}},
		Kind: evidence.KindSuccess,
	})
	if !errors.Is(err, evidence.ErrInvalidKey) {
		t.Fatalf("unsafe model recorded: %v", err)
	}
}
