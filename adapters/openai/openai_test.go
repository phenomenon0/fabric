package openai

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/openaiwire"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
)

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// server is a stand-in mlx: /v1/models lists what it holds and
// /v1/chat/completions answers in the OpenAI shape, recording what it was
// asked. Which model the POST names is the one thing that decides which
// weights actually run.
type server struct {
	*httptest.Server
	mu     sync.Mutex
	models []string
	asked  []openaiwire.ChatRequest
	// reasoning fills reasoning_content instead of content, which is what a
	// thinking model does when max_tokens lands mid-thought.
	reasoning bool
	// auth is the Authorization header of every request, in arrival order,
	// keyed by path — a hosted provider 401s the model list and the completion
	// independently, so "the key was sent" has to be true of both.
	auth map[string][]string
}

func newServer(t *testing.T, models ...string) *server {
	s := &server{models: models, auth: map[string][]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.auth[r.URL.Path] = append(s.auth[r.URL.Path], r.Header.Get("Authorization"))
		type ent struct {
			ID     string `json:"id"`
			Object string `json:"object"`
		}
		out := struct {
			Data []ent `json:"data"`
		}{}
		for _, m := range s.models {
			out.Data = append(out.Data, ent{ID: m, Object: "model"})
		}
		json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req openaiwire.ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.auth[r.URL.Path] = append(s.auth[r.URL.Path], r.Header.Get("Authorization"))
		s.asked = append(s.asked, req)
		msg := map[string]string{"role": "assistant", "content": "hello from " + req.Model}
		if s.reasoning {
			msg = map[string]string{"role": "assistant", "content": "", "reasoning_content": "still thinking about " + req.Model}
		}
		s.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]any{
			"model":   req.Model,
			"choices": []map[string]any{{"message": msg}},
			"usage":   map[string]int{"prompt_tokens": 7, "completion_tokens": 3},
		})
	})
	s.Server = httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func (s *server) lastAsk(t *testing.T) openaiwire.ChatRequest {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.asked) == 0 {
		t.Fatal("the model server was never asked for a completion")
	}
	return s.asked[len(s.asked)-1]
}

func openFabric(t *testing.T) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "depths-mac", Objects: dir, Store: filepath.Join(dir, "fabric.db"), Log: quiet(),
		Resources: fabric.Resources{"vram_bytes": 64 << 30},
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	return f
}

// The advert is this adapter's whole interface to §8: the coordinator asks the
// server nothing and places on what is advertised. So the two facts that decide
// placement are the ones worth pinning — a model the server lists but the
// adapter does not advertise cannot be asked for by name at all (§8's filter
// matches model=), and a vram_bytes the operator did not declare would make
// §8's filter refuse work on a machine whose GPU memory IS its system memory
// (M3 Ultra): unknown is not the same as zero-cost, and inventing a number
// there is a reservation against a pool that does not exist.
func TestTheAdvertNamesEveryModelTheServerLists(t *testing.T) {
	ctx := t.Context()
	// Listed in the order a server that ranges a map would answer in, which is
	// not sorted: discover sorts, and both the advert's order and the "did the
	// list move?" comparison below depend on it.
	s := newServer(t, "qwen3.6-35b-a3b", "gemma-4-26b")
	f := openFabric(t)
	if err := Register(ctx, f, Config{URL: s.URL, Server: "mlx", Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	// The published advert, not a.caps(): what reaches §8 is what Register put
	// on the wire, and re-deriving the answer from the same call that produced
	// it would pass even if nothing were published at all.
	caps := llmCaps(f.Advert())
	want := []string{"gemma-4-26b", "qwen3.6-35b-a3b"}
	if len(caps) != len(want) {
		t.Fatalf("advert has %d llm.generate capabilities, want one per listed model", len(caps))
	}
	for i, c := range caps {
		if c.GetAttrs()["model"] != want[i] || c.GetAttrs()["server"] != "mlx" {
			t.Errorf("attrs %v, want model=%s server=mlx", c.GetAttrs(), want[i])
		}
		if c.GetAttrs()["loaded"] != "true" {
			t.Errorf("attrs %v: a server that swaps nothing holds what it lists, and §8.1's "+
				"score cannot prefer this node without it", c.GetAttrs())
		}
		if _, ok := c.GetRequires().GetUnits()["vram_bytes"]; ok {
			t.Errorf("requires %v: VRAM 0 means unknown, and a reservation nobody declared "+
				"refuses work on unified memory", c.GetRequires().GetUnits())
		}
	}

	// The sort is not cosmetic. refresh compares the new list with slices.Equal,
	// which is order-sensitive, so a server that answers the same set in a
	// different order would report `changed` on every tick and republish the
	// whole advert every refreshEvery for a set that never moved.
	s.mu.Lock()
	s.models = []string{"gemma-4-26b", "qwen3.6-35b-a3b"}
	s.mu.Unlock()
	a := &adapter{cfg: Config{URL: s.URL, Server: "mlx"}, http: s.Client()}
	if _, err := a.refresh(ctx); err != nil {
		t.Fatalf("first list: %v", err)
	}
	s.mu.Lock()
	s.models = []string{"qwen3.6-35b-a3b", "gemma-4-26b"}
	s.mu.Unlock()
	changed, err := a.refresh(ctx)
	if err != nil {
		t.Fatalf("second list: %v", err)
	}
	if changed {
		t.Error("the same model set in a different order was read as a change, so this node " +
			"republishes its whole advert every tick for a list that never moved")
	}

	// The same adapter on a discrete-GPU box: the operator declares the number
	// and §8's filter gets to do its job.
	sized := &adapter{cfg: Config{URL: s.URL, Server: "vllm", VRAM: 16 << 30}, models: want}
	if got := sized.caps()[0].Requires["vram_bytes"]; got != 16<<30 {
		t.Errorf("requires vram_bytes = %d, want the declared 16 GiB", got)
	}
}

// llmCaps is the llm.generate half of a published advert, which is the artefact
// §8 filters and scores.
func llmCaps(ad *fabricv0.Advert) []*fabricv0.Capability {
	var out []*fabricv0.Capability
	for _, c := range ad.GetCaps() {
		if c.GetName() == "llm.generate" {
			out = append(out, c)
		}
	}
	return out
}

// A worker whose model server is down must not come up: it would heartbeat,
// look healthy, advertise nothing, and never be placed on (§6) — the failure
// mode an operator only discovers when the work silently does not run.
func TestRegisterRefusesAServerItCannotList(t *testing.T) {
	f := openFabric(t)
	// A port nothing listens on: httptest hands out a real one and closes it.
	dead := httptest.NewServer(http.NotFoundHandler())
	url := dead.URL
	dead.Close()

	err := Register(t.Context(), f, Config{URL: url, Server: "mlx", Log: quiet()})
	if err == nil {
		t.Fatal("Register succeeded against a server that is not there; the worker would " +
			"advertise nothing and be placed on never")
	}
	if !strings.Contains(err.Error(), "/v1/models") {
		t.Errorf("error %v, want it to name the discovery call an operator has to fix", err)
	}

	// And an empty list is the same failure with a live server.
	empty := newServer(t)
	if err := Register(t.Context(), f, Config{URL: empty.URL, Log: quiet()}); err == nil {
		t.Fatal("Register succeeded against a server that lists no model")
	}
}

// The handler is the model's only route to the GPU: what it POSTs is what runs,
// and what it returns is what the queue's accounting and the caller both read.
// Usage is not decoration here — §17 row 2's per-node tok/s is computed from
// completion_tokens, and a handler that dropped it would report zero throughput
// for work that really ran.
func TestTheHandlerPostsTheNamedModelAndReportsItsUsage(t *testing.T) {
	ctx := t.Context()
	s := newServer(t, "qwen3.6-35b-a3b", "gemma-4-26b")
	f := openFabric(t)
	if err := Register(ctx, f, Config{URL: s.URL, Server: "mlx", Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	out, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{
			Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
			Model:     "gemma-4-26b",
			MaxTokens: 32,
		}, fabric.Timeout(10*time.Second))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if ask := s.lastAsk(t); ask.Model != "gemma-4-26b" || ask.MaxTokens != 32 {
		t.Errorf("POST body = %+v, want the named model and its max_tokens", ask)
	}
	if out.GetText() != "hello from gemma-4-26b" {
		t.Errorf("text = %q, want the answer for the model that was asked for", out.GetText())
	}
	if out.GetModel() != "gemma-4-26b" {
		t.Errorf("reply names %q, want the model the call was placed on", out.GetModel())
	}
	if out.GetUsage().GetCompletionTokens() != 3 || out.GetUsage().GetPromptTokens() != 7 {
		t.Errorf("usage = %v, want the counts the server reported", out.GetUsage())
	}
}

// A thinking model that hits max_tokens mid-thought answers with an empty
// content and its whole output in reasoning_content. Returning "" there tells a
// caller the model said nothing, which is indistinguishable from a stall — and
// on this fleet that is the ordinary case at max_tokens 32, not an edge.
func TestAThinkingModelsOutputIsNotReportedAsSilence(t *testing.T) {
	s := newServer(t, "qwen3.6-35b-a3b")
	s.reasoning = true
	out, err := openaiwire.Chat(t.Context(), s.Client(), s.URL, "qwen3.6-35b-a3b",
		&fabricv0.GenerateRequest{Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatalf("chat: %v", err)
	}
	if !strings.Contains(out.GetText(), "still thinking") {
		t.Errorf("text = %q, want the reasoning_content the model actually produced", out.GetText())
	}
}

// Invariant XI, from the adapter's side: placement reserved one instance's
// VRAM, and a body naming another must be refused rather than quietly run —
// otherwise a model the fabric never booked runs against another one's
// reservation. The refusal is a schema error because it is the caller's own two
// fields disagreeing, and the request must never reach the server at all.
func TestARequestThatContradictsThePlacedModelIsRefused(t *testing.T) {
	ctx := t.Context()
	s := newServer(t, "qwen3.6-35b-a3b", "gemma-4-26b")
	f := openFabric(t)
	if err := Register(ctx, f, Config{URL: s.URL, Server: "mlx", Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	id, err := fabric.Submit(ctx, f, "llm.generate", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		Model:    "gemma-4-26b",
	}, fabric.Attr("model", "qwen3.6-35b-a3b"))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	_, err = fabric.Await[*fabricv0.GenerateReply](ctx, f, id)
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != fabric.ErrSchemaMismatch.Code {
		t.Fatalf("await = %v, want SCHEMA_MISMATCH: the task was placed on qwen3.6 and the body asks for gemma", err)
	}
	s.mu.Lock()
	asked := len(s.asked)
	s.mu.Unlock()
	if asked != 0 {
		t.Errorf("the server was asked %d times; a contradicted placement must not reach the GPU", asked)
	}

	// An unplaced call (the Command lane takes no reservation) has nothing to
	// contradict, so the adapter picks: what the caller named, else its own.
	if got, err := openaiwire.Model(ctx, "", "fallback"); err != nil || got != "fallback" {
		t.Errorf("Model(unplaced, unnamed) = %q, %v; want the adapter's own choice", got, err)
	}
}

// A model server that stops answering must stop claiming its models are
// resident. `loaded` is +50 in §8.1's score and that term is designed to
// dominate, so a claim left standing by a dead server does not merely age: it
// aims every llm.generate on the fabric at a backend that is not there, for as
// long as the worker itself keeps heartbeating, and each task placed on it
// burns an attempt against WORKER_LOST. §21's phase-4 round-3 row settled this
// for adapters/llamaswap; the sibling adapter has to obey it too or the fleet
// routes to whichever of the two lies.
func TestADeadServerStopsClaimingItsModelsAreLoaded(t *testing.T) {
	f := openFabric(t)
	s := newServer(t, "qwen3.6-35b-a3b")
	a := &adapter{cfg: Config{URL: s.URL, Server: "mlx", Log: quiet()}, f: f, http: s.Client()}
	if _, err := a.refresh(t.Context()); err != nil {
		t.Fatalf("first list: %v", err)
	}
	if got := a.caps()[0].Attrs["loaded"]; got != "true" {
		t.Fatalf("loaded=%s against a live server", got)
	}
	s.Close()

	// The first failures leave the last good advert standing, for llamaswap's
	// reason: a restart of the model server must not cost the fleet its scores.
	for i := 1; i < probeGiveUp; i++ {
		changed, err := a.refresh(t.Context())
		if err == nil {
			t.Fatalf("probe %d succeeded against a closed server", i)
		}
		if changed {
			t.Fatalf("probe %d moved the advert; a %s blip would re-publish for nothing", i, refreshEvery)
		}
		if got := a.caps()[0].Attrs["loaded"]; got != "true" {
			t.Fatalf("probe %d already dropped loaded", i)
		}
	}
	changed, err := a.refresh(t.Context())
	if err == nil {
		t.Fatal("listing a closed server succeeded")
	}
	if !changed {
		t.Error("the giving-up probe reported no change, so the stale advert is never republished")
	}
	if got := a.caps()[0].Attrs["loaded"]; got != "false" {
		t.Errorf("loaded=%s after %d failed lists; §8 goes on scoring this node +50 for a server that is gone",
			got, probeGiveUp)
	}
	if len(a.caps()) != 1 {
		t.Errorf("the model list was dropped along with the residency claim; the names are still what the "+
			"server serves when it comes back, got %v", a.caps())
	}

	// caps() dropping the claim is only half of it: nothing reaches §8 until the
	// advert is published, and poll's whole job on this tick is that publish. So
	// take the same step poll takes and read the result the way the coordinator
	// does — through sched.CapOf, on the advert form. A publish that silently
	// carried the old attrs would leave this node +50 for a server that is gone.
	if err := a.provide(); err != nil {
		t.Fatalf("re-advertise after the give-up: %v", err)
	}
	got := sched.CapOf(f.Advert(), "llm.generate", nil, nil)
	if got.GetAttrs()["loaded"] != "false" {
		t.Errorf("placement reads loaded=%q off the republished advert, want false",
			got.GetAttrs()["loaded"])
	}
}

// The give-up is reported exactly once — on the probeGiveUp-th failed list —
// so if the publish that carries it fails, nothing retries it: refresh has no
// change left to report until the model set itself moves, and a server that is
// down does not move its model set. The advert would keep `loaded=true` for a
// corpse forever, which is the exact failure the liveness ticker exists to end.
// So a failed publish is owed, not dropped.
func TestAFailedReAdvertiseIsRetriedOnTheNextTick(t *testing.T) {
	ctx := t.Context()
	s := newServer(t, "qwen3.6-35b-a3b")
	a := &adapter{cfg: Config{URL: s.URL, Server: "mlx", Log: quiet()}, http: s.Client()}
	var calls int
	fail := true
	a.publish = func() error {
		calls++
		if fail {
			return errors.New("nats: no responders")
		}
		return nil
	}
	if _, err := a.refresh(ctx); err != nil {
		t.Fatalf("first list: %v", err)
	}
	s.Close()

	// The ticks before the give-up publish nothing: a blip must not cost the
	// fleet its scores (probeGiveUp-1 quiet ticks).
	pending := false
	for i := 1; i < probeGiveUp; i++ {
		pending = a.tick(ctx, pending)
		if calls != 0 || pending {
			t.Fatalf("tick %d published %d times (pending=%v) before the give-up", i, calls, pending)
		}
	}
	// The give-up tick: the publish is attempted and fails.
	if pending = a.tick(ctx, pending); calls != 1 {
		t.Fatalf("the give-up tick published %d times, want 1", calls)
	}
	if !pending {
		t.Fatal("a failed re-advertise was dropped, so loaded=true stands for a dead server until " +
			"its model list moves — which a dead server never does")
	}
	// The next tick owes it, even though refresh reports no further change.
	fail = false
	if pending = a.tick(ctx, pending); calls != 2 {
		t.Fatalf("the tick after a failed publish published %d times, want a retry", calls)
	}
	if pending {
		t.Error("a successful re-advertise stayed owed, so this adapter republishes its whole advert " +
			"every tick from here on")
	}
	// And once it lands it stops: nothing changed, nothing owed, nothing sent.
	if pending = a.tick(ctx, pending); calls != 2 || pending {
		t.Errorf("after the retry landed, publishes=%d pending=%v; want the ticker quiet again", calls, pending)
	}
}

// A hosted provider is not a model server, and the two ways it differs are the
// two things this checks.
//
// It lists a catalogue: openrouter.ai answers /v1/models with 427 entries, and
// this adapter advertises one capability per model — so without the allowlist a
// node pointed at it puts 427 capabilities in the advert §6 heartbeats every
// five seconds, and §8 scores all of them on every placement.
//
// And it demands a key on BOTH requests, which is why the header is asserted
// twice rather than once. A key sent only on the completion leaves Register
// dead on a 401 with nothing to advertise; a key sent only on the list gives a
// worker that comes up healthy, advertises models, and 401s every task placed
// on it — the failure that costs a lease instead of a startup.
func TestACatalogueIsNarrowedToTheAllowlistAndTheKeyReachesBothRequests(t *testing.T) {
	ctx := t.Context()
	s := newServer(t, "anthropic/claude-opus-5", "meta/llama-4-400b", "qwen/qwen3.6", "z-ai/glm-5")
	f := openFabric(t)
	err := Register(ctx, f, Config{URL: s.URL, Server: "openrouter", APIKey: "sk-or-v1-secret",
		Models: []string{"qwen/qwen3.6", "anthropic/claude-opus-5", "nobody/serves-this"}, Log: quiet()})
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	// Two, not four and not three: the allowlist narrows the catalogue, and a
	// name nobody serves cannot be conjured into the advert by asking for it.
	caps := llmCaps(f.Advert())
	want := []string{"anthropic/claude-opus-5", "qwen/qwen3.6"}
	if len(caps) != len(want) {
		t.Fatalf("advert has %d llm.generate capabilities, want %d: the allowlist is what keeps a "+
			"427-model catalogue out of every heartbeat", len(caps), len(want))
	}
	for i, c := range caps {
		if c.GetAttrs()["model"] != want[i] {
			t.Errorf("advert[%d] model = %q, want %q", i, c.GetAttrs()["model"], want[i])
		}
	}

	if _, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{
			Model:    "qwen/qwen3.6",
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		}, fabric.Timeout(10*time.Second)); err != nil {
		t.Fatalf("generate: %v", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, path := range []string{"/v1/models", "/v1/chat/completions"} {
		got := s.auth[path]
		if len(got) == 0 {
			t.Fatalf("%s was never requested", path)
		}
		for _, h := range got {
			if h != "Bearer sk-or-v1-secret" {
				t.Errorf("%s saw Authorization %q, want the bearer key: a provider that gets no "+
					"key on this path 401s it", path, h)
			}
		}
	}
}

func TestCloudPlacementAttrsArePresentInitiallyWithoutLeakingProviderKeyToCostURL(t *testing.T) {
	ctx := t.Context()
	provider := newServer(t, "z-ai/glm-4.6")
	var costAuth string
	prices := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		costAuth = r.Header.Get("Authorization")
		json.NewEncoder(w).Encode(map[string]any{
			"z-ai/glm-4.6": map[string]float64{"prompt": 0.4, "completion": 1.75},
		})
	}))
	t.Cleanup(prices.Close)

	f := openFabric(t)
	if err := Register(ctx, f, Config{
		URL: provider.URL, Server: "openrouter", Locality: "cloud", CostURL: prices.URL,
		APIKey: "provider-secret", Models: []string{"z-ai/glm-4.6"}, Log: quiet(),
	}); err != nil {
		t.Fatal(err)
	}
	caps := llmCaps(f.Advert())
	if len(caps) != 1 {
		t.Fatalf("llm capabilities = %d, want 1", len(caps))
	}
	attrs := caps[0].GetAttrs()
	for key, want := range map[string]string{
		"model": "z-ai/glm-4.6", "locality": "cloud", "state": "warm",
		"cost_in": "0.4000", "cost_out": "1.7500",
	} {
		if got := attrs[key]; got != want {
			t.Errorf("attr %s = %q, want %q (all attrs: %v)", key, got, want, attrs)
		}
	}
	if costAuth != "" {
		t.Errorf("pricing endpoint received Authorization header; provider credentials crossed origins")
	}
}
