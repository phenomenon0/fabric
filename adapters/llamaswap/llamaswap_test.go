package llamaswap

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/openaiwire"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker"
	"github.com/phenomenon0/fabric/sched"
)

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// The config is the advert's source of truth (§15: one Provide per model in
// config.yaml), so everything §8.2 puts in the advert has to survive this
// parse: the name llama-swap answers to, the context it was started with, the
// weights file the reservation is computed from, and the eviction cost the
// score reads.
//
// The traps are all real ones from this machine's config: macros are used
// before they are defined in the command, --mmproj contains "-m" and must not
// be mistaken for the weights, a commented-out model is not a model, and
// evict_costs is keyed by the short names in matrix.vars rather than by model.
func TestTheConfigParseKeepsWhatTheAdvertNeeds(t *testing.T) {
	models, err := parseConfig(strings.NewReader(`
healthCheckTimeout: 600

macros:
  llama_server: /opt/llama-server
  models_dir: /models
  gpu_flags: -ngl 99 -c 262144 -fa on --cache-type-k q4_0

models:
  "qwen3.5-9b":
    cmd: >
      ${llama_server}
      --port ${PORT}
      -m ${models_dir}/Qwen3.5-9B-Q4_K_M.gguf
      --mmproj ${models_dir}/mmproj-F16.gguf
      ${gpu_flags}
    proxy: http://127.0.0.1:${PORT}
    aliases:
      - fast

  # "rocinante-12b":
  #   cmd: >
  #     ${llama_server} -m ${models_dir}/Rocinante.gguf -c 8192

  "bonsai-27b":
    vram: 9000000000   # not llama-swap's schema and not read: an unknown key
    cmd: >
      ${llama_server} --port ${PORT} -m ${models_dir}/Bonsai-27B.gguf -ngl 99 -c 16384

  "spelled-out":
    cmd: >
      ${llama_server} --port ${PORT} --model ${models_dir}/Spelled.gguf --ctx-size 8192

matrix:
  vars:
    q9: qwen3.5-9b
    B: bonsai-27b

  evict_costs:
    B: 10   # small, cheap to reload
`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := []Model{
		{Name: "qwen3.5-9b", Path: "/models/Qwen3.5-9B-Q4_K_M.gguf", Ctx: 262144},
		{Name: "bonsai-27b", Path: "/models/Bonsai-27B.gguf", Ctx: 16384, SwapCost: 10},
		// llama.cpp takes --model/--ctx-size as readily as -m/-c and
		// llama-swap execs the cmd verbatim, so a config written that way is a
		// working config. Missing the long forms did not fail loudly: the
		// model dropped out of the advert, or worse kept its weights and read
		// Ctx as 0, which under-books the KV half of §8.2's reservation on the
		// one node that is supposed to keep the ledger honest.
		{Name: "spelled-out", Path: "/models/Spelled.gguf", Ctx: 8192},
	}
	if len(models) != len(want) {
		t.Fatalf("parsed %v, want %v: a commented-out model is not a model, and every "+
			"advertised name is one llama-swap will actually be asked for", models, want)
	}
	for i := range want {
		if models[i] != want[i] {
			t.Errorf("model %d = %+v, want %+v", i, models[i], want[i])
		}
	}
}

// Indent width is the author's choice, not the schema's: llama-swap reads a
// four-space config exactly like a two-space one. A parser that hard-codes two
// finds no models in it, and this adapter refuses to register at all when it
// has none — a hostile failure for a file the proxy itself is happy with.
func TestAFourSpaceConfigParsesTheSame(t *testing.T) {
	models, err := parseConfig(strings.NewReader(`
macros:
    models_dir: /models

models:
    "qwen3.5-9b":
        cmd: >
            /opt/llama-server -m ${models_dir}/Qwen.gguf -c 4096

matrix:
    vars:
        q: qwen3.5-9b
    evict_costs:
        q: 30
`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := []Model{{Name: "qwen3.5-9b", Path: "/models/Qwen.gguf", Ctx: 4096, SwapCost: 30}}
	if len(models) != 1 || models[0] != want[0] {
		t.Fatalf("parsed %+v, want %+v", models, want)
	}
}

// swap is a stand-in llama-swap: /running says what is resident and
// /v1/chat/completions answers in the OpenAI shape. It records the request
// bodies, because "the handler POSTs the model name" is the one thing that
// decides which weights actually run.
type swap struct {
	*httptest.Server
	mu     sync.Mutex
	ready  []string
	asked  []openaiwire.ChatRequest
	status int
	// unloadStatus and unloads exercise the backend-specific lifecycle seam;
	// no test may accidentally pass by calling the unsafe all-model endpoint.
	unloadStatus int
	unloads      []string
	events       []string
	active       int
	maxActive    int
}

func newSwap(t *testing.T, ready ...string) *swap {
	s := &swap{ready: ready, status: http.StatusOK, unloadStatus: http.StatusOK}
	mux := http.NewServeMux()
	mux.HandleFunc("/running", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.events = append(s.events, "running")
		defer s.mu.Unlock()
		type ent struct {
			Model string `json:"model"`
			State string `json:"state"`
		}
		out := struct {
			Running []ent `json:"running"`
		}{}
		for _, m := range s.ready {
			out.Running = append(out.Running, ent{Model: m, State: "ready"})
		}
		json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/api/models/unload/", func(w http.ResponseWriter, r *http.Request) {
		model, err := url.PathUnescape(strings.TrimPrefix(r.URL.Path, "/api/models/unload/"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.events = append(s.events, "unload")
		code := s.unloadStatus
		if code >= http.StatusOK && code < http.StatusMultipleChoices {
			s.unloads = append(s.unloads, model)
			ready := s.ready[:0]
			for _, current := range s.ready {
				if current != model {
					ready = append(ready, current)
				}
			}
			s.ready = ready
		}
		s.mu.Unlock()
		w.WriteHeader(code)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req openaiwire.ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.events = append(s.events, "chat")
		s.asked = append(s.asked, req)
		s.active++
		if s.active > s.maxActive {
			s.maxActive = s.active
		}
		code := s.status
		s.mu.Unlock()
		if code != http.StatusOK {
			s.mu.Lock()
			s.active--
			s.mu.Unlock()
			http.Error(w, "model failed to start", code)
			return
		}
		s.mu.Lock()
		s.ready = []string{req.Model}
		s.active--
		s.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]any{
			// What llama.cpp actually echoes: the file it was started with, not
			// the alias llama-swap routes on. A stub that echoed req.Model back
			// could not tell whether the adapter reports the name placement
			// chose or whatever the server said.
			"model": "/models/" + req.Model + "-Q4_K_M.gguf",
			"choices": []map[string]any{
				{"message": map[string]string{"role": "assistant", "content": "hello from " + req.Model}},
			},
			"usage": map[string]int{"prompt_tokens": 7, "completion_tokens": 3},
		})
	})
	s.Server = httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func (s *swap) lastAsk(t *testing.T) openaiwire.ChatRequest {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.asked) == 0 {
		t.Fatal("llama-swap was never asked for a completion")
	}
	return s.asked[len(s.asked)-1]
}

type model struct {
	name string
	size int64
}

// testConfig writes a config for two models whose weights files exist, so the
// file-size half of §8.2's reservation is exercised rather than stubbed.
//
// The models are a slice, not a map: parseConfig promises config order (the
// advert's first entry is what an unplaced call with no resident model falls
// back to), and a map would have shuffled the file it writes on every run.
func testConfig(t *testing.T, models ...model) string {
	t.Helper()
	dir := t.TempDir()
	body := "macros:\n  models_dir: " + dir + "\n\nmodels:\n"
	for _, m := range models {
		name, size := m.name, m.size
		path := filepath.Join(dir, name+".gguf")
		if err := os.WriteFile(path, make([]byte, size), 0o644); err != nil {
			t.Fatalf("weights: %v", err)
		}
		body += "  \"" + name + "\":\n    cmd: >\n      /opt/llama-server -m ${models_dir}/" +
			name + ".gguf -ngl 99 -c 1024\n"
	}
	body += "\nmatrix:\n  vars:\n    a: big\n  evict_costs:\n    a: 45\n"
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("config: %v", err)
	}
	return path
}

func openFabric(t *testing.T) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Objects: dir, Store: filepath.Join(dir, "fabric.db"), Log: quiet(),
		Resources: fabric.Resources{"vram_bytes": 24 << 30},
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	return f
}

// §15's line for this adapter: one Provide per model, advert carries `loaded`
// and `swap_cost_s`, requires carries the VRAM. That advert is the whole
// interface between llama-swap and §8 — the coordinator never asks the GPU
// anything — so every field of it is load-bearing:
//
//   - `model` is what the handler will POST, so a wrong one runs other weights;
//   - `loaded` is §8.1's residency term, worth 50 points and 40-60 seconds;
//   - `swap_cost_s` is what makes a cold placement a priced decision;
//   - `vram_bytes` is what stops the fabric from double-booking the card.
func TestTheAdvertIsOnePricedEntryPerModel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	// 4 KiB of "weights" so the reservation is file size + ctx·KV and not a
	// round number that could come from anywhere.
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})

	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	a := testAdapter(t, ctx, f, s.URL, conf)

	caps := a.caps()
	if len(caps) != 2 {
		t.Fatalf("advert has %d entries, want one per model in the config", len(caps))
	}
	byModel := map[string]fabric.Capability{}
	for _, c := range caps {
		if c.Name != "llm.generate" {
			t.Errorf("capability name = %q, want llm.generate for every model", c.Name)
		}
		if c.Attrs["server"] != "llama-swap" {
			t.Errorf("server attr = %q, want llama-swap", c.Attrs["server"])
		}
		byModel[c.Attrs["model"]] = c
	}
	big, ok := byModel["big"]
	if !ok {
		t.Fatalf("no advert for the resident model; got %v", byModel)
	}
	if big.Attrs["loaded"] != "true" {
		t.Errorf("resident model advertises loaded=%q, want true: without it §8 scores a "+
			"model that is already in VRAM the same as one that costs a 40-60 s swap",
			big.Attrs["loaded"])
	}
	if byModel["small"].Attrs["loaded"] != "false" {
		t.Errorf("cold model advertises loaded=%q, want false", byModel["small"].Attrs["loaded"])
	}
	if big.Attrs["swap_cost_s"] != "45" {
		t.Errorf("swap_cost_s = %q, want 45 from matrix.evict_costs: a cold placement that "+
			"is not priced is not a decision", big.Attrs["swap_cost_s"])
	}
	if big.Attrs["ctx"] != "1024" {
		t.Errorf("ctx = %q, want 1024", big.Attrs["ctx"])
	}
	if got, want := big.Requires["vram_bytes"], int64(4096+1024*kvBytesPerToken); got != want {
		t.Errorf("vram_bytes = %d, want %d (weights + ctx·KV): a model advertised with no "+
			"reservation lets the fabric book VRAM llama-swap has already spent", got, want)
	}

	// And §8's chooser takes the resident one out of that advert. This is the
	// placement claim the adapter exists to make: two models, same capability
	// name, and the difference is 40-60 seconds.
	if got := sched.CapOf(protoCaps(caps), "llm.generate", nil, nil); got.GetAttrs()["model"] != "big" {
		t.Errorf("placement picked %q, want big: the loaded model is the one already in VRAM",
			got.GetAttrs()["model"])
	}
}

// The handler is the other half: one OpenAI-shaped POST carrying the model
// name. An unnamed model resolves to the resident one, because the caller who
// did not care still pays the swap if the adapter picks wrong.
func TestTheHandlerPostsTheModelAndAnswersInProto(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}

	out, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{
			Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
			Model:     "small",
			MaxTokens: 16,
		})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if out.GetText() != "hello from small" {
		t.Errorf("text = %q, want the answer for the model that was asked for", out.GetText())
	}
	if out.GetUsage().GetCompletionTokens() != 3 {
		t.Errorf("usage = %v, want the counts llama-swap reported", out.GetUsage())
	}
	ask := s.lastAsk(t)
	if ask.Model != "small" || ask.MaxTokens != 16 {
		t.Errorf("POST body = %+v, want the named model and its max_tokens: llama-swap "+
			"loads whatever this field says", ask)
	}
	if len(ask.Messages) != 1 || ask.Messages[0].Content != "hi" {
		t.Errorf("messages = %v, want the request's own turn", ask.Messages)
	}

	// No model named: the adapter answers with what is already in VRAM.
	if _, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		}); err != nil {
		t.Fatalf("do without a model: %v", err)
	}
	if got := s.lastAsk(t).Model; got != "big" {
		t.Errorf("unnamed request went to %q, want the resident model big", got)
	}

	// A llama-swap that fails is a coded, retryable error and not a hang or a
	// zero-value reply (Invariant VIII): the model may simply be starting.
	s.mu.Lock()
	s.status = http.StatusInternalServerError
	s.mu.Unlock()
	_, err = fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}}})
	var ferr *fabric.Error
	if !asFabricError(err, &ferr) || !ferr.Retryable {
		t.Fatalf("a 500 from llama-swap = %v, want a retryable fabric.Error", err)
	}
}

func TestBrokerLifecycleUnloadsOnlyIdleModelBeforeGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "swap"}}, Model: "small",
	}); err != nil {
		t.Fatalf("cold model after idle replacement: %v", err)
	}
	s.mu.Lock()
	unloads := append([]string(nil), s.unloads...)
	events := append([]string(nil), s.events...)
	maxActive := s.maxActive
	s.mu.Unlock()
	if len(unloads) != 1 || unloads[0] != "big" {
		t.Fatalf("backend unloads = %v, want only idle big", unloads)
	}
	if maxActive != 1 {
		t.Fatalf("backend requests overlapped: max active=%d, want serialized model lifecycle", maxActive)
	}
	if !containsEventSequence(events, "running", "unload", "running", "chat") {
		t.Fatalf("lifecycle events = %v, want reobserve before generation", events)
	}
	snap := b.Snapshot()
	if len(snap.Devices) != 1 || len(snap.Devices[0].Models) != 1 || snap.Devices[0].Models[0].Model != "small" || snap.Devices[0].Used != snap.Devices[0].Models[0].Bytes {
		t.Fatalf("broker snapshot after replacement = %#v, want only small charged", snap)
	}
}

func TestUnloadFailurePreservesAccounting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	s.unloadStatus = http.StatusInternalServerError
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b}); err != nil {
		t.Fatalf("register: %v", err)
	}
	_, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "swap"}}, Model: "small",
	})
	if err == nil || !strings.Contains(err.Error(), "unload model") {
		t.Fatalf("failed unload error = %v, want backend unload failure", err)
	}
	snap := b.Snapshot()
	if len(snap.Devices) != 1 || snap.Devices[0].Used == 0 || snap.Devices[0].Uncertain {
		t.Fatalf("failed unload changed broker accounting = %#v, want known old resident retained", snap)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unloads) != 0 {
		t.Fatalf("failed unload recorded as successful: %v", s.unloads)
	}
	for _, event := range s.events {
		if event == "chat" {
			t.Fatalf("generation sent after unload failure: events=%v", s.events)
		}
	}
}

func containsEventSequence(events []string, want ...string) bool {
	for i := 0; i+len(want) <= len(events); i++ {
		matched := true
		for j := range want {
			if events[i+j] != want[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func TestFreshBrokerReconcilesResidentAfterAdapterRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	first, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	b2 := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	second, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	snap := b2.Snapshot()
	if len(snap.Devices) != 1 || !snap.Devices[0].Observed || snap.Devices[0].Used == 0 {
		t.Fatalf("fresh broker after adapter restart = %#v, want reconciled big resident", snap)
	}
}

func TestBrokerBackedObservationRejectsUnaccountedRunningModel(t *testing.T) {
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	a, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.residents([]runningModel{{Model: "not-in-config", State: "ready"}}); err == nil {
		t.Fatal("broker-backed observation accepted an unaccounted running model")
	}
	if _, err := a.residents([]runningModel{{Model: "big", State: "ready"}}); err != nil {
		t.Fatalf("known running model rejected: %v", err)
	}
}

func TestRunningProbeRequiresRunningFieldButAcceptsExplicitNull(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want int
		bad  bool
	}{
		{name: "missing", body: `{}`, bad: true},
		{name: "error object", body: `{"error":"starting"}`, bad: true},
		{name: "null", body: `{"running":null}`, want: 0},
		{name: "empty", body: `{"running":[]}`, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ts.Close()
			a := &adapter{cfg: Config{URL: ts.URL}, http: ts.Client()}
			got, err := a.fetchRunning(t.Context())
			if tc.bad {
				if err == nil {
					t.Fatalf("probe accepted malformed response %s", tc.body)
				}
				return
			}
			if err != nil || len(got) != tc.want {
				t.Fatalf("probe = %#v, %v; want %d models", got, err, tc.want)
			}
		})
	}
}

func TestBrokerDeviceRejectsDifferentLlamaSwapAuthority(t *testing.T) {
	s := newSwap(t, "big")
	other := newSwap(t)
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	if _, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b}); err != nil {
		t.Fatal(err)
	}
	if _, err := newAdapter(f, Config{URL: other.URL, ConfigPath: conf, Log: quiet(), Broker: b}); !errors.Is(err, resourcebroker.ErrAuthorityConflict) {
		t.Fatalf("different backend authority = %v, want ErrAuthorityConflict", err)
	}
}

// Residency changes without anyone telling the fabric — llama-swap swaps on
// demand — so the advert has to be re-read, and re-published only when it
// actually changed. A Provide is a full advert on the wire; doing one every 5 s
// per adapter would make advert traffic a function of how many adapters a node
// loads.
func TestResidencyIsRefreshedAndRepublishedOnlyWhenItChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	a := testAdapter(t, ctx, f, s.URL, conf)

	if changed, err := a.refresh(ctx); err != nil || changed {
		t.Errorf("refresh with nothing changed = %v (err %v), want no re-advert", changed, err)
	}
	s.mu.Lock()
	s.ready = []string{"small"}
	s.mu.Unlock()
	changed, err := a.refresh(ctx)
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if !changed {
		t.Fatal("llama-swap swapped models and the adapter did not notice: every placement " +
			"after this would score the wrong model as resident")
	}
	if a.resident() != "small" {
		t.Errorf("resident = %q, want small", a.resident())
	}
	if err := a.provide(); err != nil {
		t.Fatalf("re-advertise: %v", err)
	}
	if got := sched.CapOf(protoCaps(a.caps()), "llm.generate", nil, nil); got.GetAttrs()["model"] != "small" {
		t.Errorf("placement still picks %q after the swap", got.GetAttrs()["model"])
	}
}

// LIVE: the real llama-swap on this machine. Skipped, with the reason, when it
// is not up — a smoke test that fails on a laptop with no GPU is a test nobody
// runs, and one that silently passes without touching the backend is worse.
func TestLiveLlamaSwapAnswers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	const url = "http://127.0.0.1:8080"
	conf := filepath.Join(os.Getenv("HOME"), ".config/llama-swap/config.yaml")

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/running", nil)
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		t.Skipf("no llama-swap on %s (%v); start it to run this smoke test", url, err)
	}
	resp.Body.Close()
	if _, err := os.Stat(conf); err != nil {
		t.Skipf("no llama-swap config at %s (%v)", conf, err)
	}

	f := openFabric(t)
	if err := Register(ctx, f, Config{URL: url, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register against the real llama-swap: %v", err)
	}
	a := testAdapter(t, ctx, f, url, conf)
	if len(a.caps()) < 2 {
		t.Fatalf("real config advertises %d models; this test is about choosing between them",
			len(a.caps()))
	}
	loaded := a.resident()
	if loaded == "" {
		t.Skip("llama-swap has no model resident; nothing to place on without paying a swap")
	}
	// The placement claim, on the real advert: several models, one capability
	// name, and §8 takes the one that is already in VRAM.
	if got := sched.CapOf(protoCaps(a.caps()), "llm.generate", nil, nil); got.GetAttrs()["model"] != loaded {
		t.Errorf("placement picked %q out of the real advert, want the resident %q",
			got.GetAttrs()["model"], loaded)
	}

	out, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate",
		&fabricv0.GenerateRequest{
			Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: "Reply with the single word: ready"}},
			Model:     loaded,
			MaxTokens: 256,
		}, fabric.Timeout(2*time.Minute))
	if err != nil {
		t.Fatalf("live generate on %s: %v", loaded, err)
	}
	if strings.TrimSpace(out.GetText()) == "" {
		t.Errorf("live generate returned no text (model %q, usage %v)", out.GetModel(), out.GetUsage())
	}
	// The alias, not llama.cpp's echo of the GGUF path: the reply has to name
	// the instance the reservation was made against (Invariant XI), and a path
	// on the serving host is not a name any caller can ask for again.
	if got := out.GetModel(); got != loaded {
		t.Errorf("live reply names model %q, want the placed alias %q", got, loaded)
	}
	t.Logf("live %s: %q", out.GetModel(), strings.TrimSpace(out.GetText()))
}

// testAdapter is the adapter Register built, rebuilt from the same constructor
// so a test can drive refresh and read the advert without Register having to
// return a handle nothing in production would use.
func testAdapter(t *testing.T, ctx context.Context, f *fabric.Fabric, url, conf string) *adapter {
	t.Helper()
	a, err := newAdapter(f, Config{URL: url, ConfigPath: conf, Log: quiet()})
	if err != nil {
		t.Fatalf("adapter: %v", err)
	}
	if _, err := a.refresh(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	return a
}

// protoCaps is the advert as the coordinator sees it. Only the fields §8's
// chooser reads are needed here: it matches on name and attrs.
func protoCaps(caps []fabric.Capability) *fabricv0.Advert {
	out := &fabricv0.Advert{}
	for _, c := range caps {
		out.Caps = append(out.Caps, &fabricv0.Capability{Name: c.Name, Attrs: c.Attrs})
	}
	return out
}

// asFabricError unwraps: an error that crossed the worker lane arrives wrapped,
// and a bare type assertion would fail on exactly the transported errors these
// tests care about.
func asFabricError(err error, out **fabric.Error) bool {
	return errors.As(err, out)
}

// swaps counts how many times the model name changed between consecutive
// requests, which is what a swap costs on the real proxy: llama-swap evicts and
// reloads whenever it is asked for weights other than the ones in VRAM.
func (s *swap) swaps() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for i, a := range s.asked {
		if i > 0 && a.Model != s.asked[i-1].Model {
			n++
		}
	}
	return n
}

// §8.2's whole claim, end to end: placement picks the capability instance, and
// the instance is a model. Two tasks that name no model land on the one already
// in VRAM (§8.1's 50-point residency term) and cost zero swaps; a task that asks
// for the cold one costs exactly one, which is the 40-60 s the advert priced.
//
// The handler reads the choice from the assignment, not from the request body.
// It has to: the VRAM in `reserve` is the reserved instance's, so a handler that
// re-decided from the body could run 9 GiB of weights against a 4 GiB
// reservation and llama-swap would evict work the fabric still believes is
// resident (Invariant XI).
func TestPlacementPicksTheModelAndTheHandlerRunsThatOne(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}
	ask := func(opts ...fabric.TaskOption) *fabricv0.GenerateReply {
		t.Helper()
		id, err := fabric.Submit(ctx, f, "llm.generate", &fabricv0.GenerateRequest{
			Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		}, opts...)
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		out, err := fabric.Await[*fabricv0.GenerateReply](ctx, f, id)
		if err != nil {
			t.Fatalf("await: %v", err)
		}
		return out
	}

	if got := ask().GetModel(); got != "big" {
		t.Fatalf("unconstrained task ran on %q, want the resident big", got)
	}
	if got := ask().GetModel(); got != "big" {
		t.Fatalf("second unconstrained task ran on %q, want the resident big", got)
	}
	if n := s.swaps(); n != 0 {
		t.Errorf("%d swaps for two tasks the resident model could serve; §8.1's residency "+
			"term exists so this number is zero", n)
	}

	// Constrained to the cold model: §8's filter has only one instance left, so
	// the swap is a decision someone made, and it happens exactly once.
	if got := ask(fabric.Attr("model", "small")).GetModel(); got != "small" {
		t.Fatalf("task constrained to model=small ran on %q", got)
	}
	if n := s.swaps(); n != 1 {
		t.Errorf("swaps = %d, want exactly 1: one cold placement is one reload", n)
	}
}

// A request body that names a different model than placement reserved for is
// refused, not honoured. It is the only outcome that keeps the reservation
// honest — the coordinator booked `small`'s VRAM, and a handler that quietly ran
// `big` would have spent memory nothing accounted for — and the refusal is a
// schema error because it is the caller's own two fields disagreeing.
func TestARequestThatContradictsThePlacedModelIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	if err := Register(ctx, f, Config{URL: s.URL, ConfigPath: conf, Log: quiet()}); err != nil {
		t.Fatalf("register: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "llm.generate", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{{Role: "user", Content: "hi"}},
		Model:    "big",
	}, fabric.Attr("model", "small"))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	_, err = fabric.Await[*fabricv0.GenerateReply](ctx, f, id)
	var ferr *fabric.Error
	if !asFabricError(err, &ferr) || ferr.Code != fabric.ErrSchemaMismatch.Code {
		t.Fatalf("await = %v, want SCHEMA_MISMATCH: the task reserved small and the body asks for big", err)
	}
	s.mu.Lock()
	asked := len(s.asked)
	s.mu.Unlock()
	if asked != 0 {
		t.Errorf("llama-swap was asked %d times; a contradicted placement must not reach the GPU", asked)
	}
}

// A model whose weights file is not there cannot be sized, and §8.2's whole
// point is that the reservation is the file size: advertising it anyway would
// offer the fabric VRAM that does not exist, and placement would then book a
// zero-byte model onto a full card. llama-swap could not start it either — the
// path is the one it would exec with — so the honest advert is the other model
// alone, and a config where every model is unsizeable is a node with nothing
// to offer rather than a node advertising nothing priced.
func TestAModelWhoseWeightsAreMissingIsNotAdvertised(t *testing.T) {
	f := openFabric(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "here.gguf"), make([]byte, 4096), 0o644); err != nil {
		t.Fatalf("weights: %v", err)
	}
	write := func(body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("config: %v", err)
		}
		return path
	}
	conf := write("macros:\n  models_dir: " + dir + "\n\nmodels:\n" +
		"  \"here\":\n    cmd: >\n      /opt/llama-server -m ${models_dir}/here.gguf -c 1024\n" +
		"  \"gone\":\n    cmd: >\n      /opt/llama-server -m ${models_dir}/gone.gguf -c 1024\n")

	a, err := newAdapter(f, Config{URL: "http://127.0.0.1:0", ConfigPath: conf, Log: quiet()})
	if err != nil {
		t.Fatalf("adapter: %v", err)
	}
	caps := a.caps()
	if len(caps) != 1 || caps[0].Attrs["model"] != "here" {
		t.Fatalf("advert = %v, want only the model that could be sized: an entry with no "+
			"reservation lets placement book weights nothing measured", caps)
	}

	// Every model unsizeable: Register refuses. A worker that registered here
	// would heartbeat an llm.generate advert it cannot serve, and §8 would keep
	// choosing it — a placement that fails at the GPU instead of at startup.
	allGone := write("models:\n  \"gone\":\n    cmd: >\n      /opt/llama-server -m " +
		filepath.Join(dir, "nothing.gguf") + " -c 1024\n")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := Register(ctx, f, Config{URL: "http://127.0.0.1:0", ConfigPath: allGone, Log: quiet()}); err == nil {
		t.Fatal("Register succeeded on a config with no model this node can serve; " +
			"it must refuse rather than advertise an empty llm.generate")
	}
}

// `loaded` is worth +50 in §8's score, so a stale true is not merely old: it
// aims every llm.generate on the fabric at a model on a server that is not
// answering, and keeps doing it for as long as the worker heartbeats. After
// probeGiveUp consecutive failures the advert drops back to "nothing is known
// to be resident", which is both true and the thing that makes another node
// win. One or two failures must NOT do that — llama-swap restarts, and losing
// residency scores across the fleet for a 5 s blip is its own outage.
func TestAWedgedLlamaSwapEventuallyStopsClaimingResidency(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	a := testAdapter(t, ctx, f, s.URL, conf)
	if a.resident() != "big" {
		t.Fatalf("resident = %q before the outage, want big", a.resident())
	}

	// The proxy stops answering. httptest's listener is closed, so every probe
	// is a transport error — the same shape as llama-swap being down.
	s.Close()
	for i := 1; i < probeGiveUp; i++ {
		changed, err := a.refresh(ctx)
		if err == nil {
			t.Fatalf("probe %d succeeded against a closed server", i)
		}
		if changed {
			t.Fatalf("probe %d of %d dropped residency; a restart of llama-swap must not "+
				"cost the fleet its residency scores", i, probeGiveUp)
		}
		if a.resident() != "big" {
			t.Fatalf("resident = %q after %d failures, want big still", a.resident(), i)
		}
	}
	changed, err := a.refresh(ctx)
	if err == nil {
		t.Fatal("probe succeeded against a closed server")
	}
	if !changed {
		t.Fatalf("after %d failed probes the advert was not republished: the resident set "+
			"changed and §8 is still scoring the old one +50", probeGiveUp)
	}
	if a.resident() != "" {
		t.Errorf("resident = %q after giving up, want none: nothing is known to be in the "+
			"VRAM of a server that will not answer", a.resident())
	}
	for _, c := range a.caps() {
		if c.Attrs["loaded"] != "false" {
			t.Errorf("advert still claims %s is loaded after llama-swap went away",
				c.Attrs["model"])
		}
	}
}

// The give-up is reported exactly once — on the probeGiveUp-th failed probe —
// so if the publish carrying it fails, nothing retries it: refresh has no
// further change to report until residency moves, and a proxy that is down
// never moves its residency. The advert would keep claiming a model is in the
// VRAM of a server that is gone, which is +50 on every placement for as long as
// the worker heartbeats. So a failed publish is owed, not dropped.
//
// The twin of adapters/openai's test, because the two adapters have the same
// ticker and the fleet routes to whichever of them lies.
func TestAFailedReAdvertiseIsRetriedOnTheNextTick(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newSwap(t, "big")
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	a := testAdapter(t, ctx, f, s.URL, conf)
	var calls int
	fail := true
	a.publish = func() error {
		calls++
		if fail {
			return errors.New("nats: no responders")
		}
		return nil
	}
	s.Close()

	pending := false
	for i := 1; i < probeGiveUp; i++ {
		pending = a.tick(ctx, pending)
		if calls != 0 || pending {
			t.Fatalf("tick %d published %d times (pending=%v) before the give-up", i, calls, pending)
		}
	}
	if pending = a.tick(ctx, pending); calls != 1 {
		t.Fatalf("the give-up tick published %d times, want 1", calls)
	}
	if !pending {
		t.Fatal("a failed re-advertise was dropped, so this node keeps claiming residency on a " +
			"proxy that is gone until residency moves — which it never will")
	}
	fail = false
	if pending = a.tick(ctx, pending); calls != 2 {
		t.Fatalf("the tick after a failed publish published %d times, want a retry", calls)
	}
	if pending {
		t.Error("a successful re-advertise stayed owed, so this adapter republishes its whole " +
			"advert every tick from here on")
	}
	if pending = a.tick(ctx, pending); calls != 2 || pending {
		t.Errorf("after the retry landed, publishes=%d pending=%v; want the ticker quiet again", calls, pending)
	}
}
