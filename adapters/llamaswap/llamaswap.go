// Package llamaswap is BLUEPRINT §15's first adapter: `llm.generate` served by
// the llama-swap proxy that is already this machine's VRAM arbiter.
//
// It is the adapter §8.2 is about. The fabric does not decide which model is in
// VRAM and never runs nvidia-smi to find out: llama-swap owns the GPU, this
// adapter reports what llama-swap says is resident (`loaded`) and what evicting
// it would cost (`swap_cost_s`), and §8's score does the rest. If placement
// picks a cold model the handler simply makes the request and llama-swap swaps
// — the cost was in the advert, so the choice was informed (Invariant XI).
package llamaswap

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Config is §15.1's second line: where llama-swap listens and where its config
// lives. Everything else is read out of that file.
type Config struct {
	URL        string // "http://127.0.0.1:8080"
	ConfigPath string // "~/.config/llama-swap/config.yaml"
	Log        *slog.Logger
}

const (
	// refreshEvery is how often `loaded` is re-read. llama-swap swaps on
	// demand, so residency changes without anyone telling the fabric; 5 s is
	// §6's heartbeat period, which is also the shortest interval at which a
	// changed advert can reach the coordinator anyway.
	refreshEvery = 5 * time.Second

	// probeTimeout bounds GET /running. It shares the generation client, whose
	// 10-minute timeout is sized for a cold swap; a residency probe that
	// inherited it would let a wedged llama-swap hold the 5 s ticker for ten
	// minutes and leave the advert claiming a model is resident the whole time.
	probeTimeout = 2 * time.Second

	// callTimeout bounds one generation. A cold model is a 40-60 s swap (§8.1)
	// before a token is produced, and the timeout has to be longer than the
	// worst swap or every cold placement fails instead of being slow.
	callTimeout = 10 * time.Minute

	// kvBytesPerToken is §8.2's "KV estimate", one number for every model.
	// llama.cpp's real figure is 2·n_layer·n_kv_head·head_dim·bytes_per_element
	// and none of those are in llama-swap's config — they are in the GGUF
	// header. 24 KiB/token is the middle of this machine's models at the q4_0
	// KV cache the config sets.
	//
	// ponytail: read the GGUF header the day a model is mis-reserved badly
	// enough to starve a real co-tenant. The reservation only has to stop the
	// fabric from double-booking VRAM llama-swap has already spent; llama-swap
	// remains the arbiter either way.
	kvBytesPerToken = 24 << 10
)

type adapter struct {
	cfg    Config
	f      *fabric.Fabric
	http   *http.Client
	log    *slog.Logger
	models []Model
	vram   map[string]int64 // model name -> its reservation

	mu     sync.Mutex
	loaded map[string]bool
	// fails counts consecutive probe failures. A stale `loaded` is worth +50 in
	// §8's score, so re-advertising the last good snapshot while llama-swap is
	// down aims every llm.generate on the fabric at a model that is not there.
	fails int
}

// probeGiveUp is how many consecutive failed probes make the advert drop back
// to "nothing is resident". Three at refreshEvery is 15 s, the same window §6
// gives a worker's advert before placement stops believing it — long enough
// that a restart of llama-swap does not cost the fleet its residency scores,
// short enough that a wedged one stops attracting work.
const probeGiveUp = 3

// Register advertises one `llm.generate` per model in llama-swap's config and
// serves them all with one handler (§15: an adapter is one Register that calls
// Provide a few times).
//
// ctx is the lifetime of the residency refresh, which §15's signature has
// nowhere to put: an adapter that goes on polling llama-swap after its fabric
// is closed is a goroutine leak in every test that registers one.
func Register(ctx context.Context, f *fabric.Fabric, cfg Config) error {
	a, err := newAdapter(f, cfg)
	if err != nil {
		return err
	}
	// A residency probe that fails is a warning, not a refusal: llama-swap is a
	// systemd user service that may still be starting, the models are real
	// either way, and the ticker corrects the advert within 5 s of it coming
	// up. Everything is advertised cold until then, which is the honest
	// reading of "nothing is resident".
	if _, err := a.refresh(ctx); err != nil {
		a.log.Warn("fabric/llamaswap: residency unknown at register", "url", a.cfg.URL, "err", err)
	}
	if err := a.provide(); err != nil {
		return err
	}
	go a.poll(ctx)
	return nil
}

// newAdapter is everything Register does before it touches the network: defaults,
// the config, and one reservation per model. Split out because a test that wants
// to read the advert needs exactly this and nothing else, and a second copy of
// the sizing loop in the test file is a second definition of what §8.2 reserves.
func newAdapter(f *fabric.Fabric, cfg Config) (*adapter, error) {
	if cfg.URL == "" {
		cfg.URL = "http://127.0.0.1:8080"
	}
	if cfg.ConfigPath == "" {
		cfg.ConfigPath = filepath.Join(os.Getenv("HOME"), ".config", "llama-swap", "config.yaml")
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	models, err := LoadConfig(cfg.ConfigPath)
	if err != nil {
		return nil, err
	}
	a := &adapter{
		cfg: cfg, f: f, http: &http.Client{Timeout: callTimeout}, log: cfg.Log,
		vram: map[string]int64{}, loaded: map[string]bool{},
	}
	for _, m := range models {
		size, err := reserve(m)
		if err != nil {
			// A model whose weights cannot be sized is a model llama-swap
			// cannot start either (the path is the one it would exec with), and
			// advertising it with no reservation would offer the fabric VRAM
			// that does not exist. Skipped loudly, not silently.
			a.log.Warn("fabric/llamaswap: not advertising a model that cannot be sized",
				"model", m.Name, "path", m.Path, "err", err)
			continue
		}
		a.models = append(a.models, m)
		a.vram[m.Name] = size
	}
	if len(a.models) == 0 {
		return nil, fmt.Errorf("fabric/llamaswap: %s names no model this node can serve", cfg.ConfigPath)
	}
	return a, nil
}

// reserve is §8.2's rule: the model's file size plus a KV estimate.
//
// ponytail: no operator override. A `vram:` key in the model block was read
// here and is not, because llama-swap's schema has no such key — nothing ever
// wrote one, so the branch was an untested path guarding a config this adapter
// invented. Add it back as a real key on Config the day the heuristic is
// measurably wrong for a model on this node.
func reserve(m Model) (int64, error) {
	if m.Path == "" {
		return 0, fmt.Errorf("no -m weights file in its command")
	}
	st, err := os.Stat(m.Path)
	if err != nil {
		return 0, err
	}
	return st.Size() + int64(m.Ctx)*kvBytesPerToken, nil
}

// provide republishes the whole advert: one capability per model, differing in
// attrs. §8's filter picks between them and §8.1's score prefers the resident
// one, which is the only routing decision this adapter makes.
func (a *adapter) provide() error {
	return fabric.ProvideAll(a.f, a.caps(), a.generate)
}

// caps is the advert itself, split out so a test can read what this adapter
// would publish without a bus in the way.
func (a *adapter) caps() []fabric.Capability {
	a.mu.Lock()
	loaded := make(map[string]bool, len(a.loaded))
	for k, v := range a.loaded {
		loaded[k] = v
	}
	a.mu.Unlock()

	caps := make([]fabric.Capability, 0, len(a.models))
	for _, m := range a.models {
		caps = append(caps, fabric.Capability{
			Name: "llm.generate",
			Attrs: map[string]string{
				"server":      "llama-swap",
				"model":       m.Name,
				"loaded":      strconv.FormatBool(loaded[m.Name]),
				"ctx":         strconv.Itoa(m.Ctx),
				"swap_cost_s": strconv.Itoa(m.SwapCost),
			},
			Requires: fabric.Resources{"vram_bytes": a.vram[m.Name]},
			// Generation has no side effect to undo and a lost lease may be
			// re-run: the same prompt costs the same electricity twice and
			// nothing else (§5.3's idempotence is about side effects, not about
			// sampling being deterministic).
			Idempotent: true,
			Risk:       fabric.RiskReadOnly,
			SideEffect: fabric.SideEffectNone,
			Timeout:    callTimeout,
			// Local hardware advertises zero; electricity is not modelled
			// (§8.5).
		})
	}
	return caps
}

// poll is the residency ticker. It republishes only when the resident set
// changed: a Provide is a heartbeat with a full advert on it, and doing that
// every 5 s per adapter would make the advert traffic a function of how many
// adapters a node loads rather than of §6's heartbeat.
func (a *adapter) poll(ctx context.Context) {
	t := time.NewTicker(refreshEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			changed, err := a.refresh(ctx)
			if err != nil {
				a.log.Warn("fabric/llamaswap: residency", "url", a.cfg.URL, "err", err)
			}
			if !changed {
				continue
			}
			if err := a.provide(); err != nil {
				a.log.Error("fabric/llamaswap: re-advertise", "err", err)
			}
		}
	}
}

// running is llama-swap's GET /running.
type running struct {
	Running []struct {
		Model string `json:"model"`
		State string `json:"state"`
	} `json:"running"`
}

// refresh reads which models are resident and reports whether that changed.
// The bool is meaningful even when the error is non-nil: a probe that keeps
// failing eventually changes the advert, by giving up on the last snapshot.
func (a *adapter) refresh(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.cfg.URL+"/running", nil)
	if err != nil {
		return a.probeFailed(), err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return a.probeFailed(), err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return a.probeFailed(), fmt.Errorf("GET /running: %s", resp.Status)
	}
	var r running
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return a.probeFailed(), err
	}
	now := map[string]bool{}
	for _, e := range r.Running {
		// "ready" is the only state that has answered a request; a model that
		// is still loading is not residency the score should credit, because a
		// task placed on it waits for the same load a swap would have cost.
		if e.State == "ready" {
			now[e.Model] = true
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	changed := len(now) != len(a.loaded)
	for k := range now {
		if !a.loaded[k] {
			changed = true
		}
	}
	a.loaded = now
	a.fails = 0
	return changed, nil
}

// probeFailed records one failed probe and reports whether the advert has to be
// republished because of it. After probeGiveUp in a row the resident set is
// dropped: the advert then says "nothing is known to be resident", which is
// true, instead of re-publishing the last good snapshot forever. `loaded` is
// worth +50 in §8's score, so a stale true does not merely age — it actively
// pulls every llm.generate on the fabric onto a server that is not answering,
// for as long as the worker itself keeps heartbeating.
func (a *adapter) probeFailed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fails++
	if a.fails < probeGiveUp || len(a.loaded) == 0 {
		return false
	}
	a.loaded = map[string]bool{}
	return true
}

// resident is the model llama-swap currently has in VRAM, or "" for none. The
// config on this machine says models never run concurrently, so when there is
// more than one the first is as good an answer as any.
func (a *adapter) resident() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range a.models {
		if a.loaded[m.Name] {
			return m.Name
		}
	}
	return ""
}

type chatRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	MaxTokens   uint32        `json:"max_tokens,omitempty"`
	Temperature float32       `json:"temperature,omitempty"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
	// Reasoning is llama.cpp's reasoning_content, which several of this
	// machine's models fill instead of content: a thinking model that hits
	// max_tokens mid-thought answers with an empty content and its whole
	// output here. Reading it is the difference between "the model said
	// nothing" and "the model was still thinking" — and a caller handed an
	// empty string cannot tell those apart.
	Reasoning string `json:"reasoning_content,omitempty"`
}

type chatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     uint32 `json:"prompt_tokens"`
		CompletionTokens uint32 `json:"completion_tokens"`
	} `json:"usage"`
}

// generate is the handler for every advertised model: one OpenAI-shaped POST
// with the model name llama-swap knows it by.
func (a *adapter) generate(ctx context.Context, in *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
	if len(in.GetMessages()) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: "llm.generate: no messages"}
	}
	model := in.GetModel()
	// The instance placement chose wins. This adapter advertises one
	// llm.generate per model, and §8 scored, filtered and reserved VRAM for
	// exactly one of them (Assign.cap_attrs, §21 phase 4 round 1). Running a
	// different model than the one that was priced spends weights the
	// reservation never covered — the 30 GiB-against-4 GiB case Invariant XI
	// exists to stop — so a request that disagrees is refused rather than
	// quietly honoured.
	if placed := fabric.Placed(ctx)["model"]; placed != "" {
		if model != "" && model != placed {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "llm.generate: request asks for " + model + " but placement reserved VRAM for " + placed,
				Hint:    "constrain the submit to model=" + model + " so placement can pick that instance"}
		}
		model = placed
	}
	if model == "" {
		// No model named and no placement (a `Do`, which has neither a task row
		// nor a reservation): take the resident one. That is the 40-60 s answer
		// (§8.1), and it is the adapter's to make because only it knows what
		// llama-swap has in VRAM right now.
		//
		// ponytail: a `Do` reserves nothing, so two concurrent unplaced calls
		// can each trigger a swap llama-swap then serialises. llama-swap stays
		// the arbiter and neither call is wrong, they are just slow; route
		// generation through Submit the day that latency matters.
		if model = a.resident(); model == "" {
			model = a.models[0].Name
		}
	}
	body := chatRequest{
		Model: model, MaxTokens: in.GetMaxTokens(), Temperature: in.GetTemperature(),
	}
	for _, m := range in.GetMessages() {
		body.Messages = append(body.Messages, chatMessage{Role: m.GetRole(), Content: m.GetContent()})
	}
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		a.cfg.URL+"/v1/chat/completions", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.http.Do(req)
	if err != nil {
		// The transport failed, which for a local proxy is llama-swap being
		// down or the swap being killed. Retryable: the next attempt may find
		// it back (Invariant VIII — it is a coded error either way).
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: "llama-swap: " + err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code,
			Retryable: resp.StatusCode >= 500,
			Message:   "llama-swap " + resp.Status + ": " + readLimited(resp)}
	}
	var out chatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: "llama-swap reply: " + err.Error()}
	}
	if len(out.Choices) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: "llama-swap returned no choices"}
	}
	text := out.Choices[0].Message.Content
	if text == "" {
		text = out.Choices[0].Message.Reasoning
	}
	// §8.5: local hardware is free, and saying so is not the same as saying
	// nothing. A reported zero corrects the queue's window from the estimate;
	// silence would leave the estimate standing.
	fabric.ReportCost(ctx, 0)
	return &fabricv0.GenerateReply{
		Text: text,
		// The alias placement chose, not out.Model. llama.cpp echoes back
		// whatever it was started with, which under llama-swap is the GGUF path
		// on the serving host — "/models/Qwen3-8B-Q4_K_M.gguf" is not a name any
		// caller can ask for again, and it is not the name in cap_attrs that
		// this attempt was reserved against. The reply has to name the same
		// instance the reservation booked (Invariant XI) or a caller comparing
		// them sees a swap that never happened.
		Model: model,
		Usage: &fabricv0.Usage{
			PromptTokens:     out.Usage.PromptTokens,
			CompletionTokens: out.Usage.CompletionTokens,
		},
	}, nil
}

// readLimited is the first 512 bytes of an error body, so a proxy that answers
// HTML does not put a page in the task's error_json. One Read is not the first
// 512 bytes — a chunked body can hand back ten — and an error message truncated
// to whatever the first packet held is how a diagnosis gets lost.
func readLimited(resp *http.Response) string {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return string(bytes.TrimSpace(b))
}
