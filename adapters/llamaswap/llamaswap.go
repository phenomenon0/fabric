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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/openaiwire"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// Config is §15.1's second line: where llama-swap listens and where its config
// lives. Everything else is read out of that file.
type Config struct {
	URL        string // "http://127.0.0.1:8080"
	ConfigPath string // "~/.config/llama-swap/config.yaml"
	Log        *slog.Logger
	// Broker is the one process-wide host authority owned by fabric-worker.
	// Nil keeps programmatic test embedders compatible; the deployed worker
	// always supplies it so generation cannot bypass host admission.
	Broker *resourcebroker.Broker
	Device string
	// Evidence, when non-nil, receives one provider-outcome record per
	// backend generation: provider = this llama-swap URL (the same string
	// bound as the device's resident authority), contract = llm.generate +
	// the placed model + its canonical ctx runtime descriptor, kind =
	// success / failure / user_cancel, the backend call's latency, and the
	// broker device's resource pressure after serving. Only those typed
	// fields are recorded — prompts, replies and error text never enter the
	// evidence store. Nil keeps embedders and the current cmd wiring
	// compatible (Phase 7 sets it once cmd/fabric-worker grows the wiring).
	Evidence *evidence.Store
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

	// unloadTimeout bounds the backend-specific graceful stop. The adapter
	// never calls llama-swap's all-model endpoint: only an idle, unpinned model
	// selected by the local broker may be unloaded.
	unloadTimeout = 30 * time.Second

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
	// ctxByModel is the model's configured context length, used as the
	// canonical runtime descriptor in provider-outcome evidence.
	ctxByModel map[string]int
	// publish is a.provide, replaced only by tests. poll's retry is the one
	// path here whose behaviour is defined by a *failed* publish, and
	// fabric.ProvideAll against a live fabric cannot be made to fail.
	publish func() error

	mu sync.Mutex
	// backendMu serializes requests that may cause llama-swap to replace a
	// process. llama-swap starts/swaps on the OpenAI request itself, so the
	// request must remain inside this critical section; there is no separate
	// portable "load" API to lock around.
	backendMu *sync.Mutex
	loaded    map[string]bool
	// fails counts consecutive probe failures. A stale `loaded` is worth +50 in
	// §8's score, so re-advertising the last good snapshot while llama-swap is
	// down aims every llm.generate on the fabric at a model that is not there.
	fails int
}

var backendLocks sync.Map // canonical backend URL -> *sync.Mutex

func backendLock(rawURL string) *sync.Mutex {
	key := strings.TrimRight(rawURL, "/")
	if existing, ok := backendLocks.Load(key); ok {
		return existing.(*sync.Mutex)
	}
	created := &sync.Mutex{}
	actual, _ := backendLocks.LoadOrStore(key, created)
	return actual.(*sync.Mutex)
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
// Cap is the one name this adapter serves. It is a constant so BLUEPRINT
// §15's table can be checked against it (cmd/fabric-worker's drift test)
// rather than trusted.
const Cap = "llm.generate"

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
	if cfg.Device == "" {
		cfg.Device = "gpu0"
	}
	models, err := LoadConfig(cfg.ConfigPath)
	if err != nil {
		return nil, err
	}
	a := &adapter{
		cfg: cfg, f: f, http: &http.Client{Timeout: callTimeout}, log: cfg.Log, backendMu: backendLock(cfg.URL),
		vram: map[string]int64{}, loaded: map[string]bool{}, ctxByModel: map[string]int{},
	}
	a.publish = a.provide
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
		a.ctxByModel[m.Name] = m.Ctx
	}
	if len(a.models) == 0 {
		return nil, fmt.Errorf("fabric/llamaswap: %s names no model this node can serve", cfg.ConfigPath)
	}
	if cfg.Broker != nil {
		// A device ledger is host-wide, while /running is backend-scoped. Bind
		// this adapter to one canonical URL so another backend cannot erase this
		// backend's occupancy with a partial observation. Multiple adapters for
		// the same llama-swap URL remain valid and share broker serialization.
		if err := cfg.Broker.BindResidentAuthority(cfg.Device, strings.TrimRight(cfg.URL, "/")); err != nil {
			return nil, fmt.Errorf("fabric/llamaswap: broker device %s authority: %w", cfg.Device, err)
		}
		if err := cfg.Broker.RequireReconcile(cfg.Device, true); err != nil {
			return nil, fmt.Errorf("fabric/llamaswap: broker device %s: %w", cfg.Device, err)
		}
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
			Name: Cap,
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
	pending := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pending = a.tick(ctx, pending)
		}
	}
}

// tick is one iteration of poll, and it returns whether a publish is still
// owed. Split from the ticker so the retry can be tested without waiting out
// refreshEvery of real time — the thing being checked is what happens on the
// tick *after* a failure, which a clock cannot say anything about.
func (a *adapter) tick(ctx context.Context, pending bool) bool {
	changed, err := a.refresh(ctx)
	if err != nil {
		a.log.Warn("fabric/llamaswap: residency", "url", a.cfg.URL, "err", err)
	}
	// pending is the retry: refresh reports a change once, on the tick it
	// happens, so a publish that fails on that tick would leave the last
	// residency claim on the wire until residency moved again.
	if !changed && !pending {
		return false
	}
	if err := a.publish(); err != nil {
		a.log.Error("fabric/llamaswap: re-advertise", "err", err)
		return true
	}
	return false
}

// running is llama-swap's GET /running.
type running struct {
	Running []runningModel `json:"running"`
}

type runningModel struct {
	Model string `json:"model"`
	State string `json:"state"`
}

// refresh reads which models are resident and reports whether that changed.
// The bool is meaningful even when the error is non-nil: a probe that keeps
// failing eventually changes the advert, by giving up on the last snapshot.
func (a *adapter) refresh(ctx context.Context) (bool, error) {
	if a.backendMu == nil {
		a.backendMu = backendLock(a.cfg.URL)
	}
	a.backendMu.Lock()
	defer a.backendMu.Unlock()
	return a.refreshLocked(ctx)
}

func (a *adapter) refreshLocked(parent context.Context) (bool, error) {
	// Broker gate calls get their own probe-sized bound from the caller's
	// context, not a share of the fetch probe's already-spent budget: a busy
	// host gate (a wedged lifecycle holder) must not wedge the refresh ticker
	// behind it, and the bound must not expire just because the probe was slow.
	brokerCtx, brokerCancel := context.WithTimeout(parent, probeTimeout)
	defer brokerCancel()
	probeCtx, cancel := context.WithTimeout(parent, probeTimeout)
	defer cancel()
	running, err := a.fetchRunning(probeCtx)
	if err != nil {
		if a.cfg.Broker != nil {
			_ = a.cfg.Broker.MarkUncertainContext(brokerCtx, a.cfg.Device)
		}
		return a.probeFailed(), err
	}
	residents, err := a.residents(running)
	if err != nil {
		if a.cfg.Broker != nil {
			_ = a.cfg.Broker.MarkUncertainContext(brokerCtx, a.cfg.Device)
		}
		return a.probeFailed(), err
	}
	if a.cfg.Broker != nil {
		if err := a.cfg.Broker.ReconcileResidentSetContext(brokerCtx, a.cfg.Device, residents); err != nil {
			// A context bound expiring while queued means the reconcile never
			// ran: the host gate was busy, the ledger did not refuse this
			// observation. The current loaded claims rest on the last
			// successful reconcile and stay; the next tick retries.
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return false, fmt.Errorf("host resource gate: %w", err)
			}
			_ = a.cfg.Broker.MarkUncertainContext(brokerCtx, a.cfg.Device)
			// The broker refused the observation (for example the observed set
			// cannot fit the configured device), so its ledger no longer
			// supports the residency this advert is claiming. Advertising
			// readiness on top of a reconcile that failed would be a false
			// ready — every loaded claim is dropped now, not after probeGiveUp
			// failed probes, and the change is reported so the ticker
			// republishes the advert cold.
			a.mu.Lock()
			changed := len(a.loaded) != 0
			a.loaded = map[string]bool{}
			a.mu.Unlock()
			return changed, fmt.Errorf("host resource reconcile: %w", err)
		}
	}
	now := readyModels(running)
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

func (a *adapter) fetchRunning(ctx context.Context) ([]runningModel, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.cfg.URL+"/running", nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /running: %s", resp.Status)
	}
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, err
	}
	payload, ok := raw["running"]
	if !ok {
		return nil, fmt.Errorf("GET /running: response has no running field")
	}
	if strings.TrimSpace(string(payload)) == "null" {
		return nil, nil
	}
	var models []runningModel
	if err := json.Unmarshal(payload, &models); err != nil {
		return nil, fmt.Errorf("GET /running: invalid running field: %w", err)
	}
	return models, nil
}

func (a *adapter) residents(running []runningModel) ([]resourcebroker.Resident, error) {
	residents := make([]resourcebroker.Resident, 0, len(running))
	seen := make(map[string]bool, len(running))
	for _, row := range running {
		// A known model in any backend running state consumes capacity. In
		// particular, counting only ready models would let a second grant race
		// a model that is already starting and double-book the device.
		bytes := a.vram[row.Model]
		if bytes <= 0 {
			if a.cfg.Broker != nil {
				return nil, fmt.Errorf("llama-swap /running reports unaccounted model %q", row.Model)
			}
			continue
		}
		if !seen[row.Model] {
			residents = append(residents, resourcebroker.Resident{Model: row.Model, Bytes: bytes})
			seen[row.Model] = true
		}
	}
	return residents, nil
}

func readyModels(running []runningModel) map[string]bool {
	now := map[string]bool{}
	for _, e := range running {
		// "ready" is the only state that has answered a request; a model that
		// is still loading is charged by the broker but not rewarded in the
		// placement advert.
		if e.State == "ready" {
			now[e.Model] = true
		}
	}
	return now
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

// observeForGrant is the backend observation used by Broker's atomic grant
// gate. It deliberately counts known models in every running state: a model
// that is starting already consumes device capacity, even though it is not
// advertised as ready yet.
func (a *adapter) observeForGrant(ctx context.Context, device string) ([]resourcebroker.Resident, error) {
	if device != a.cfg.Device {
		return nil, fmt.Errorf("llama-swap is configured for device %q, got %q", a.cfg.Device, device)
	}
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	running, err := a.fetchRunning(probeCtx)
	if err != nil {
		return nil, err
	}
	// The backend observation is authoritative for the advert even if a later
	// broker admission rejects it for capacity. The broker remains the gate for
	// grants; this keeps the published residency from going stale.
	a.mu.Lock()
	a.loaded = readyModels(running)
	a.fails = 0
	a.mu.Unlock()
	return a.residents(running)
}

// unloadModel is the backend-specific eviction seam. llama-swap documents a
// per-model POST endpoint; the all-model endpoint is intentionally never used
// because it could evict a model another local lease has pinned.
func (a *adapter) unloadModel(ctx context.Context, model string) error {
	if model == "" {
		return fmt.Errorf("llama-swap: empty model cannot be unloaded")
	}
	unloadCtx, cancel := context.WithTimeout(ctx, unloadTimeout)
	defer cancel()
	endpoint := a.cfg.URL + "/api/models/unload/" + url.PathEscape(model)
	req, err := http.NewRequestWithContext(unloadCtx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("unload model %q: %w", model, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("unload model %q: %s", model, resp.Status)
	}
	return nil
}

func (a *adapter) acquire(ctx context.Context, req resourcebroker.AcquireRequest) (resourcebroker.AcquireResult, error) {
	if a.cfg.Broker == nil {
		return resourcebroker.AcquireResult{}, fmt.Errorf("resourcebroker: nil broker")
	}
	return a.cfg.Broker.AcquireWithEviction(ctx, req, a.observeForGrant,
		func(ctx context.Context, _ string, model string) error {
			return a.unloadModel(ctx, model)
		})
}

// providerNode maps an advert identity to the canonical provider used for
// outcome records. ad == nil is the fabric-less embedder path (programmatic
// use and tests), which keeps the documented llama-swap URL fallback. An
// ATTACHED advert with an empty node is a production wiring error: the
// coordinator keys decisions by node, so recording under the URL would split
// every decision→outcome window silently. Refuse instead of falling back.
func providerNode(ad *fabricv0.Advert, url string) (string, error) {
	if ad == nil {
		return strings.TrimRight(url, "/"), nil
	}
	if n := ad.GetNode(); n != "" {
		return n, nil
	}
	return "", errors.New("fabric/llamaswap: fabric advert has an empty node; refusing URL-keyed outcome records (they would never join the coordinator's node-keyed decisions)")
}

// evidenceProvider returns the canonical provider identity for this adapter:
// the node this worker advertises (what the coordinator's placement feed keys
// by), or the documented URL fallback when no fabric is attached.
func (a *adapter) evidenceProvider() (string, error) {
	var ad *fabricv0.Advert
	if a.f != nil {
		ad = a.f.Advert()
	}
	return providerNode(ad, a.cfg.URL)
}

// evidenceKey is the ONE canonical provider-outcome key shared with the
// coordinator's decision feed: provider = node, contract = capability + the
// placed model + the canonical ctx runtime descriptor (the configured context
// length, which the advert also publishes as the ctx attribute). A runtime or
// model change is a different comparable bucket. An error means no canonical
// key exists (empty advert node) and the outcome must not be recorded under a
// transport-URL key.
func (a *adapter) evidenceKey(model string) (evidence.Key, error) {
	provider, err := a.evidenceProvider()
	if err != nil {
		return evidence.Key{}, err
	}
	return evidence.ModelKey(provider, Cap, model, a.ctxByModel[model]), nil
}

// devicePressure is the fraction of the managed device's capacity in use at
// this instant, or NaN when no broker is attached. It is the resource-pressure
// sample for provider-outcome evidence.
func (a *adapter) devicePressure() float64 {
	if a.cfg.Broker == nil {
		return math.NaN()
	}
	for _, d := range a.cfg.Broker.Snapshot().Devices {
		if d.Device == a.cfg.Device && d.Capacity > 0 {
			return float64(d.Used) / float64(d.Capacity)
		}
	}
	return math.NaN()
}

// recordOutcome writes one provider-outcome observation after a backend
// generation call. User cancellation (the caller's context was cancelled while
// the provider was still answering) is recorded as KindUserCancel, which the
// evidence policy never counts as a provider failure. Only typed metadata
// crosses into the store — never prompts, replies or raw error text.
func (a *adapter) recordOutcome(ctx context.Context, model string, chatErr error, start time.Time) {
	ev := a.cfg.Evidence
	if ev == nil {
		return
	}
	key, err := a.evidenceKey(model)
	if err != nil {
		// Loud, never silent: an attached fabric with no advert node must not
		// quietly produce URL-keyed rows that split from decision keys.
		a.log.Error("fabric/llamaswap: outcome not recorded", "model", model, "err", err)
		return
	}
	in := evidence.RecordInput{Key: key, Latency: time.Since(start), Pressure: a.devicePressure()}
	switch {
	case chatErr == nil:
		in.Kind = evidence.KindSuccess
	case errors.Is(ctx.Err(), context.Canceled):
		in.Kind = evidence.KindUserCancel
		in.Code = "user_cancel"
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		in.Kind = evidence.KindFailure
		in.Code = "deadline"
	default:
		in.Kind = evidence.KindFailure
		in.Code = "error"
	}
	if _, err := ev.Record(in); err != nil {
		a.log.Warn("fabric/llamaswap: evidence record", "err", err)
	}
}

// admissionRetryable classifies a host admission failure for the wire. Most
// failures — a wedged probe, an unload that did not take effect, no evictable
// idle model — describe a transient backend state that a later attempt may
// find changed, so they are retryable. A device whose evictions were disabled
// after an unload removed active work is not going to recover by retrying: the
// backend itself must be repaired, so the attempt fails closed instead of
// churning the queue.
func admissionRetryable(err error) bool {
	if errors.Is(err, resourcebroker.ErrEvictionDisabled) || errors.Is(err, resourcebroker.ErrEvictionScope) {
		return false
	}
	return true
}

// generate is the handler for every advertised model: one OpenAI-shaped POST
// with the model name llama-swap knows it by.
func (a *adapter) generate(ctx context.Context, in *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
	if len(in.GetMessages()) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: "llm.generate: no messages"}
	}
	if a.backendMu == nil {
		a.backendMu = backendLock(a.cfg.URL)
	}
	a.backendMu.Lock()
	defer a.backendMu.Unlock()
	// The instance placement chose wins over the one the body names
	// (Invariant XI); with no placement — a `Do`, which has neither a task row
	// nor a reservation — the resident model is the fallback, because that is
	// the 40-60 s answer (§8.1) and only this adapter knows what llama-swap has
	// in VRAM right now.
	//
	// ponytail: a `Do` reserves nothing, so two concurrent unplaced calls can
	// each trigger a swap llama-swap then serialises. llama-swap stays the
	// arbiter and neither call is wrong, they are just slow; route generation
	// through Submit the day that latency matters.
	fallback := a.resident()
	if fallback == "" {
		fallback = a.models[0].Name
	}
	model, err := openaiwire.Model(ctx, in.GetModel(), fallback)
	if err != nil {
		return nil, err
	}
	var brokerLease string
	if a.cfg.Broker != nil {
		requestID := fmt.Sprintf("llm:%s:%d", fabric.CallID(ctx), fabric.CallEpoch(ctx))
		if fabric.CallID(ctx) == "" {
			requestID = fmt.Sprintf("llm:command:%d", time.Now().UnixNano())
		}
		admission, err := a.acquire(ctx, resourcebroker.AcquireRequest{
			ID: requestID, Device: a.cfg.Device, Model: model, Bytes: a.vram[model], TTL: -1,
		})
		if err != nil {
			return nil, &fabric.Error{Code: fabric.ErrAdmissionRejected.Code,
				Message: "llm.generate host admission: " + err.Error(), Retryable: admissionRetryable(err)}
		}
		brokerLease = admission.Lease.ID
		if err := a.cfg.Broker.Pin(brokerLease); err != nil {
			a.cfg.Broker.Release(brokerLease)
			return nil, fmt.Errorf("llm.generate host pin: %w", err)
		}
		defer func() {
			_ = a.cfg.Broker.Unpin(brokerLease)
			a.cfg.Broker.Release(brokerLease)
		}()
	}
	// The reply names the alias placement chose, not llama.cpp's echo of the
	// GGUF path on the serving host: openaiwire.Chat fills it from `model` for
	// exactly that reason.
	chatStart := time.Now()
	out, err := openaiwire.Chat(ctx, a.http, a.cfg.URL, model, in)
	// Whether the request succeeded or failed, make the backend's complete
	// observed set the next broker truth before releasing this active-use pin.
	// A failed probe leaves the pending reservation conservative until expiry.
	if a.cfg.Broker != nil {
		if _, reconcileErr := a.refreshLocked(context.WithoutCancel(ctx)); reconcileErr != nil {
			a.log.Warn("fabric/llamaswap: post-generation broker reconcile", "model", model, "err", reconcileErr)
		}
	}
	// One outcome per backend generation, after the ledger was reconciled so
	// the resource-pressure sample reflects the served state.
	a.recordOutcome(ctx, model, err, chatStart)
	if err != nil {
		return nil, err
	}
	// §8.5: local hardware is free, and saying so is not the same as saying
	// nothing. A reported zero corrects the queue's window from the estimate;
	// silence would leave the estimate standing.
	fabric.ReportCost(ctx, 0)
	return out, nil
}
