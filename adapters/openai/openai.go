// Package openai is BLUEPRINT §15's generic OpenAI-compatible adapter:
// `llm.generate` served by any server that answers GET /v1/models and POST
// /v1/chat/completions. §15's table names mlx (:8090 on depths-mac) as its own
// row; one base URL and one name is the whole difference between it and vllm,
// so they are one adapter with two settings rather than a package each.
//
// It is the flat sibling of adapters/llamaswap: llama-swap owns a GPU and
// arbitrates residency (§8.2, Invariant XI), while this one is for a server
// that *holds every model it lists* — mlx and vllm serve what they were
// started with and evict nothing, so `loaded=true` is the honest reading of
// the list. A lazily-loading server that lists its whole cache is not this
// adapter: it needs a residency probe like llamaswap's /running before any of
// its models may claim §8.1's +50, and pointing -openai.base at one would
// advertise N resident models and pay a real weight load per placement.
//
// What is re-read on a ticker here is liveness, not residency: GET /v1/models
// on the same cadence llamaswap probes /running, and after probeGiveUp
// consecutive failures the advert drops `loaded` to false. §21's phase-4
// round-3 row is the reason — `loaded` is +50 in §8's score, so a claim left
// standing by a server that stopped answering aims every llm.generate on the
// fabric at a corpse for as long as the worker keeps heartbeating.
package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/openaiwire"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Config is what an operator types on fabric-worker's command line: where the
// server listens and what to call it in the advert.
type Config struct {
	URL    string // "http://127.0.0.1:8090"; no default — there is no canonical port
	Server string // the `server` attr: "mlx", "vllm"; "" becomes "openai"
	// Locality is what the advert says about where bytes go: "local" (mlx,
	// vllm, llama-swap on the fleet LAN) or "cloud" (openrouter, cerebras).
	// Empty keeps the advert silent (unknown is not free). §8's filter can
	// then express "never egress" as locality=local without knowing vendors.
	Locality string
	// CostURL, when set, is where per-model pricing is fetched from on the
	// refresh ticker: the provider's own catalogue. The document is a flat
	// JSON map of model-id -> {"prompt": $/1M, "completion": $/1M}.
	// Servers without a machine-readable price keep cost attrs absent.
	// Local hardware stays cost=0 per §8.5.
	CostURL string
	// VRAM is the per-call reservation in bytes, and 0 (the default) means
	// unknown, which is deliberately not the same as free. The node this
	// adapter was written for is an M3 Ultra: its GPU memory IS its system
	// memory, there is no separate pool to double-book, and the server has
	// already spent whatever the weights cost before fabric ever connects.
	// Booking an invented number there would refuse work the machine can run.
	// A discrete-GPU server behind this adapter sets it and gets §8's filter.
	VRAM int64
	// APIKey is sent as `Authorization: Bearer` on every provider request, and
	// empty means send no header at all — mlx and vllm on the LAN want no auth
	// and a bare `Bearer ` would be a 401 rather than a no-op. It is set on a
	// RoundTripper rather than threaded through internal/openaiwire because
	// both requests this adapter makes (the model list and the completion) go
	// through the same *http.Client, so the transport is the one place that
	// covers both without changing a signature llamaswap also calls. CostURL
	// deliberately uses a separate client so a provider key is never disclosed
	// to an unrelated pricing endpoint.
	APIKey string
	// Models is an allowlist, and empty means advertise everything the server
	// lists. It exists because this adapter advertises one capability per
	// model and a hosted catalogue is not a model server: openrouter.ai lists
	// 427, which would put 427 entries in the advert §6 heartbeats every five
	// seconds. A server that holds what it lists (mlx, vllm, cerebras) needs
	// no allowlist; a catalogue is unusable without one.
	Models []string
	Log    *slog.Logger
}

// callTimeout bounds one generation. Shorter than llama-swap's ten minutes
// because there is no swap to wait out: the model is loaded or the server is
// not serving it, so a request that has not answered in two minutes is a
// wedged backend and the fabric should reap the attempt rather than hold the
// lease renewing against a corpse.
const callTimeout = 2 * time.Minute

// discoverTimeout bounds GET /v1/models. A worker whose model server is not up
// must fail loudly and quickly at Register (it has nothing to advertise), and
// on the ticker a wedged server must not hold the poll for longer than the
// interval it polls on.
const discoverTimeout = 5 * time.Second

// Both of these have a twin in adapters/llamaswap with the same value, and
// they stay declared per adapter on purpose: they are this backend's policy,
// not a shared constant. What is probed differs (a model list here, residency
// there), and the day mlx wants a slower list or a shorter patience, moving one
// number must not change the other node's advert.
const (
	// refreshEvery is llamaswap's cadence, for llamaswap's reason: §6's
	// heartbeat period is the shortest interval at which a changed advert can
	// reach the coordinator anyway.
	refreshEvery = 5 * time.Second

	// probeGiveUp is how many consecutive failed lists drop `loaded` to false.
	// Three at refreshEvery is 15 s — the same window §6 gives an advert — so a
	// restart of the model server does not cost the fleet its residency scores,
	// while a server that stays down stops attracting work.
	probeGiveUp = 3

	// costFetchTimeout bounds GET cfg.CostURL. Same argument as
	// discoverTimeout: a wedged catalogue must not hold the poll past the
	// interval it polls on.
	costFetchTimeout = 5 * time.Second
)

type adapter struct {
	cfg      Config
	f        *fabric.Fabric
	http     *http.Client
	costHTTP *http.Client

	// publish is a.provide, replaced only by tests. poll's retry is the one
	// path in this package whose behaviour is defined by a *failed* publish,
	// and fabric.ProvideAll against a live fabric cannot be made to fail.
	publish func() error

	// cost is the last price document fetched from cfg.CostURL: model id ->
	// USD per 1M prompt/completion tokens. Survives a failed fetch so a
	// wedged catalogue keeps its last-known prices instead of dropping the
	// attr (the same discipline `models` has).
	cost map[string]costRow
	// ttfts is the last measured time-to-first-token in ms per model, set by
	// generate() from real traffic (see ttft). Zero = never measured.
	ttfts map[string]int
	// ttftDirty is set when a new TTFT lands so the next tick republishes the
	// advert — a measured latency is an attr a submit can filter on, and the
	// model-list/prices refresh would otherwise never notice it changed.
	ttftDirty bool

	mu sync.Mutex
	// models is the last list the server answered with; it survives a failed
	// probe so a restarting server keeps its names. fails counts consecutive
	// failures, and `loaded` is true exactly while it is below probeGiveUp:
	// the zero value is therefore "listed and alive", which is what Register
	// has just established.
	models []string
	fails  int
}

// costRow is one model's price in USD per 1M tokens, as fetched from a
// provider catalogue. Zero means the catalogue did not price the model.
type costRow struct {
	prompt     float64
	completion float64
}

// Register lists the server's models and advertises one `llm.generate` per
// model, all served by one handler (§15: an adapter is one Register that calls
// Provide a few times).
//
// A server that cannot be listed is an error, not a warning: unlike
// adapters/llamaswap, which reads its model set out of a config file and can
// come up before the proxy does, this adapter learns what it can serve only
// from the server itself. With no list there is nothing to advertise, and a
// worker that comes up advertising nothing heartbeats healthily forever and is
// never placed on (§6).
//
// ctx is the lifetime of the liveness ticker, as it is in llamaswap.Register.
// Cap is the one name this adapter serves. It is a constant so BLUEPRINT
// §15's table can be checked against it (cmd/fabric-worker's drift test)
// rather than trusted.
const Cap = "llm.generate"

func Register(ctx context.Context, f *fabric.Fabric, cfg Config) error {
	if cfg.URL == "" {
		return fmt.Errorf("fabric/openai: no base URL; -openai.base names the server")
	}
	if cfg.Server == "" {
		cfg.Server = "openai"
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	hc := &http.Client{Timeout: callTimeout}
	if cfg.APIKey != "" {
		hc.Transport = bearer{key: cfg.APIKey}
	}
	a := &adapter{cfg: cfg, f: f, http: hc, costHTTP: &http.Client{Timeout: costFetchTimeout}}
	a.cost = map[string]costRow{}
	a.ttfts = map[string]int{}
	a.publish = a.provide
	if _, err := a.refresh(ctx); err != nil {
		return err
	}
	// Fetch once before the first advert so a restarted metered worker does not
	// temporarily present its cloud models as unpriced. Pricing is advisory:
	// an unavailable catalogue keeps the provider usable and the next poll
	// retries it.
	if cfg.CostURL != "" {
		if _, err := a.refreshCost(ctx); err != nil {
			cfg.Log.Warn("fabric/openai: fetching initial prices", "url", cfg.CostURL, "err", err)
		}
	}
	models, _ := a.snapshot()
	// Named but not served, warned once here and never on the ticker: a
	// permanently absent model would otherwise log every refreshEvery forever.
	// It is a warning and not an error because the list that dropped it is the
	// vendor's, not the operator's — the run should keep serving the models
	// that are there. An allowlist that matches nothing is already fatal:
	// refresh errors on an empty list.
	for _, want := range cfg.Models {
		if !slices.Contains(models, want) {
			cfg.Log.Warn("fabric/openai: allowlisted model is not served", "url", cfg.URL, "model", want)
		}
	}
	cfg.Log.Info("fabric/openai: serving", "server", cfg.Server, "url", cfg.URL, "models", models)
	if err := a.provide(); err != nil {
		return err
	}
	go a.poll(ctx)
	return nil
}

// poll re-lists the server on a ticker and republishes only when the advert
// would change — the model set moved, or `loaded` flipped. A Provide carries
// the whole advert, so republishing every tick would make advert traffic a
// function of how many adapters a node loads rather than of §6's heartbeat.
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
		a.cfg.Log.Warn("fabric/openai: listing models", "url", a.cfg.URL, "err", err)
	}
	// Price documents move on the vendor's cadence, not the model list's, so
	// they are re-read on the same tick only when a catalogue is configured.
	// A price change is an advert change; a failed fetch keeps last-known
	// prices (refreshCost only reports success changes).
	if a.cfg.CostURL != "" {
		costChanged, cerr := a.refreshCost(ctx)
		if cerr != nil {
			a.cfg.Log.Warn("fabric/openai: fetching prices", "url", a.cfg.CostURL, "err", cerr)
		}
		changed = changed || costChanged
	}
	// pending is the retry: refresh reports a change exactly once, on the tick
	// it happens, so a publish that fails on that one tick would leave
	// `loaded=true` on the wire for a dead server until the model list happened
	// to move again — the failure this ticker exists to end.
	// ttftDirty is set by recordTTFT: a measured latency is an advert change
	// (the attr a submit filters on), so the tick that sees it republishes
	// even when the model list and prices are quiet.
	a.mu.Lock()
	ttftDirty := a.ttftDirty
	a.ttftDirty = false
	a.mu.Unlock()
	if !changed && !pending && !ttftDirty {
		return false
	}
	if perr := a.publish(); perr != nil {
		a.cfg.Log.Error("fabric/openai: re-advertise", "err", perr)
		return true
	}
	return false
}

// provide republishes the whole advert: one capability per model, told apart by
// attrs. §8's filter picks between them and §8.1's score prefers a resident one.
func (a *adapter) provide() error {
	return fabric.ProvideAll(a.f, a.caps(), a.generate)
}

// refresh re-reads GET /v1/models and reports whether the advert has to be
// republished. The bool is meaningful even when the error is not nil: the
// probeGiveUp-th consecutive failure is itself a change, because that is the
// tick on which `loaded` stops being claimed.
func (a *adapter) refresh(ctx context.Context) (bool, error) {
	models, err := a.discover(ctx)
	if err == nil && len(models) == 0 {
		err = fmt.Errorf("fabric/openai: %s/v1/models lists no model", a.cfg.URL)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		a.fails++
		return a.fails == probeGiveUp, err
	}
	changed := a.fails >= probeGiveUp || !slices.Equal(models, a.models)
	a.models, a.fails = models, 0
	return changed, nil
}

// refreshCost re-reads cfg.CostURL and reports whether any advertised price
// moved. The bool feeds the same publish-on-change discipline as refresh:
// prices are republished only when they change, never on every tick. A failed
// fetch keeps the last-known document — cost disappearing on a transient
// network blip would make the advert flap between priced and unpriced.
func (a *adapter) refreshCost(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, costFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.cfg.CostURL, nil)
	if err != nil {
		return false, err
	}
	resp, err := a.costHTTP.Do(req)
	if err != nil {
		return false, fmt.Errorf("fabric/openai: GET %s: %w", a.cfg.CostURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("fabric/openai: GET %s: %s", a.cfg.CostURL, resp.Status)
	}
	var doc map[string]map[string]float64 // model -> {"prompt": $/1M, "completion": $/1M}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return false, fmt.Errorf("fabric/openai: GET %s: %w", a.cfg.CostURL, err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	next := make(map[string]costRow, len(doc))
	changed := len(doc) != len(a.cost)
	for model, p := range doc {
		row := costRow{prompt: p["prompt"], completion: p["completion"]}
		next[model] = row
		if old, ok := a.cost[model]; !ok || old != row {
			changed = true
		}
	}
	a.cost = next
	return changed, nil
}

// recordTTFT stores the last measured time-to-first-token for one model. The
// number comes from generate()'s real traffic — no synthetic probe, no extra
// cost, no added latency — because a real completion already pays the
// connection and prefill cost, and its wall time is the honest number a
// submit wanting "fastest warm model" should filter on.
func (a *adapter) recordTTFT(model string, ms int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ttfts[model] = ms
	a.ttftDirty = true
}

// discover is GET /v1/models. Only the ids are read: everything else the
// servers put in that document (context windows, sampling defaults, prose) is
// per-vendor and none of it is something §8 filters on.
func (a *adapter) discover(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, discoverTimeout)
	defer cancel()
	url := a.cfg.URL + "/v1/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fabric/openai: GET %s: %w", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fabric/openai: GET %s: %s", url, resp.Status)
	}
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("fabric/openai: GET %s: %w", url, err)
	}
	var models []string
	for _, m := range out.Data {
		if m.ID != "" && (len(a.cfg.Models) == 0 || slices.Contains(a.cfg.Models, m.ID)) {
			models = append(models, m.ID)
		}
	}
	// Sorted because refresh compares lists with slices.Equal, which is
	// order-sensitive, and several OpenAI-compatible servers build this
	// document by ranging a map: an unsorted list makes `changed` true on every
	// tick and republishes the whole advert every 5 s for a set that never
	// moved.
	slices.Sort(models)
	return models, nil
}

// bearer adds the API key to every request the adapter makes. It clones before
// it writes: a RoundTripper may not modify the request it is given, and the
// retry inside net/http hands back the same *http.Request.
type bearer struct{ key string }

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", "Bearer "+b.key)
	return http.DefaultTransport.RoundTrip(r)
}

// snapshot is the advertised state under one lock: the last known model list
// and whether the server is still answering for it.
func (a *adapter) snapshot() ([]string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.models), a.fails < probeGiveUp
}

// caps is the advert: one entry per model, told apart by attrs, which is what
// §8's filter matches a submit's model= constraint against.
func (a *adapter) caps() []fabric.Capability {
	models, live := a.snapshot()
	caps := make([]fabric.Capability, 0, len(models))
	for _, m := range models {
		attrs := map[string]string{
			"server": a.cfg.Server,
			"model":  m,
			// The server holds every model it lists; it does not evict one
			// to serve another. So residency is liveness here: true while
			// the server is answering, false once it has missed
			// probeGiveUp lists in a row.
			"loaded": strconv.FormatBool(live),
		}
		// Phase 4b attrs: each is optional — absent means the adapter does
		// not claim it, which is not the same as the negative.
		if a.cfg.Locality != "" {
			attrs["locality"] = a.cfg.Locality
		}
		// state names liveness the way a submit asks for it: warm while the
		// server answers, cold after probeGiveUp misses. Distinct from
		// `loaded` so a filter can say state=warm without knowing the
		// adapter's internal name for the same fact.
		if live {
			attrs["state"] = "warm"
		} else {
			attrs["state"] = "cold"
		}
		a.mu.Lock()
		ttft := a.ttfts[m]
		row, priced := a.cost[m]
		a.mu.Unlock()
		if ttft > 0 {
			attrs["ttft_ms"] = strconv.Itoa(ttft)
		}
		if priced && (row.prompt > 0 || row.completion > 0) {
			attrs["cost_in"] = strconv.FormatFloat(row.prompt, 'f', 4, 64)
			attrs["cost_out"] = strconv.FormatFloat(row.completion, 'f', 4, 64)
		}
		c := fabric.Capability{
			Name:  Cap,
			Attrs: attrs,
			// Generation has no side effect to undo and a lost lease may be
			// re-run: the same prompt costs the same electricity twice and
			// nothing else.
			Idempotent: true,
			Risk:       fabric.RiskReadOnly,
			SideEffect: fabric.SideEffectNone,
			Timeout:    callTimeout,
			// The concrete per-token price is advertised in attrs; generate
			// reports the measured micro-dollar total for queue accounting.
		}
		if a.cfg.VRAM > 0 {
			c.Requires = fabric.Resources{"vram_bytes": a.cfg.VRAM}
		}
		caps = append(caps, c)
	}
	return caps
}

// generate is the handler for every advertised model.
func (a *adapter) generate(ctx context.Context, in *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
	if len(in.GetMessages()) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Message: "llm.generate: no messages"}
	}
	models, _ := a.snapshot()
	if len(models) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: "fabric/openai: " + a.cfg.URL + " lists no model"}
	}
	// The fallback is the first advertised model: an unplaced `Do` that names
	// none has to run something, and every model on this server is equally
	// loaded, so there is no cheaper one to prefer.
	model, err := openaiwire.Model(ctx, in.GetModel(), models[0])
	if err != nil {
		return nil, err
	}
	started := time.Now()
	out, err := openaiwire.Chat(ctx, a.http, a.cfg.URL, model, in)
	if err != nil {
		return nil, err
	}
	// TTFT is measured on the real request path: wall time to the reply.
	// openaiwire.Chat is one completion round-trip, so the closest honest
	// proxy to time-to-first-token is total wall time — dominated by the
	// same prefill the first token pays. Recorded so the next caps()
	// advertises ttft_ms without any synthetic probe traffic.
	a.recordTTFT(model, int(time.Since(started)/time.Millisecond))
	a.mu.Lock()
	row, priced := a.cost[model]
	a.mu.Unlock()
	// §8.5 holds for locality=local: zero is the honest answer and saying so
	// corrects the queue's window from the estimate; silence would leave the
	// estimate standing. A metered row (locality=cloud, or a price fetched
	// from cfg.CostURL) reports usage × per-token price. ReportCost's unit is
	// micro-dollars (int64) — the queue's budget window never sees a float —
	// so the USD figure is scaled by 1e6 before reporting.
	cost := int64(0)
	if a.cfg.Locality == "cloud" || priced {
		if usage := out.GetUsage(); usage != nil {
			usd := float64(usage.GetPromptTokens())*row.prompt/1e6 +
				float64(usage.GetCompletionTokens())*row.completion/1e6
			cost = int64(usd * 1e6)
		}
	}
	fabric.ReportCost(ctx, cost)
	return out, nil
}
