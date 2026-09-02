// Package openai is BLUEPRINT §15's generic OpenAI-compatible adapter:
// `llm.generate` served by any server that answers GET /v1/models and POST
// /v1/chat/completions. §15's table names mlx (:8090 on depths-mac) and
// llama-app as separate rows; they differ only in a base URL and a name, so
// they are one adapter with two settings rather than two packages.
//
// It is the flat sibling of adapters/llamaswap: llama-swap owns a GPU and
// arbitrates residency (§8.2, Invariant XI), while this one talks to a server
// that has already loaded what it serves and swaps nothing. So there is no
// residency ticker here — the model list is read once at Register and the
// advert says loaded=true, because on such a server that is simply true.
package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Config is what an operator types on fabric-worker's command line: where the
// server listens and what to call it in the advert.
type Config struct {
	URL    string // "http://127.0.0.1:8090"; no default — there is no canonical port
	Server string // the `server` attr: "mlx", "llama-app", "vllm"
	// VRAM is the per-call reservation in bytes, and 0 (the default) means
	// unknown, which is deliberately not the same as free. The node this
	// adapter was written for is an M3 Ultra: its GPU memory IS its system
	// memory, there is no separate pool to double-book, and the server has
	// already spent whatever the weights cost before fabric ever connects.
	// Booking an invented number there would refuse work the machine can run.
	// A discrete-GPU server behind this adapter sets it and gets §8's filter.
	VRAM int64
	Log  *slog.Logger
}

// callTimeout bounds one generation. Shorter than llama-swap's ten minutes
// because there is no swap to wait out: the model is loaded or the server is
// not serving it, so a request that has not answered in two minutes is a
// wedged backend and the fabric should reap the attempt rather than hold the
// lease renewing against a corpse.
const callTimeout = 2 * time.Minute

// discoverTimeout bounds GET /v1/models at Register. A worker whose model
// server is not up must fail loudly and quickly (it has nothing to advertise),
// not hang the process start.
const discoverTimeout = 5 * time.Second

type adapter struct {
	cfg    Config
	http   *http.Client
	models []string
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
	a := &adapter{cfg: cfg, http: &http.Client{Timeout: callTimeout}}
	models, err := a.discover(ctx)
	if err != nil {
		return err
	}
	if len(models) == 0 {
		return fmt.Errorf("fabric/openai: %s/v1/models lists no model", cfg.URL)
	}
	a.models = models
	cfg.Log.Info("fabric/openai: serving", "server", cfg.Server, "url", cfg.URL, "models", models)
	return fabric.ProvideAll(f, a.caps(), a.generate)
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
		if m.ID != "" {
			models = append(models, m.ID)
		}
	}
	return models, nil
}

// caps is the advert: one entry per model, told apart by attrs, which is what
// §8's filter matches a submit's model= constraint against.
func (a *adapter) caps() []fabric.Capability {
	caps := make([]fabric.Capability, 0, len(a.models))
	for _, m := range a.models {
		c := fabric.Capability{
			Name: "llm.generate",
			Attrs: map[string]string{
				"server": a.cfg.Server,
				"model":  m,
				// The server holds its models; it does not evict them to serve
				// another. Saying loaded=true is the honest reading, and it is
				// what §8.1's score needs to prefer this node over one that
				// would pay a swap.
				"loaded": "true",
			},
			// Generation has no side effect to undo and a lost lease may be
			// re-run: the same prompt costs the same electricity twice and
			// nothing else.
			Idempotent: true,
			Risk:       fabric.RiskReadOnly,
			SideEffect: fabric.SideEffectNone,
			Timeout:    callTimeout,
			// Cost stays zero: local hardware is free (§8.5). A hosted
			// OpenAI-compatible endpoint behind this adapter is §15's metered
			// row and needs a price per token, which is phase 4b.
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
	// The fallback is the first advertised model: an unplaced `Do` that names
	// none has to run something, and every model on this server is equally
	// loaded, so there is no cheaper one to prefer.
	model, err := Model(ctx, in.GetModel(), a.models[0])
	if err != nil {
		return nil, err
	}
	out, err := Chat(ctx, a.http, a.cfg.URL, model, in)
	if err != nil {
		return nil, err
	}
	// §8.5: local hardware is free, and saying so is not the same as saying
	// nothing. A reported zero corrects the queue's window from the estimate;
	// silence would leave the estimate standing.
	fabric.ReportCost(ctx, 0)
	return out, nil
}
