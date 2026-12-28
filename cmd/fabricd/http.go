package main

// http.go is §22's second rendering of the control surface, and BLUEPRINT §18's
// HTTP line finally built.
//
// Why the coordinator and not the CLI: `fabric status` opens the ledger file
// directly, which is safe because it only reads. Writing is not — fabric.Open
// with a Config.Store CAS-claims the cell's coordinator lease, so a second
// process that wanted to Submit would race fabricd for a key fabricd already
// holds. The surface that submits therefore has to live inside the process that
// already leads the cell, reached over a socket. That is a real trust boundary,
// which is why it is loopback-only and takes a bearer token; §9.2's
// fabric.<cell>.task.submit stays refused because a NATS subject has no client
// principal to check.
//
// Every handler is a marshal of something package fabric already decided. There
// is no filtering, no liveness rule and no scoring here, for the same reason
// there is none in cmd/fabric: the CLI, this, and the MCP server are three
// views of one answer.

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	fabric "github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// httpCallTimeout bounds a /call that named none. It is generous because the
// wait includes queueing behind other tasks, not just the handler — but it is
// finite, because an HTTP client that hangs forever on a task nobody will ever
// place is the "remote failure is invisible" §0 forbids.
const httpCallTimeout = 5 * time.Minute

// serveHTTP starts the control surface and returns a shutdown function.
func serveHTTP(ctx context.Context, addr string, f *fabric.Fabric, st *store.Store, tokenPath string, log *slog.Logger) (func(), error) {
	token, err := loadOrMintToken(tokenPath)
	if err != nil {
		return nil, err
	}
	// Loopback only, checked rather than documented: this is an unauthenticated
	// process's path to Submit if it ever reaches a routable interface, and the
	// bearer token is a second lock, not the first one.
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("-http %q: %w", addr, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("-http %q: the control surface binds loopback only", addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: authed(token, routes(f, st, log)), BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("fabricd: control surface", "err", err)
		}
	}()
	log.Info("fabricd: control surface", "addr", ln.Addr().String(), "token", tokenPath)
	return func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}, nil
}

func routes(f *fabric.Fabric, st *store.Store, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		v, err := fabric.Overview(st, time.Now())
		reply(w, v, err)
	})
	mux.HandleFunc("GET /capabilities", func(w http.ResponseWriter, r *http.Request) {
		v, err := fabric.List(st, time.Now())
		reply(w, v, err)
	})
	mux.HandleFunc("GET /capabilities/{name}", func(w http.ResponseWriter, r *http.Request) {
		v, err := fabric.Describe(st, time.Now(), r.PathValue("name"), queryAttrs(r), r.URL.Query().Get("queue"))
		reply(w, v, err)
	})
	mux.HandleFunc("GET /capabilities/{name}/explain", func(w http.ResponseWriter, r *http.Request) {
		v, err := fabric.Explain(st, time.Now(), r.PathValue("name"), queryAttrs(r), r.URL.Query().Get("queue"))
		reply(w, v, err)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, err := fabric.Status(f, fabric.TaskID(r.PathValue("id")))
		reply(w, v, err)
	})

	// Phase-8 ops control surface (ops.go): coordinator-truthful drain/status
	// rows over the attached coordinator Fabric. These must never run on a
	// worker-only Fabric; ops.go refuses with a precise no-coordinator error.
	mux.HandleFunc("GET /ops", opsStatusHandler(f))
	mux.HandleFunc("POST /ops/nodes/{node}/drain", opsDrainHandler(f))
	mux.HandleFunc("POST /ops/nodes/{node}/rejoin", opsRejoinHandler(f))

	mux.HandleFunc("POST /call", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Capability     string            `json:"capability"`
			Attrs          map[string]string `json:"attrs"`
			Queue          string            `json:"queue"`
			Request        json.RawMessage   `json:"request"`
			TimeoutMS      int               `json:"timeout_ms"`
			IdempotencyKey string            `json:"idempotency_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		timeout := httpCallTimeout
		if in.TimeoutMS > 0 {
			timeout = time.Duration(in.TimeoutMS) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		var opts []fabric.TaskOption
		if in.Queue != "" {
			opts = append(opts, fabric.Queue(in.Queue))
		}
		if in.IdempotencyKey != "" {
			opts = append(opts, fabric.Idempotency(in.IdempotencyKey))
		}
		v, err := fabric.Call(ctx, f, in.Capability, in.Attrs, in.Request, opts...)
		replyCall(w, v, err)
	})

	// Host-resource operations are low-latency, node-pinned commands, not
	// durable scheduled tasks. This authenticated coordinator surface lets the
	// Deck use the worker-owned authority without learning NATS credentials.
	mux.HandleFunc("POST /hosts/{node}/resource", func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimSpace(r.PathValue("node")) == "" {
			fail(w, http.StatusBadRequest, errors.New("resource request needs a node"))
			return
		}
		var in fabricv0.ResourceRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		out, err := fabric.Do[*fabricv0.ResourceReply](ctx, f, "host.resource", &in,
			fabric.Prefer(r.PathValue("node")))
		reply(w, out, err)
	})

	// The two writes that already existed as CLI-only operations. §B.3.3's
	// decision-time principal is the store's PrincipalCoordinator here for the
	// same reason it is in cmd/fabric: reaching this socket means reaching the
	// coordinator host. A real caller identity arrives with tier 1.
	mux.HandleFunc("POST /tasks/{id}/approve", func(w http.ResponseWriter, r *http.Request) {
		reply(w, none{}, st.Resume(time.Now(), r.PathValue("id"), store.PrincipalCoordinator))
	})
	mux.HandleFunc("POST /tasks/{id}/reject", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Reason string `json:"reason"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if strings.TrimSpace(in.Reason) == "" {
			// Not optional: the reason is what Await hands the waiting caller
			// instead of a result (§14).
			fail(w, http.StatusBadRequest, errors.New("reject needs a reason"))
			return
		}
		reply(w, none{}, st.Reject(time.Now(), r.PathValue("id"), in.Reason, store.PrincipalCoordinator))
	})
	// §7's ceiling. The read-modify-write is here and not in the caller because
	// SetQueue writes every column: a client that sent a whole Queue would have
	// to know the weight and max_running it never meant to touch, and the first
	// one that guessed would silently clear them.
	mux.HandleFunc("POST /queues/{id}/quota", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Quota map[string]int64 `json:"quota"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		qs, err := st.Queues()
		if err != nil {
			fail(w, statusFor(err), err)
			return
		}
		for _, q := range qs {
			if q.ID != r.PathValue("id") {
				continue
			}
			q.Quota = in.Quota
			reply(w, none{}, st.SetQueue(q))
			return
		}
		fail(w, http.StatusNotFound, errors.New("no queue "+r.PathValue("id")))
	})
	return mux
}

// reply is the whole rendering: whatever the verb returned, as JSON, with a
// fabric Error's own §4.2 code preserved rather than flattened into a 500.
func reply[T any](w http.ResponseWriter, v T, err error) {
	if err != nil {
		fail(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// replyCall preserves the durable task receipt even when only the synchronous
// wait failed. Retrying without that id would invite a second physical effect;
// the caller can instead inspect the task or repeat the same idempotency key.
func replyCall(w http.ResponseWriter, v fabric.CallResult, err error) {
	if err == nil {
		reply(w, v, nil)
		return
	}
	type callFailure struct {
		fabric.CallResult
		Error     string `json:"error"`
		Code      string `json:"code,omitempty"`
		Retryable bool   `json:"retryable"`
	}
	out := callFailure{CallResult: v, Error: err.Error()}
	var e *fabric.Error
	if errors.As(err, &e) {
		out.Code = e.Code
		out.Retryable = e.Retryable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusFor(err))
	_ = json.NewEncoder(w).Encode(out)
}

type none struct{}

func statusFor(err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	var e *fabric.Error
	if !errors.As(err, &e) {
		return http.StatusInternalServerError
	}
	switch e.Code {
	case fabric.ErrNotFound.Code:
		return http.StatusNotFound
	case fabric.ErrTimeout.Code:
		return http.StatusGatewayTimeout
	case fabric.ErrSchemaMismatch.Code:
		return http.StatusBadRequest
	case fabric.ErrNoWorker.Code:
		// Retryable: nothing provides this *right now*. 503 rather than 404
		// because the fleet is a moving target and a client that gave up
		// permanently would be wrong within a heartbeat.
		return http.StatusServiceUnavailable
	case fabric.ErrBlocked.Code:
		return http.StatusForbidden
	case fabric.ErrUnauthorized.Code:
		return http.StatusForbidden
	case fabric.ErrBudgetExceeded.Code, fabric.ErrAdmissionRejected.Code:
		return http.StatusTooManyRequests
	}
	return http.StatusInternalServerError
}

func fail(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	out := map[string]any{"error": err.Error()}
	var e *fabric.Error
	if errors.As(err, &e) {
		out["code"] = e.Code
		out["retryable"] = e.Retryable
	}
	_ = json.NewEncoder(w).Encode(out)
}

// queryAttrs reads the repeated ?attr=key=value the CLI's -attr mirrors.
func queryAttrs(r *http.Request) map[string]string {
	vs := r.URL.Query()["attr"]
	if len(vs) == 0 {
		return nil
	}
	out := make(map[string]string, len(vs))
	for _, v := range vs {
		k, val, ok := strings.Cut(v, "=")
		if ok {
			out[k] = val
		}
	}
	return out
}

func authed(token string, h http.Handler) http.Handler {
	want := "Bearer " + token
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Constant time: the token is the only thing between a local process
		// and Submit, and a comparison that returns early leaks it a byte at a
		// time to anything that can time this socket.
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(want)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, http.StatusUnauthorized, errors.New("the control surface needs the bearer token from its token file"))
			return
		}
		h.ServeHTTP(w, r)
	})
}

// loadOrMintToken reads the shared secret, creating it on first start.
//
// 0600 and refused if it is anything else: a token file the whole machine can
// read is not a second lock. Minting rather than requiring an operator to
// supply one is deliberate — a surface that needs setup before it works is a
// surface nobody turns on.
func loadOrMintToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err == nil {
		fi, err := os.Stat(path)
		if err != nil {
			return "", err
		}
		if fi.Mode().Perm()&0o077 != 0 {
			return "", fmt.Errorf("%s is mode %o: the control surface token must not be readable by other users", path, fi.Mode().Perm())
		}
		if tok := strings.TrimSpace(string(b)); tok != "" {
			return tok, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(raw[:])
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, []byte(tok+"\n"), 0o600); err != nil {
		return "", err
	}
	return tok, nil
}
