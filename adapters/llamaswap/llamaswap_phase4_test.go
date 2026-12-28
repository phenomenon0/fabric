package llamaswap

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/resourcebroker"
)

// stubSwap is a llama-swap stand-in whose unload endpoint can lie: it answers
// 2xx without changing what /running reports, or it can unload everything.
type stubSwap struct {
	*httptest.Server
	mu     sync.Mutex
	ready  []string
	chat   int
	unload []string
	// mode: "clean" removes only the named model, "noop" keeps everything,
	// "all" clears the whole resident set.
	mode string
}

func newStubSwap(t *testing.T, mode string, ready ...string) *stubSwap {
	s := &stubSwap{ready: ready, mode: mode}
	mux := http.NewServeMux()
	mux.HandleFunc("/running", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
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
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/api/models/unload/", func(w http.ResponseWriter, r *http.Request) {
		model := r.URL.Path[len("/api/models/unload/"):]
		s.mu.Lock()
		defer s.mu.Unlock()
		s.unload = append(s.unload, model)
		switch s.mode {
		case "clean":
			kept := s.ready[:0]
			for _, m := range s.ready {
				if m != model {
					kept = append(kept, m)
				}
			}
			s.ready = kept
		case "all":
			s.ready = nil
		case "noop":
			// success with no effect
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		s.chat++
		s.mu.Unlock()
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"unexpected"}}]}`)
	})
	s.Server = httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

// A broker that refuses the reconciliation (the observed resident set cannot
// fit the configured device) must not leave the adapter advertising that
// residency. The loaded claim is dropped immediately and the advert republished
// cold — a reconcile failure is a false-ready hazard, not merely a stale-probe
// hazard.
func TestBrokerReconcileFailureDropsAdvertisedResidency(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// huge's reservation (8 MiB weights + 1024 ctx of KV) exceeds the broker's
	// 30 MiB device, so a reconcile reporting huge resident must fail.
	s := newStubSwap(t, "clean", "small")
	f := openFabric(t)
	conf := testConfig(t, model{"small", 2048}, model{"huge", 8 << 20})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	a, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b})
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := a.refresh(ctx); err != nil || !changed {
		t.Fatalf("first refresh = changed=%v err=%v, want changed", changed, err)
	}
	if a.resident() != "small" {
		t.Fatalf("resident = %q, want small after a clean first reconcile", a.resident())
	}
	for _, c := range a.caps() {
		if c.Attrs["model"] == "small" && c.Attrs["loaded"] != "true" {
			t.Fatalf("small advertises loaded=%q after a successful reconcile", c.Attrs["loaded"])
		}
	}

	s.mu.Lock()
	s.ready = []string{"huge"}
	s.mu.Unlock()
	changed, err := a.refresh(ctx)
	if err == nil {
		t.Fatal("refresh succeeded when the observed set cannot fit the device ledger")
	}
	if !changed {
		t.Fatal("reconcile failure did not report a change: the false residency claim would stay on the wire")
	}
	if a.resident() != "" {
		t.Fatalf("resident = %q after a refused reconcile, want none", a.resident())
	}
	for _, c := range a.caps() {
		if c.Attrs["loaded"] != "false" {
			t.Errorf("advert still claims %s is loaded after the broker refused the reconcile",
				c.Attrs["model"])
		}
	}
	if got := b.Snapshot().Devices[0]; !got.Uncertain {
		t.Fatalf("device not uncertain after a refused reconcile: %+v", got)
	}
}

// The adapter's acquire path surfaces the broker's fail-closed outcome for an
// unload that reports success without unloading: no grant, no generation, and
// the resident accounting is unchanged. The caller receives a retryable typed
// error.
func TestAdapterIneffectiveUnloadRefusesGrantAndGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := newStubSwap(t, "noop", "big") // unload 2xx but big stays resident
	f := openFabric(t)
	conf := testConfig(t, model{"big", 4096}, model{"small", 2048})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 30 << 20}})
	a, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.refresh(ctx); err != nil {
		t.Fatalf("refresh: %v", err)
	}

	_, err = a.acquire(ctx, resourcebroker.AcquireRequest{ID: "small-1", Device: "gpu0", Model: "small", Bytes: a.vram["small"], TTL: -1})
	if !errors.Is(err, resourcebroker.ErrUnloadIneffective) {
		t.Fatalf("acquire against a no-op unload endpoint = %v, want ErrUnloadIneffective", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unload) != 1 || s.unload[0] != "big" {
		t.Fatalf("backend unloads = %v, want exactly one attempt at idle big", s.unload)
	}
	if s.chat != 0 {
		t.Fatalf("%d generation(s) reached the backend after an ineffective unload; a grant must not follow a no-op unload", s.chat)
	}
	if got := b.Snapshot().Devices[0].Used; got == 0 {
		t.Fatalf("broker lost the resident charge after an ineffective unload: %+v", b.Snapshot())
	}
}

// Permanent eviction faults must not be marked retryable: retrying a request
// that cannot be admitted until the backend is repaired would churn the queue.
// Transient states stay retryable.
func TestAdmissionErrorClassification(t *testing.T) {
	cases := []struct {
		err   error
		retry bool
	}{
		{resourcebroker.ErrEvictionDisabled, false},
		{resourcebroker.ErrEvictionScope, false},
		{resourcebroker.ErrUnloadIneffective, true},
		{resourcebroker.ErrNoCapacity, true},
		{resourcebroker.ErrReconcileNeeded, true},
		{errors.New("backend unreachable"), true},
	}
	for _, tc := range cases {
		if got := admissionRetryable(tc.err); got != tc.retry {
			t.Errorf("admissionRetryable(%v) = %v, want %v", tc.err, got, tc.retry)
		}
	}
}

// A backend whose "per-model" unload actually clears the whole resident set
// evicts active work along with the idle target. The adapter must refuse the
// replacement, surface the scope violation, and leave the device faulted so no
// later request replaces through that backend. This is what "verify per-model
// unload compatibility before enabling real replacement" protects against: the
// all-model endpoint (or a broken per-model one) silently kills whatever else
// is resident.
func TestAdapterScopeViolatingUnloadIsRefusedAndFaultsTheDevice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := newStubSwap(t, "all", "idle", "busy") // unload clears everything
	f := openFabric(t)
	conf := testConfig(t, model{"idle", 2048}, model{"busy", 2048}, model{"new", 2048})
	b := resourcebroker.New(resourcebroker.Config{Devices: map[string]int64{"gpu0": 50 << 20}})
	a, err := newAdapter(f, Config{URL: s.URL, ConfigPath: conf, Log: quiet(), Broker: b})
	if err != nil {
		t.Fatal(err)
	}
	// busy is an active consumer: reconcile through the broker and pin its
	// lease, as an in-flight generation would.
	active, err := b.AcquireAfterReconcile(ctx, resourcebroker.AcquireRequest{
		ID: "busy-use", Device: "gpu0", Model: "busy", Bytes: a.vram["busy"], TTL: -1,
	}, a.observeForGrant)
	if err != nil {
		t.Fatalf("pin busy: %v", err)
	}
	if err := b.Pin(active.Lease.ID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = b.Unpin(active.Lease.ID)
		b.Release(active.Lease.ID)
	}()

	// Loading new requires evicting idle; the backend answers 2xx and unloads
	// idle AND busy.
	_, err = a.acquire(ctx, resourcebroker.AcquireRequest{ID: "new-1", Device: "gpu0", Model: "new", Bytes: a.vram["new"], TTL: -1})
	if !errors.Is(err, resourcebroker.ErrEvictionScope) {
		t.Fatalf("acquire through an all-model unload backend = %v, want ErrEvictionScope", err)
	}
	s.mu.Lock()
	unloads := append([]string(nil), s.unload...)
	chat := s.chat
	s.mu.Unlock()
	if len(unloads) != 1 || unloads[0] != "idle" {
		t.Fatalf("backend unloads = %v, want only the idle target asked for", unloads)
	}
	if chat != 0 {
		t.Fatalf("%d generations reached the backend after active work was evicted", chat)
	}
	snap := b.Snapshot().Devices[0]
	if snap.EvictionFault == "" {
		t.Fatalf("scope violation did not fault the device: %+v", snap)
	}
	// The active consumer's charge is retained conservatively even though the
	// backend lost the model: no replacement grants into that gap.
	if got := snap.Used; got != a.vram["busy"] {
		t.Fatalf("used = %d, want busy's reservation %d retained", got, a.vram["busy"])
	}
}
