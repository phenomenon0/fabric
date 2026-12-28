package resourcebroker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// A lifecycle eviction is verified before the replacement grant: the backend
// must have removed exactly the idle model the broker chose. These tests stage
// backends through scripted observers and unloaders — no HTTP, no sleeps — and
// assert the fail-closed behavior Phase 4 demands: no grant on an unload that
// did not happen, no grant when an unload removed active work, no
// oversubscription under concurrent cold loads, and progress once capacity is
// genuinely available again.

// The normal, scope-clean replacement proves per-model unload compatibility:
// the unload is re-observed, the target is gone, nothing else moved, and only
// then is the new model granted.
func TestScopeCleanEvictionVerifiesPerModelUnload(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	observes := 0
	observe := func(context.Context, string) ([]Resident, error) {
		observes++
		switch observes {
		case 1:
			return []Resident{{Model: "old", Bytes: 6}}, nil
		default:
			return nil, nil
		}
	}
	var unloads []string
	got, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "new", Device: "gpu0", Model: "new", Bytes: 6, TTL: -1}, observe,
		func(_ context.Context, _ string, model string) error {
			unloads = append(unloads, model)
			return nil
		})
	if err != nil || got.Lease.ID != "new" {
		t.Fatalf("lifecycle = %#v, %v", got, err)
	}
	if len(unloads) != 1 || unloads[0] != "old" {
		t.Fatalf("unloaded %v, want only idle old", unloads)
	}
	if observes != 2 {
		t.Fatalf("observations = %d, want observe -> re-observe = 2", observes)
	}
	snap := b.Snapshot().Devices[0]
	if !snap.EvictionVerified {
		t.Fatalf("device not marked eviction-verified after a scope-clean unload: %+v", snap)
	}
	if snap.EvictionFault != "" {
		t.Fatalf("clean eviction set a fault: %q", snap.EvictionFault)
	}
	if got := snap.Used; got != 6 {
		t.Fatalf("used = %d, want the new model's 6 (old was re-observed gone)", got)
	}
}

// An unload that reports success but leaves the model resident is a backend
// that cannot do per-model replacement. The lifecycle fails closed with
// ErrUnloadIneffective, no grant is made, and the accounting keeps charging
// the resident model. The failure is per-request: once a later observation
// proves the model actually left, the same request shape grants (eventual
// progress when capacity is genuinely available).
func TestIneffectiveUnloadFailsClosedAndRecoversWhenItTakesEffect(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	observes := 0
	observe := func(context.Context, string) ([]Resident, error) {
		observes++
		if observes < 3 {
			// Before the request and after the "successful" unload: old is
			// still resident; the unload did not unload.
			return []Resident{{Model: "old", Bytes: 6}}, nil
		}
		// A later request sees that old has since left (async unload, manual
		// fix, restart).
		return nil, nil
	}
	var unloads int
	_, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "first", Device: "gpu0", Model: "new", Bytes: 6, TTL: -1}, observe,
		func(context.Context, string, string) error {
			unloads++
			return nil
		})
	if !errors.Is(err, ErrUnloadIneffective) {
		t.Fatalf("ineffective unload = %v, want ErrUnloadIneffective", err)
	}
	if unloads != 1 {
		t.Fatalf("unload attempts = %d, want exactly 1: an ineffective unload must not lead to more evictions in the same request", unloads)
	}
	snap := b.Snapshot().Devices[0]
	if got := snap.Used; got != 6 {
		t.Fatalf("used after ineffective unload = %d, want old still charged at 6", got)
	}
	if len(snap.Models) != 1 || snap.Models[0].Model != "old" {
		t.Fatalf("models after ineffective unload = %+v, want only old resident", snap.Models)
	}
	if snap.EvictionFault != "" {
		t.Fatalf("ineffective unload set a permanent fault: %q", snap.EvictionFault)
	}

	// Capacity is genuinely available once the observation proves old is gone.
	got, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "second", Device: "gpu0", Model: "new", Bytes: 6, TTL: -1}, observe,
		func(context.Context, string, string) error {
			unloads++
			return nil
		})
	if err != nil || got.Lease.ID != "second" {
		t.Fatalf("retry after effective unload = %#v, %v", got, err)
	}
}

// A backend whose unload removes more than the idle target — active work with
// pinned leases included — violates per-model scope. The lifecycle refuses the
// grant, records a device fault, and disables eviction-driven replacement:
// later requests that would need an eviction fail closed with
// ErrEvictionDisabled, while a request that fits without eviction still works.
func TestScopeViolatingUnloadFaultsAndDisablesReplacement(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	// Stage: idle "old" (30) and active "busy" (30) resident; busy is pinned.
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "old", Bytes: 30}, {Model: "busy", Bytes: 30}}); err != nil {
		t.Fatal(err)
	}
	busy, err := b.Acquire(AcquireRequest{ID: "busy-use", Device: "gpu0", Model: "busy", Bytes: 30, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Pin(busy.Lease.ID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = b.Unpin(busy.Lease.ID)
		b.Release(busy.Lease.ID)
	}()

	// The backend's unload handler unloads everything, not just the target.
	observes := 0
	observe := func(context.Context, string) ([]Resident, error) {
		observes++
		if observes == 1 {
			return []Resident{{Model: "old", Bytes: 30}, {Model: "busy", Bytes: 30}}, nil
		}
		// After the all-model unload, nothing is resident.
		return nil, nil
	}
	_, err = b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "new", Device: "gpu0", Model: "new", Bytes: 60, TTL: -1}, observe,
		func(context.Context, string, string) error { return nil })
	if !errors.Is(err, ErrEvictionScope) {
		t.Fatalf("scope-violating unload = %v, want ErrEvictionScope", err)
	}
	if !strings.Contains(err.Error(), "busy") {
		t.Fatalf("scope error does not name the active model lost: %v", err)
	}
	snap := b.Snapshot().Devices[0]
	if snap.EvictionFault == "" {
		t.Fatalf("scope violation did not record a device fault: %+v", snap)
	}
	if snap.EvictionVerified {
		t.Fatalf("scope-violating unload marked the device verified: %+v", snap)
	}
	// Active work keeps its conservative charge even though the backend lost it.
	if got := snap.Used; got != 30 {
		t.Fatalf("used = %d, want busy's pinned charge of 30 retained", got)
	}

	// A request that fits the remaining capacity without eviction still works.
	fits, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "fits", Device: "gpu0", Model: "small", Bytes: 10, TTL: -1}, noOpObserve,
		func(context.Context, string, string) error { return nil })
	if err != nil || fits.Lease.ID != "fits" {
		t.Fatalf("fit-without-eviction after fault = %#v, %v", fits, err)
	}
	b.Release("fits")

	// A request that would need eviction is refused: replacement stays disabled.
	_, err = b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "needs-eviction", Device: "gpu0", Model: "big", Bytes: 80, TTL: -1},
		func(context.Context, string) ([]Resident, error) {
			observes++
			return []Resident{{Model: "small", Bytes: 10}}, nil
		},
		func(context.Context, string, string) error { return nil })
	if !errors.Is(err, ErrEvictionDisabled) {
		t.Fatalf("post-fault eviction attempt = %v, want ErrEvictionDisabled", err)
	}
	if !strings.Contains(err.Error(), "unloading old") {
		t.Fatalf("disabled error lacks the recorded fault reason: %v", err)
	}
	if _, err := b.Evictable("gpu0"); !errors.Is(err, ErrEvictionDisabled) {
		t.Fatalf("Evictable on a faulted device = %v, want ErrEvictionDisabled", err)
	}
}

// A failed backend observation during the lifecycle marks the device uncertain
// and keeps the last accounting charged; the uncertainty gates direct grants
// until a successful observation proves the state. This is "uncertain memory
// is charged until reconciliation proves it free".
func TestFailedObservationChargesUncertaintyUntilProvenFree(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.RequireReconcile("gpu0", true); err != nil {
		t.Fatal(err)
	}
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "resident", Bytes: 80}}); err != nil {
		t.Fatal(err)
	}
	observes := 0
	observe := func(context.Context, string) ([]Resident, error) {
		observes++
		switch observes {
		case 1:
			return nil, errors.New("backend unreachable")
		default:
			return []Resident{{Model: "resident", Bytes: 80}}, nil
		}
	}
	if _, err := b.AcquireAfterReconcile(context.Background(),
		AcquireRequest{ID: "blocked", Device: "gpu0", Model: "new", Bytes: 10, TTL: -1}, observe); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("lifecycle with failed observation = %v, want ErrReconcileNeeded", err)
	}
	snap := b.Snapshot().Devices[0]
	if !snap.Uncertain {
		t.Fatalf("freshness after failed observation = observed=%v uncertain=%v, want uncertain", snap.Observed, snap.Uncertain)
	}
	if got := snap.Used; got != 80 {
		t.Fatalf("uncertain accounting used = %d, want the last known 80 kept charged", got)
	}
	// Direct grants stay gated while the observation is unproven.
	if _, err := b.Acquire(AcquireRequest{ID: "direct", Device: "gpu0", Model: "new", Bytes: 10, TTL: -1}); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("direct acquire while uncertain = %v, want ErrReconcileNeeded", err)
	}
	// The next successful lifecycle re-proves the state and grants.
	got, err := b.AcquireAfterReconcile(context.Background(),
		AcquireRequest{ID: "recovered", Device: "gpu0", Model: "new", Bytes: 10, TTL: -1}, observe)
	if err != nil || got.Lease.ID != "recovered" {
		t.Fatalf("lifecycle after recovery = %#v, %v", got, err)
	}
	if s := b.Snapshot().Devices[0]; s.Uncertain || !s.Observed {
		t.Fatalf("device still uncertain after a successful observation: %+v", s)
	}
}

// A backend timeout mid-lifecycle: the observation is canceled by the caller's
// bound and the lifecycle reports it, never granting into unknown state.
func TestLifecycleBackendTimeoutFailsClosed(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	started := make(chan struct{})
	releaseObserve := make(chan struct{})
	observe := func(ctx context.Context, _ string) ([]Resident, error) {
		close(started)
		select {
		case <-releaseObserve:
			return []Resident{{Model: "old", Bytes: 6}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.AcquireWithEviction(ctx, AcquireRequest{ID: "timed", Device: "gpu0", Model: "new", Bytes: 6, TTL: -1}, observe,
			func(context.Context, string, string) error { return nil })
		done <- err
	}()
	<-started // the observer is inside the backend call; cancel its bound
	cancel()
	if err := <-done; !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("canceled backend observation = %v, want ErrReconcileNeeded", err)
	}
	if !b.Snapshot().Devices[0].Uncertain {
		t.Fatalf("device not marked uncertain after an aborted observation")
	}
	close(releaseObserve)
}

// Concurrent cold loads of distinct models on a small device never
// oversubscribe: grants stop at capacity, failed requests are typed, and once
// a reservation is released (OOM) the next request proceeds — progress when
// capacity is genuinely available. Run under -race to shake the gate.
func TestConcurrentColdLoadsNeverOversubscribe(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	const (
		workers = 12
		size    = int64(60) // only one 60-byte model fits in 100
	)
	type result struct {
		id  string
		err error
	}
	results := make(chan result, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("load-%d", i)
			got, err := b.AcquireWithEviction(context.Background(),
				AcquireRequest{ID: id, Device: "gpu0", Model: "m" + id, Bytes: size, TTL: -1}, noOpObserve,
				func(context.Context, string, string) error { return nil })
			if err == nil && got.Lease.ID != id {
				err = fmt.Errorf("lease %q for request %q", got.Lease.ID, id)
			}
			results <- result{id: id, err: err}
		}(i)
	}
	wg.Wait()
	close(results)

	var granted []string
	for r := range results {
		if r.err == nil {
			granted = append(granted, r.id)
		} else if !errors.Is(r.err, ErrNoCapacity) {
			t.Fatalf("request %s failed with %v, want ErrNoCapacity for the overflow", r.id, r.err)
		}
	}
	if len(granted) != 1 {
		t.Fatalf("granted %d of %d concurrent cold loads, want exactly 1 (capacity 100, size 60)", len(granted), workers)
	}
	snap := b.Snapshot().Devices[0]
	if got := snap.Used; got != size {
		t.Fatalf("used = %d, want exactly the one grant's %d: no oversubscription", got, size)
	}
	if got := snap.Free; got != 100-size {
		t.Fatalf("free = %d, want %d", got, 100-size)
	}

	// The sole reservation fails to load (OOM): capacity is genuinely free
	// again, and a new request grants — eventual progress.
	ids, err := b.ReportOOM("gpu0", "m"+granted[0])
	if err != nil || len(ids) != 1 {
		t.Fatalf("oom = %v, %v", ids, err)
	}
	if got := b.Snapshot().Devices[0].Used; got != 0 {
		t.Fatalf("used after OOM = %d, want 0", got)
	}
	if got, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "retry", Device: "gpu0", Model: "mretry", Bytes: size, TTL: -1}, noOpObserve,
		func(context.Context, string, string) error { return nil }); err != nil || got.Lease.ID != "retry" {
		t.Fatalf("retry after OOM = %#v, %v", got, err)
	}
}

// A fresh broker (as after a worker restart) grants only through the
// observe-and-grant transaction, and the first grant adopts what the backend
// actually holds rather than assuming an empty device.
func TestFreshBrokerGrantsOnlyAfterReconciliation(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.RequireReconcile("gpu0", true); err != nil {
		t.Fatal(err)
	}
	// Direct acquire is refused before any observation proves the state.
	if _, err := b.Acquire(AcquireRequest{ID: "early", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1}); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("fresh broker direct acquire = %v, want ErrReconcileNeeded", err)
	}
	// The backend already holds 60 bytes; the reconcile-before-grant lifecycle
	// adopts the resident model and never double-books it.
	got, err := b.AcquireAfterReconcile(context.Background(),
		AcquireRequest{ID: "adopt", Device: "gpu0", Model: "m", Bytes: 0, TTL: -1},
		func(context.Context, string) ([]Resident, error) { return []Resident{{Model: "m", Bytes: 60}}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != AdoptedResident {
		t.Fatalf("fresh broker grant kind = %s, want adopted_resident", got.Kind)
	}
	if s := b.Snapshot().Devices[0]; !s.Observed || s.Uncertain || s.Used != 60 {
		t.Fatalf("fresh broker snapshot = %+v, want observed used=60", s)
	}
}

// Concurrent lifecycle evictions serialize observation and grant: observers
// never overlap, and the re-observation between unload and grant is part of
// the same serialized transition. Run under -race.
func TestConcurrentLifecycleEvictionsSerializeObservationAndGrant(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 1000}})
	var mu sync.Mutex
	active, maxActive := 0, 0
	observes := 0
	unloads := 0
	observe := func(context.Context, string) ([]Resident, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		observes++
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		// Every observation sees an empty device; grants are cold loads.
		return nil, nil
	}
	var wg sync.WaitGroup
	const n = 16
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("evict-%d", i)
			_, err := b.AcquireWithEviction(context.Background(),
				AcquireRequest{ID: id, Device: "gpu0", Model: "m" + id, Bytes: 1, TTL: -1}, observe,
				func(context.Context, string, string) error {
					mu.Lock()
					unloads++
					mu.Unlock()
					return nil
				})
			if err != nil {
				t.Errorf("lifecycle %d = %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 1 {
		t.Fatalf("observers overlapped: max active=%d", maxActive)
	}
	if observes != n {
		t.Fatalf("observations = %d, want %d", observes, n)
	}
	if unloads != 0 {
		t.Fatalf("unloads = %d; capacity 1000 held no resident to evict", unloads)
	}
	if got := b.Snapshot().Devices[0].Used; got != n {
		t.Fatalf("used = %d, want %d grants of 1 byte each", got, n)
	}
}
