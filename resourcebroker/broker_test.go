package resourcebroker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestAcquireAdoptsAndChargesModelOnce(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	first, err := b.Acquire(AcquireRequest{ID: "one", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if err != nil || first.Kind != ColdPending {
		t.Fatalf("first = %#v, %v", first, err)
	}
	second, err := b.Acquire(AcquireRequest{ID: "two", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if err != nil || second.Kind != JoinedPending {
		t.Fatalf("second = %#v, %v", second, err)
	}
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	third, err := b.Acquire(AcquireRequest{ID: "three", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if err != nil || third.Kind != AdoptedResident {
		t.Fatalf("third = %#v, %v", third, err)
	}
	s := b.Snapshot()
	if got := s.Devices[0].Used; got != 60 {
		t.Fatalf("used = %d, want 60", got)
	}
	if got := s.Devices[0].Models[0].Leases; got != 3 {
		t.Fatalf("leases = %d, want 3", got)
	}
}

func TestAcquireKnownResidentCanUseAuthoritativeSize(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	got, err := b.Acquire(AcquireRequest{ID: "observer", Device: "gpu0", Model: "m", Bytes: 0, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if got.Lease.Bytes != 60 || got.Kind != AdoptedResident {
		t.Fatalf("acquire = %#v", got)
	}
	if _, err := b.Acquire(AcquireRequest{ID: "cold", Device: "gpu0", Model: "new", Bytes: 0, TTL: -1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero-sized cold acquire = %v", err)
	}
}

func TestAcquireRequestIDIsIdempotent(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	r := AcquireRequest{ID: "id", Device: "gpu0", Model: "m", Bytes: 8, TTL: -1}
	a, err := b.Acquire(r)
	if err != nil {
		t.Fatal(err)
	}
	again, err := b.Acquire(r)
	if err != nil || again != a {
		t.Fatalf("replay = %#v, %v", again, err)
	}
	_, err = b.Acquire(AcquireRequest{ID: "id", Device: "gpu0", Model: "m", Bytes: 9, TTL: -1})
	if !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflict = %v", err)
	}
	if got := b.Snapshot().Devices[0].Used; got != 8 {
		t.Fatalf("used = %d, want 8", got)
	}
}

func TestAcquireReplayDoesNotResurrectReleasedLease(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	r := AcquireRequest{ID: "id", Device: "gpu0", Model: "m", Bytes: 8, TTL: -1}
	if _, err := b.Acquire(r); err != nil {
		t.Fatal(err)
	}
	b.Release("id")
	replay, err := b.Acquire(r)
	if err != nil {
		t.Fatal(err)
	}
	if replay.Lease.Valid {
		t.Fatalf("released request replayed as valid: %#v", replay)
	}
	if got := b.Snapshot().Devices[0].Used; got != 0 {
		t.Fatalf("replay resurrected reservation: used=%d", got)
	}
}

func TestExpiryPinTouchAndOOM(t *testing.T) {
	now := time.Unix(100, 0)
	b := New(Config{Devices: map[string]int64{"gpu0": 10}, Clock: func() time.Time { return now }})
	if _, err := b.Acquire(AcquireRequest{ID: "a", Device: "gpu0", Model: "m", Bytes: 8, TTL: time.Second}); err != nil {
		t.Fatal(err)
	}
	if err := b.Pin("a"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if got := b.Snapshot().Devices[0].Used; got != 8 {
		t.Fatalf("pinned used = %d", got)
	}
	if _, err := b.Touch("a", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := b.Unpin("a"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if got := b.Snapshot().Devices[0].Used; got != 0 {
		t.Fatalf("expired used = %d", got)
	}
	if _, err := b.Acquire(AcquireRequest{ID: "b", Device: "gpu0", Model: "m", Bytes: 8, TTL: -1}); err != nil {
		t.Fatal(err)
	}
	ids, err := b.ReportOOM("gpu0", "m")
	if err != nil || len(ids) != 1 || ids[0] != "b" {
		t.Fatalf("OOM = %v, %v", ids, err)
	}
	if got := b.Snapshot().Devices[0].Used; got != 0 {
		t.Fatalf("OOM used = %d", got)
	}
}

func TestReconcileAndConcurrentAcquireAreSerialized(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	const n = 40
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = b.Acquire(AcquireRequest{ID: "same", Device: "gpu0", Model: "m", Bytes: 80, TTL: -1})
		}()
	}
	wg.Wait()
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 80}}); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	if got := s.Devices[0].Used; got != 80 {
		t.Fatalf("used = %d, want one charge", got)
	}
	if got := s.Devices[0].Models[0].Leases; got != 1 {
		t.Fatalf("leases = %d, want one idempotent lease", got)
	}
}

func TestReconcileCannotRemovePinnedResident(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	lease, err := b.Acquire(AcquireRequest{ID: "use", Device: "gpu0", Model: "m", Bytes: 60, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Pin(lease.Lease.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.ReconcileResidentSet("gpu0", nil); err != nil {
		t.Fatal(err)
	}
	if got := b.Snapshot().Devices[0].Used; got != 60 {
		t.Fatalf("pinned resident was removed: used=%d", got)
	}
	if err := b.Unpin(lease.Lease.ID); err != nil {
		t.Fatal(err)
	}
	b.Release(lease.Lease.ID)
	if got := b.Snapshot().Devices[0].Used; got != 0 {
		t.Fatalf("released stale resident remained: used=%d", got)
	}
}

func TestReconcileReplacementDropsIdleObservedModel(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "old", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	lease, err := b.Acquire(AcquireRequest{ID: "old-use", Device: "gpu0", Model: "old", Bytes: 60, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	b.Release(lease.Lease.ID)
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "new", Bytes: 40}}); err != nil {
		t.Fatal(err)
	}
	s := b.Snapshot()
	if got := s.Devices[0].Used; got != 40 {
		t.Fatalf("used after backend replacement = %d, want 40", got)
	}
	if len(s.Devices[0].Models) != 1 || s.Devices[0].Models[0].Model != "new" {
		t.Fatalf("models after replacement = %#v, want only new", s.Devices[0].Models)
	}
}

func TestRequiredReconcileKeepsLastAccountingButBlocksNewGrant(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.RequireReconcile("gpu0", true); err != nil {
		t.Fatal(err)
	}
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "resident", Bytes: 80}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Acquire(AcquireRequest{ID: "still-blocked", Device: "gpu0", Model: "new", Bytes: 1, TTL: -1}); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("direct acquire after an otherwise successful observation = %v, want ErrReconcileNeeded", err)
	}
	if err := b.MarkUncertain("gpu0"); err != nil {
		t.Fatal(err)
	}
	if got := b.Snapshot().Devices[0].Used; got != 80 {
		t.Fatalf("uncertain accounting used=%d, want retained 80", got)
	}
	if _, err := b.Acquire(AcquireRequest{ID: "blocked", Device: "gpu0", Model: "new", Bytes: 1, TTL: -1}); !errors.Is(err, ErrReconcileNeeded) {
		t.Fatalf("acquire while uncertain = %v, want ErrReconcileNeeded", err)
	}
	got, err := b.AcquireAfterReconcile(context.Background(), AcquireRequest{ID: "new", Device: "gpu0", Model: "new", Bytes: 1, TTL: -1}, func(context.Context, string) ([]Resident, error) {
		return []Resident{{Model: "resident", Bytes: 80}}, nil
	})
	if err != nil || got.Lease.ID != "new" {
		t.Fatalf("reconciled acquire = %#v, %v", got, err)
	}
	if snap := b.Snapshot().Devices[0]; snap.Uncertain || !snap.Observed {
		t.Fatalf("snapshot freshness = observed=%v uncertain=%v", snap.Observed, snap.Uncertain)
	}
}

func TestReconcileMissingPinnedResidentCannotBeAdopted(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "old", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	active, err := b.Acquire(AcquireRequest{ID: "active", Device: "gpu0", Model: "old", Bytes: 60, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Pin(active.Lease.ID); err != nil {
		t.Fatal(err)
	}
	// The lease keeps the old reservation while its caller is still active, but
	// an authoritative replacement proves that the backend no longer has old.
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "new", Bytes: 40}}); err != nil {
		t.Fatal(err)
	}
	next, err := b.Acquire(AcquireRequest{ID: "reload", Device: "gpu0", Model: "old", Bytes: 60, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if next.Kind != JoinedPending {
		t.Fatalf("stale model acquisition kind = %s, want joined_pending", next.Kind)
	}
	snap := b.Snapshot().Devices[0]
	for _, model := range snap.Models {
		if model.Model == "old" && model.Resident {
			t.Fatalf("missing pinned resident remained resident in snapshot: %#v", snap.Models)
		}
	}
}

func TestEvictableWaitsForSharedLifecycleGate(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10}})
	if err := b.RequireReconcile("gpu0", true); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	continueObserve := make(chan struct{})
	var observes int
	observe := func(context.Context, string) ([]Resident, error) {
		observes++
		if observes == 1 {
			close(started)
			<-continueObserve
			return []Resident{{Model: "old", Bytes: 6}}, nil
		}
		return nil, nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.AcquireWithEviction(context.Background(), AcquireRequest{ID: "new", Device: "gpu0", Model: "new", Bytes: 6, TTL: -1}, observe,
			func(context.Context, string, string) error { return nil })
		done <- err
	}()
	<-started
	evictDone := make(chan error, 1)
	go func() {
		_, err := b.Evictable("gpu0")
		evictDone <- err
	}()
	select {
	case err := <-evictDone:
		t.Fatalf("Evictable completed during another lifecycle transition: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	close(continueObserve)
	if err := <-done; err != nil {
		t.Fatalf("lifecycle acquire = %v", err)
	}
	if err := <-evictDone; !errors.Is(err, ErrNoEvictable) {
		t.Fatalf("Evictable after replacement = %v, want ErrNoEvictable", err)
	}
}

func TestAcquireAfterReconcileSerializesObserverAndGrant(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 1000}})
	if err := b.RequireReconcile("gpu0", true); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	active, maxActive, observes := 0, 0, 0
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
		return nil, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = b.AcquireAfterReconcile(context.Background(), AcquireRequest{ID: fmt.Sprintf("id-%d", i), Device: "gpu0", Model: fmt.Sprintf("m-%d", i), Bytes: 1, TTL: -1}, observe)
		}(i)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 1 {
		t.Fatalf("observers overlapped: max active=%d", maxActive)
	}
	if observes != 20 {
		t.Fatalf("observes=%d, want 20", observes)
	}
}

func TestEvictableExcludesLeasedAndPinnedModels(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "idle", Bytes: 20}, {Model: "leased", Bytes: 20}, {Model: "pinned", Bytes: 20}}); err != nil {
		t.Fatal(err)
	}
	leased, err := b.Acquire(AcquireRequest{ID: "leased", Device: "gpu0", Model: "leased", Bytes: 20, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := b.Acquire(AcquireRequest{ID: "pinned", Device: "gpu0", Model: "pinned", Bytes: 20, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Pin(pinned.Lease.ID); err != nil {
		t.Fatal(err)
	}
	defer b.Release(leased.Lease.ID)
	got, err := b.Evictable("gpu0")
	if err != nil || len(got) != 1 || got[0].Model != "idle" {
		t.Fatalf("evictable = %#v, %v; only idle may be unloaded", got, err)
	}
}
