package resourcebroker

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Phase 4 accounts for node-local inference alongside other compute consumers
// and keeps a device's ledger node-local: occupancy on one device never
// satisfies or spoils a grant on another, and every consumer of one resident
// model — a node-local inference session and a remote llm.generate alike —
// shares a single charge. Locality *placement* (a job that must run on the
// sensor's node) is enforced by the scheduler's attribute filter and node
// headroom accounting in sched/place.go; at the broker layer the equivalent
// guarantee is that a reservation names exactly one device and no other
// device's capacity or residency can stand in for it.

// Two devices have independent ledgers: a full gpu0 does not block gpu1, and
// gpu0's occupancy is untouched by gpu1 grants. A broker grant can therefore
// never silently move a job onto another device's capacity.
func TestDeviceLedgersDoNotSpillAcrossDevices(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 10, "gpu1": 10}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "local-big", Bytes: 10}}); err != nil {
		t.Fatal(err)
	}
	if got := b.Snapshot().Devices[0].Free; got != 0 {
		t.Fatalf("gpu0 free = %d, want 0 (full)", got)
	}
	// gpu1 is a different host ledger: it is empty and grants its own cold load.
	got, err := b.AcquireWithEviction(context.Background(),
		AcquireRequest{ID: "on-gpu1", Device: "gpu1", Model: "m", Bytes: 8, TTL: -1}, noOpObserve,
		func(context.Context, string, string) error { return nil })
	if err != nil || got.Lease.ID != "on-gpu1" {
		t.Fatalf("gpu1 cold load = %#v, %v", got, err)
	}
	s := b.Snapshot()
	for _, d := range s.Devices {
		switch d.Device {
		case "gpu0":
			if d.Used != 10 || d.Free != 0 {
				t.Fatalf("gpu0 after a gpu1 grant = used %d free %d; the ledger spilled", d.Used, d.Free)
			}
		case "gpu1":
			if d.Used != 8 || d.Free != 2 {
				t.Fatalf("gpu1 = used %d free %d, want 8/2", d.Used, d.Free)
			}
		}
	}
}

// Residency is per device, not per model name: a model that is resident on
// gpu0 cannot be adopted on gpu1, so a request that meant "use the resident
// model" on the wrong device fails instead of silently borrowing another
// device's occupancy.
func TestResidencyDoesNotTravelBetweenDevices(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100, "gpu1": 100}})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 60}}); err != nil {
		t.Fatal(err)
	}
	// Zero bytes means "use the authoritative size" — but gpu1 has no record
	// of m, so zero is an invalid cold load rather than a free adoption.
	if _, err := b.Acquire(AcquireRequest{ID: "wrong-device", Device: "gpu1", Model: "m", Bytes: 0, TTL: -1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("adopting gpu0's resident on gpu1 = %v, want ErrInvalidRequest", err)
	}
	// The same request on the owning device adopts the resident.
	got, err := b.Acquire(AcquireRequest{ID: "right-device", Device: "gpu0", Model: "m", Bytes: 0, TTL: -1})
	if err != nil || got.Kind != AdoptedResident {
		t.Fatalf("gpu0 adoption = %#v, %v", got, err)
	}
}

// Node-local inference and remote generation are two consumers of the same
// resident model. The model is charged once, both leases share it, and neither
// an idle-replacement pass nor a reconciliation can evict it while either
// consumer holds a lease — the active node-local session pins the same bytes a
// remote call does.
func TestNodeLocalAndRemoteConsumersShareOneChargeAndBlockEviction(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100}, Clock: func() time.Time { return time.Unix(100, 0) }})
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "m", Bytes: 40}, {Model: "other", Bytes: 40}}); err != nil {
		t.Fatal(err)
	}
	local, err := b.Acquire(AcquireRequest{ID: "local-infer", Device: "gpu0", Model: "m", Bytes: 40, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	remote, err := b.Acquire(AcquireRequest{ID: "remote-gen", Device: "gpu0", Model: "m", Bytes: 40, TTL: -1})
	if err != nil {
		t.Fatal(err)
	}
	// The bound I/O session: the node-local consumer pins its lease so the
	// session outlives a single call; expiry cannot take it while pinned.
	if err := b.Pin(local.Lease.ID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = b.Unpin(local.Lease.ID)
		b.Release(local.Lease.ID)
	}()
	defer b.Release(remote.Lease.ID)

	snap := b.Snapshot().Devices[0]
	if got := snap.Used; got != 80 {
		t.Fatalf("used = %d, want m charged once (40) plus other (40) = 80", got)
	}
	for _, m := range snap.Models {
		if m.Model == "m" && (m.Leases != 2 || !m.Resident) {
			t.Fatalf("model m snapshot = %+v, want 2 shared leases over one resident charge", m)
		}
	}
	// Idle replacement can evict only other, never m: m has consumers.
	evictable, err := b.Evictable("gpu0")
	if err != nil || len(evictable) != 1 || evictable[0].Model != "other" {
		t.Fatalf("evictable = %+v, %v; want only other", evictable, err)
	}
	// A reconciliation that loses m (as after a restart) keeps its charge while
	// the pinned node-local session is active and marks it non-resident, so a
	// later grant reloads instead of adopting stale residency.
	if err := b.ReconcileResidentSet("gpu0", []Resident{{Model: "other", Bytes: 40}}); err != nil {
		t.Fatal(err)
	}
	snap = b.Snapshot().Devices[0]
	if got := snap.Used; got != 80 {
		t.Fatalf("used after reconcile = %d, want pinned m still charged: 80", got)
	}
	again, err := b.Acquire(AcquireRequest{ID: "reload", Device: "gpu0", Model: "m", Bytes: 40, TTL: -1})
	if err != nil || again.Kind != JoinedPending {
		t.Fatalf("re-acquire of lost-but-pinned m = %#v, %v; want joined_pending (no stale adoption)", again, err)
	}
}

// Conflicting backend authorities on one device are rejected fail-closed;
// identical authorities may bind repeatedly; and two devices may each pick
// their own authority without conflict.
func TestResidentAuthorityBindingIsPerDeviceAndFailClosed(t *testing.T) {
	b := New(Config{Devices: map[string]int64{"gpu0": 100, "gpu1": 100}})
	if err := b.BindResidentAuthority("gpu0", "http://backend-a"); err != nil {
		t.Fatal(err)
	}
	// Same authority rebinding (a second adapter on the same backend) is fine.
	if err := b.BindResidentAuthority("gpu0", "http://backend-a"); err != nil {
		t.Fatalf("same-authority rebind = %v", err)
	}
	// A different authority on the same device is a conflict.
	if err := b.BindResidentAuthority("gpu0", "http://backend-b"); !errors.Is(err, ErrAuthorityConflict) {
		t.Fatalf("conflicting authority = %v, want ErrAuthorityConflict", err)
	}
	// gpu1 keeps its own authority: one host, two independent ledgers.
	if err := b.BindResidentAuthority("gpu1", "http://backend-b"); err != nil {
		t.Fatalf("gpu1 authority = %v", err)
	}
	if err := b.BindResidentAuthority("gpu0", ""); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty authority = %v, want ErrInvalidRequest", err)
	}
}
