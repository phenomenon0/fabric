package registry

// Wave-9 (FNDW8-04/-05) registry-side tests: O(1) index maintenance and a
// deterministic Open rebuild for duplicate addresses.

import (
	"context"
	"testing"
)

func obsRow(obj, gen, addr string, at int64) Observation {
	return Observation{Object: ObjectID(obj), Generation: gen, Address: addr,
		ObservedAtMS: at, Capabilities: []Capability{AvailableCap("cam", "cam-stream")}}
}

// FNDW8-04: index maintenance touches only the old/new entries per apply — an
// object moving addresses clears its old binding, a second object claiming an
// address replaces the first (last-apply-wins), and withdrawal clears the
// binding — without scanning the whole index.
func TestByAddressIndexMaintenanceIsPerEntry(t *testing.T) {
	s, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// A binds X, then moves to Y: X must stop resolving.
	if err := s.Apply(ctx, obsRow("a", "g1", "hal://x", 100)); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, obsRow("a", "g2", "hal://y", 200)); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.ByAddress(ctx, "hal://x"); ok {
		t.Fatal("a moved object still resolves at its old address")
	}
	if v, ok := s.ByAddress(ctx, "hal://y"); !ok || v.Object != "a" {
		t.Fatalf("moved object not at new address: %+v ok=%v", v, ok)
	}

	// B claims Y too (duplicate-address pathology): B wins (last-apply-wins).
	if err := s.Apply(ctx, obsRow("b", "g1", "hal://y", 300)); err != nil {
		t.Fatal(err)
	}
	if v, ok := s.ByAddress(ctx, "hal://y"); !ok || v.Object != "b" {
		t.Fatalf("last-applied object did not win the address: %+v ok=%v", v, ok)
	}

	// A withdrawal clears the binding entirely.
	if err := s.Apply(ctx, Observation{Object: "b", Generation: "g1", ObservedAtMS: 400}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.ByAddress(ctx, "hal://y"); ok {
		t.Fatal("a withdrawn object still resolves at its address")
	}
}

// FNDW8-05: Open rebuilds the index deterministically in last-apply-wins order
// over (lastObservedAt, object), so a durable store reopened over a snapshot
// with two rows at one address binds the same winner live state bound.
func TestOpenRebuildMatchesLiveLastApplyWins(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Apply in ascending (ObservedAtMS, id) order, mirroring the rebuild rule:
	// the later (larger) observation/object wins the shared address.
	first := obsRow("a", "g1", "hal://dup", 100)
	second := obsRow("b", "g1", "hal://dup", 200)
	if err := s.Apply(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, second); err != nil {
		t.Fatal(err)
	}
	if v, ok := s.ByAddress(ctx, "hal://dup"); !ok || v.Object != "b" {
		t.Fatalf("live winner = %+v ok=%v, want b (later observation)", v, ok)
	}

	// Reopen from the snapshot: the rebuild must bind the same winner.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := s2.ByAddress(ctx, "hal://dup"); !ok || v.Object != "b" {
		t.Fatalf("reopened winner = %+v ok=%v, want b — Open must match live state", v, ok)
	}

	// Equal timestamps break by object id (larger id wins), deterministically.
	dir2 := t.TempDir()
	s3, err := Open(dir2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s3.Apply(ctx, obsRow("c", "g1", "hal://tie", 100)); err != nil {
		t.Fatal(err)
	}
	if err := s3.Apply(ctx, obsRow("d", "g1", "hal://tie", 100)); err != nil {
		t.Fatal(err)
	}
	if v, _ := s3.ByAddress(ctx, "hal://tie"); v.Object != "d" {
		t.Fatalf("tie winner = %q, want d (larger id)", v.Object)
	}
	s4, err := Open(dir2)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := s4.ByAddress(ctx, "hal://tie"); v.Object != "d" {
		t.Fatalf("reopened tie winner = %q, want d", v.Object)
	}
}
