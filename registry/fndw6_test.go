package registry

// Wave-8 repairs on the registry side (FNDW6-03/FNDW6-05): snapshot writes are
// bounded by the same limit reads enforce, and the atomic rename is followed by
// a directory fsync whose failure fails the write closed.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// bigObservation builds an observation whose encoded snapshot exceeds
// maxSnapshotBytes: many capabilities with long ids/types.
func bigObservation(t *testing.T) Observation {
	t.Helper()
	const n = 50000
	caps := make([]Capability, 0, n)
	for i := 0; i < n; i++ {
		caps = append(caps, Capability{
			ID:           fmt.Sprintf("cap-%05d-%s", i, strings.Repeat("x", 48)),
			Type:         "cam-stream-" + strings.Repeat("y", 48),
			Availability: AvailabilityAvailable,
		})
	}
	return Observation{
		Object:       "obj-big",
		Generation:   "boot-1",
		Address:      "hal://big/0",
		Capabilities: caps,
		ObservedAtMS: 100,
	}
}

// FNDW6-03: a durable store refuses to persist a snapshot larger than the
// bound its own Open refuses to load — it can never brick itself on restart.
func TestDurableApplyRefusesSnapshotAboveWriteBound(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	err = s.Apply(ctx, bigObservation(t))
	if !errors.Is(err, ErrSnapshotTooLarge) {
		t.Fatalf("Apply(oversized) = %v, want ErrSnapshotTooLarge", err)
	}
	// In-memory state unchanged: the object was never admitted.
	if _, err := s.Object(ctx, "obj-big"); !errors.Is(err, ErrUnknownObject) {
		t.Fatalf("Object after refused write = %v, want ErrUnknownObject (memory unchanged)", err)
	}
	// Nothing was persisted: a fresh Open over the same dir sees an empty store.
	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got := len(s2.List(ctx)); got != 0 {
		t.Fatalf("reopened store holds %d rows; the refused snapshot must not exist on disk", got)
	}
}

// FNDW6-05: when the directory fsync after the atomic rename fails, the
// durable write fails closed and leaves the in-memory state unchanged.
func TestDurableApplyFailsClosedWhenDirectorySyncFails(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// A healthy baseline write first.
	if err := s.Apply(context.Background(), Observation{
		Object: "obj-a", Generation: "boot-1", Address: "hal://a", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("a.cam", "cam-stream")},
	}); err != nil {
		t.Fatalf("baseline apply: %v", err)
	}

	old := syncDir
	syncDir = func(string) error { return errors.New("injected directory fsync failure") }
	t.Cleanup(func() { syncDir = old })

	err = s.Apply(context.Background(), Observation{
		Object: "obj-b", Generation: "boot-1", Address: "hal://b", ObservedAtMS: 200,
		Capabilities: []Capability{AvailableCap("b.cam", "cam-stream")},
	})
	if err == nil || !strings.Contains(err.Error(), "sync snapshot dir") {
		t.Fatalf("Apply with failing dir fsync = %v, want a directory-sync error", err)
	}
	// Memory unchanged: obj-b was never admitted.
	if _, err := s.Object(context.Background(), "obj-b"); !errors.Is(err, ErrUnknownObject) {
		t.Fatalf("Object(obj-b) after failed sync = %v, want ErrUnknownObject", err)
	}
	if v, err := s.Object(context.Background(), "obj-a"); err != nil || !v.Available {
		t.Fatalf("baseline obj-a lost after failed sync: %+v err=%v", v, err)
	}
}

// FNDW7-06: the by-address index resolves a dispatch gate's address in O(1)
// and distinguishes unknown addresses from known-but-withdrawn objects.
func TestByAddressIndexDistinguishesUnknownAvailableWithdrawn(t *testing.T) {
	s, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, ok := s.ByAddress(ctx, "hal://none"); ok {
		t.Fatal("an address that was never observed resolved to an object")
	}

	obsA := Observation{Object: "obj-a", Generation: "boot-1", Address: "hal://a", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("a.cam", "cam-stream")}}
	if err := s.Apply(ctx, obsA); err != nil {
		t.Fatal(err)
	}
	v, ok := s.ByAddress(ctx, "hal://a")
	if !ok || v.Object != "obj-a" || !v.Available {
		t.Fatalf("ByAddress(hal://a) = %+v ok=%v, want obj-a available", v, ok)
	}

	// Withdrawal: the address still resolves to the known object (identity and
	// route knowledge retained) but availability is gone, so a gate can name
	// the object instead of reporting an unknown address.
	if err := s.Apply(ctx, Observation{Object: "obj-a", Generation: "boot-1", Address: "hal://a", ObservedAtMS: 200}); err != nil {
		t.Fatal(err)
	}
	v, ok = s.ByAddress(ctx, "hal://a")
	if !ok || v.Available {
		t.Fatalf("ByAddress after withdrawal = %+v ok=%v, want known-but-unavailable", v, ok)
	}

	// A cleared route removes the binding entirely.
	if err := s.Apply(ctx, Observation{Object: "obj-a", Generation: "boot-1", ObservedAtMS: 300}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.ByAddress(ctx, "hal://a"); ok {
		t.Fatal("a cleared route still resolves")
	}

	// A durable store rebuilds the index from its snapshot on reopen.
	dir := t.TempDir()
	sd, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := sd.Apply(ctx, obsA); err != nil {
		t.Fatal(err)
	}
	sd2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := sd2.ByAddress(ctx, "hal://a"); !ok || v.Object != "obj-a" {
		t.Fatalf("reopened ByAddress = %+v ok=%v, want obj-a", v, ok)
	}
}
