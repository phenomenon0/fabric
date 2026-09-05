package registry

import (
	"context"
	"errors"
	"testing"
)

// roster helpers used by the fake-registry (consumer contract) tests.

func rosterCam(gen, addr string, atMS int64, avail bool) Observation {
	caps := []Capability{AvailableCap("cam", "cam-stream")}
	if !avail {
		caps = nil // empty set = withdrawal
	}
	return Observation{Object: "cam-a", Generation: gen, Address: addr, Capabilities: caps, ObservedAtMS: atMS}
}

// TestSyncPopulatesProjectionFromFakeRegistry proves the fabric-side consumer
// contract: the projection applies a full roster snapshot from a Source (the
// fake registry) and placement reads then see exactly the observed objects.
func TestSyncPopulatesProjectionFromFakeRegistry(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(
		rosterCam("boot-1", "hal://cam/0", 100, true),
		Observation{
			Object: "mic-a", Generation: "m1", Address: "hal://mic/0", ObservedAtMS: 100,
			Capabilities: []Capability{AvailableCap("mic", "mic-stream")},
		},
	)
	n, err := s.Sync(context.Background(), src)
	if err != nil || n != 2 {
		t.Fatalf("Sync = %d, %v; want 2, nil", n, err)
	}
	if o := s.Offers(context.Background(), Query{Types: []string{"cam-stream"}}); len(o) != 1 || o[0].Object != "cam-a" {
		t.Fatalf("cam offers = %+v, want cam-a", o)
	}
	if o := s.Offers(context.Background(), Query{Types: []string{"mic-stream"}}); len(o) != 1 || o[0].Object != "mic-a" {
		t.Fatalf("mic offers = %+v, want mic-a", o)
	}
	// A second Sync of the same roster is idempotent (no error, no churn).
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatalf("second Sync = %v, want nil", err)
	}
}

// TestSyncWithdrawalReachesPlacementImmediately proves that when the fake
// registry's roster drops an object to an empty capability set, the next
// Sync makes placement lose it immediately — no TTL, no stale availability —
// while List still shows the offline identity.
func TestSyncWithdrawalReachesPlacementImmediately(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(rosterCam("boot-1", "hal://cam/0", 100, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 {
		t.Fatalf("offer before withdrawal = %d, want 1", len(o))
	}
	// The registry withdraws the whole camera roster entry.
	src.Set(rosterCam("boot-2", "", 200, false))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("withdrawal not effective after Sync: %+v", o)
	}
	got := s.List(context.Background())
	if len(got) != 1 || got[0].Object != "cam-a" || got[0].Available {
		t.Fatalf("List = %+v, want the offline cam-a identity retained", got)
	}
}

// TestSyncRefusesRegistryClockRegression proves the freshness rule at the
// sync boundary: a registry that regresses its clock cannot silently re-arm
// withdrawn availability with an old observation; the refusal propagates.
func TestSyncRefusesRegistryClockRegression(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(rosterCam("boot-1", "hal://cam/0", 100, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	// Withdraw at t=300...
	src.Set(rosterCam("boot-2", "", 300, false))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	// ...then the registry's clock regresses and it re-sends an old rejoin.
	src.Set(rosterCam("boot-2", "hal://cam/0", 150, true))
	n, err := s.Sync(context.Background(), src)
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Sync(stale roster) = %d, %v; want ErrStaleObservation", n, err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("stale roster re-armed availability: %+v", o)
	}
	// A genuinely fresh rejoin observation succeeds.
	src.Set(rosterCam("boot-3", "hal://cam/0", 301, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatalf("Sync(fresh rejoin) = %v, want nil", err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 {
		t.Fatalf("rejoin did not restore the offer: %+v", o)
	}
}

// TestSyncSourceFailurePropagatesAndRecovers proves the consumer contract's
// error half: a source that cannot be reached fails the Sync without touching
// state, and once the source recovers a Sync applies normally.
func TestSyncSourceFailurePropagatesAndRecovers(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(rosterCam("boot-1", "hal://cam/0", 100, true))
	src.Fail(errors.New("registry unreachable"))
	n, err := s.Sync(context.Background(), src)
	if err == nil || n != 0 {
		t.Fatalf("Sync(failed source) = %d, %v; want 0 and the source error", n, err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("failed Sync touched state: %+v", o)
	}
	src.Set(rosterCam("boot-1", "hal://cam/0", 100, true)) // Set clears the fault
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatalf("Sync after recovery = %v, want nil", err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 {
		t.Fatalf("recovered Sync did not populate: %+v", o)
	}
}

// TestSyncRosterDuplicateAppliesOnlyNewest proves within-snapshot ordering: a
// roster listing the same object twice applies only its newest statement, so
// a duplicate entry can never smuggle an older statement past the freshness
// rule, regardless of the order the entries arrive in.
func TestSyncRosterDuplicateAppliesOnlyNewest(t *testing.T) {
	s := memStore(t)
	newestFirst := []Observation{
		rosterCam("boot-2", "hal://cam/0", 200, true),
		rosterCam("boot-1", "hal://cam/0", 100, true),
	}
	n, err := s.Sync(context.Background(), NewSliceSource(newestFirst...))
	if err != nil || n != 1 {
		t.Fatalf("Sync = %d, %v; want 1 applied object", n, err)
	}
	v, _ := s.Object(context.Background(), "cam-a")
	if v.Generation != "boot-2" {
		t.Fatalf("generation = %q, want the newest roster statement boot-2", v.Generation)
	}
}
