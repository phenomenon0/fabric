package registry

import (
	"context"
	"errors"
	"testing"
)

// dispatchClient models a fabric-side effect consumer (in the real tree: a
// halgw-style send boundary) that never sends on an address alone. It carries
// the generation it observed and refuses to send unless the projection's
// Verify still returns that same generation at dispatch time.
type dispatchClient struct {
	s          *Store
	dispatched int
	refused    int
}

// dispatch is the consumer's send boundary: it rechecks generation and only
// then "sends" to the endpoint's address.
func (c *dispatchClient) dispatch(t *testing.T, id ObjectID, gen string) error {
	t.Helper()
	ep, err := c.s.Verify(context.Background(), id, gen)
	if err != nil {
		c.refused++
		return err
	}
	if ep.Address == "" {
		c.refused++
		t.Fatalf("verify returned an endpoint without an address")
	}
	c.dispatched++
	return nil
}

// TestConsumerDispatchProtocolRechecksGeneration proves the end-to-end
// consumer contract for B3: a consumer resolves an endpoint (route +
// generation) from the projection, and its send boundary rechecks the
// generation at dispatch. When the registry re-observes the object at a new
// generation on the SAME address, the consumer's stale generation is refused —
// the address never proves the physical object — and only a fresh resolution
// lets the dispatch proceed.
func TestConsumerDispatchProtocolRechecksGeneration(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(rosterCam("boot-1", "hal://cam/0", 100, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	c := &dispatchClient{s: s}

	// The consumer resolves through placement discovery (Journey-4/7 style:
	// find an object offering cam-stream), then dispatches under the returned
	// generation.
	offers := s.Offers(context.Background(), Query{Types: []string{"cam-stream"}})
	if len(offers) != 1 {
		t.Fatalf("discovery offers = %d, want 1", len(offers))
	}
	ep := offers[0].Endpoint
	if err := c.dispatch(t, ep.Object, ep.Generation); err != nil {
		t.Fatalf("first dispatch: %v", err)
	}

	// The camera process restarts and is re-observed at boot-2 on the SAME
	// address. The consumer still holds boot-1 (its first endpoint).
	src.Set(rosterCam("boot-2", "hal://cam/0", 200, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	err := c.dispatch(t, ep.Object, ep.Generation)
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("dispatch with pre-reboot generation = %v, want ErrStaleGeneration", err)
	}
	if c.dispatched != 1 {
		t.Fatalf("a stale-generation dispatch was not refused; sent %d times", c.dispatched)
	}

	// The consumer re-discovers (fresh observation) and dispatches under boot-2.
	offers = s.Offers(context.Background(), Query{Types: []string{"cam-stream"}})
	if len(offers) != 1 || offers[0].Endpoint.Generation != "boot-2" {
		t.Fatalf("re-discovery offers = %+v, want boot-2", offers)
	}
	ep2 := offers[0].Endpoint
	if err := c.dispatch(t, ep2.Object, ep2.Generation); err != nil {
		t.Fatalf("dispatch after re-discovery: %v", err)
	}
	if ep2.Address != ep.Address {
		t.Fatalf("test lost its point: the address changed between generations (%q -> %q)",
			ep.Address, ep2.Address)
	}
	if c.dispatched != 2 || c.refused != 1 {
		t.Fatalf("dispatch accounting = %d sent / %d refused; want 2/1", c.dispatched, c.refused)
	}
}

// TestConsumerPlacementNeverSeesStaleAvailabilityAfterWithdrawal proves the
// placement-side consumer contract for B2 across full sync cycles: after the
// registry withdraws an object, the next placement read cannot place work on
// it, and a rejoin at a new generation requires a fresh roster observation
// before the object is placeable again.
func TestConsumerPlacementNeverSeesStaleAvailabilityAfterWithdrawal(t *testing.T) {
	s := memStore(t)
	src := NewSliceSource(rosterCam("boot-1", "hal://cam/0", 100, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	place := func() []Offer { return s.Offers(context.Background(), Query{Types: []string{"cam-stream"}}) }
	if len(place()) != 1 {
		t.Fatalf("placement offers before withdrawal = %d, want 1", len(place()))
	}

	// Withdraw the entire camera roster entry and run the next sync cycle.
	src.Set(rosterCam("boot-2", "", 200, false))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	if o := place(); len(o) != 0 {
		t.Fatalf("placement still offers the withdrawn camera: %+v", o)
	}

	// An older roster (a crashed sync peer replaying stale state) cannot
	// re-arm placement either.
	src.Set(rosterCam("boot-1", "hal://cam/0", 100, true))
	if _, err := s.Sync(context.Background(), src); !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Sync(stale re-arm) = %v, want ErrStaleObservation", err)
	}
	if o := place(); len(o) != 0 {
		t.Fatalf("stale re-arm made placement offer the camera: %+v", o)
	}

	// Fresh observation of a new generation rejoins the fleet.
	src.Set(rosterCam("boot-3", "hal://cam/0", 300, true))
	if _, err := s.Sync(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	if o := place(); len(o) != 1 || o[0].Endpoint.Generation != "boot-3" {
		t.Fatalf("rejoined camera not placeable: %+v", o)
	}
}
