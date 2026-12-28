package registry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func memStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open("")
	if err != nil {
		t.Fatalf("Open(memory): %v", err)
	}
	return s
}

func apply(t *testing.T, s *Store, obs Observation) {
	t.Helper()
	if err := s.Apply(context.Background(), obs); err != nil {
		t.Fatalf("Apply(%s gen %s): %v", obs.Object, obs.Generation, err)
	}
}

// camObs is a convenient camera observation: one available cam-stream
// capability at addr with the given boot/source generation and observed time.
func camObs(gen, addr string, atMS int64) Observation {
	return Observation{
		Object:       "cam-a",
		Generation:   gen,
		Address:      addr,
		Capabilities: []Capability{AvailableCap("cam", "cam-stream")},
		ObservedAtMS: atMS,
	}
}

func offerTypes(t *testing.T, s *Store, q Query) map[ObjectID][]string {
	t.Helper()
	out := map[ObjectID][]string{}
	for _, o := range s.Offers(context.Background(), q) {
		for _, c := range o.Caps {
			out[o.Object] = append(out[o.Object], c.Type)
		}
	}
	return out
}

// TestBindStableIdentityToCurrentRouteAndGeneration pins the B1 mechanic: one
// observation mints a stable identity bound to the current route and the
// observed boot/source generation, and dispatch resolves that pair.
func TestBindStableIdentityToCurrentRouteAndGeneration(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("boot-7f9c", "hal://cam/0", 100))

	v, err := s.Object(context.Background(), "cam-a")
	if err != nil {
		t.Fatalf("Object: %v", err)
	}
	if v.Object != "cam-a" || v.Generation != "boot-7f9c" || v.Address != "hal://cam/0" {
		t.Fatalf("view = %+v, want cam-a @ boot-7f9c @ hal://cam/0", v)
	}
	if !v.Available {
		t.Fatalf("cam-a should be available after a fresh observation")
	}
	if got, ok := s.CurrentGeneration(context.Background(), "cam-a"); !ok || got != "boot-7f9c" {
		t.Fatalf("CurrentGeneration = %q, %v; want boot-7f9c, true", got, ok)
	}
	ep, err := s.Resolve(context.Background(), "cam-a")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if ep.Address != "hal://cam/0" || ep.Generation != "boot-7f9c" {
		t.Fatalf("endpoint = %+v, want route+generation pair", ep)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-7f9c"); err != nil {
		t.Fatalf("Verify(current generation): %v", err)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-dead"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Verify(stale) = %v, want ErrStaleGeneration", err)
	}
	if got := s.List(context.Background()); len(got) != 1 || !got[0].Available {
		t.Fatalf("List = %+v, want exactly the one available object", got)
	}
}

// TestGenerationChangeRebindsRouteAndRejectsStaleDispatch pins the B3
// mechanic's load-bearing case: the object is re-observed at a NEW generation
// on a byte-identical address (a reboot that reused the same socket). A
// dispatch planned against the old generation must be refused even though the
// address string never changed — a returned address does not prove the same
// physical object returned.
func TestGenerationChangeRebindsRouteAndRejectsStaleDispatch(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("boot-1", "hal://cam/0", 100))

	// The camera process restarts and comes back on the SAME socket.
	apply(t, s, camObs("boot-2", "hal://cam/0", 200))

	v, _ := s.Object(context.Background(), "cam-a")
	if v.Generation != "boot-2" {
		t.Fatalf("generation = %q, want boot-2", v.Generation)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-1"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Verify(pre-reboot generation) = %v, want ErrStaleGeneration", err)
	}
	if ep, err := s.Verify(context.Background(), "cam-a", "boot-2"); err != nil || ep.Address != "hal://cam/0" {
		t.Fatalf("Verify(new generation) = %+v, %v; want the current route", ep, err)
	}
}

// TestAtomicCapabilityReplacementDropsUnlistedCapabilities pins the B2
// mechanic: a newer observation replaces the WHOLE capability set in one step,
// so capabilities that leave the set stop being offered immediately (absence
// = unsupported) with no stale row behind them.
func TestAtomicCapabilityReplacementDropsUnlistedCapabilities(t *testing.T) {
	s := memStore(t)
	apply(t, s, Observation{
		Object:       "node-x",
		Generation:   "n1",
		Address:      "cell://node-x",
		ObservedAtMS: 100,
		Capabilities: []Capability{
			AvailableCap("cam", "cam-stream"),
			AvailableCap("disp", "display-output"),
			AvailableCap("comp", "edge-compute-on-node"),
		},
	})
	if got := offerTypes(t, s, Query{}); len(got["node-x"]) != 3 {
		t.Fatalf("initial offers = %v, want 3 capabilities", got["node-x"])
	}
	// Same generation, one observation later: the display output is gone.
	apply(t, s, Observation{
		Object:       "node-x",
		Generation:   "n1",
		Address:      "cell://node-x",
		ObservedAtMS: 200,
		Capabilities: []Capability{
			AvailableCap("cam", "cam-stream"),
			AvailableCap("comp", "edge-compute-on-node"),
		},
	})
	got := offerTypes(t, s, Query{})
	if len(got["node-x"]) != 2 {
		t.Fatalf("offers after replace = %v, want exactly {cam-stream, edge-compute-on-node}", got["node-x"])
	}
	for _, typ := range got["node-x"] {
		if typ == "display-output" {
			t.Fatalf("display-output still offered after replacement removed it")
		}
	}
	if o := s.Offers(context.Background(), Query{Types: []string{"display-output"}}); len(o) != 0 {
		t.Fatalf("display-output offer survived replacement: %+v", o)
	}
}

// TestEmptyWithdrawalRetainsIdentityLosesAvailabilityImmediately pins the B2
// empty-withdrawal mechanic: applying an observation with an empty capability
// set removes availability at once — placement reads drop the object with no
// TTL and no stale availability — while the identity row (and its last
// generation) is retained.
func TestEmptyWithdrawalRetainsIdentityLosesAvailabilityImmediately(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("boot-1", "hal://cam/0", 100))
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 {
		t.Fatalf("offer before withdrawal = %d, want 1", len(o))
	}
	// Empty capability set = withdrawal. The camera is gone from the fleet.
	apply(t, s, Observation{Object: "cam-a", Generation: "boot-2", ObservedAtMS: 200})

	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("withdrawal did not reach placement immediately: %+v", o)
	}
	v, err := s.Object(context.Background(), "cam-a")
	if err != nil {
		t.Fatalf("offline identity lost: %v", err)
	}
	if v.Available || len(v.Caps) != 0 {
		t.Fatalf("view = %+v, want offline with an empty capability set", v)
	}
	if v.Generation != "boot-2" {
		t.Fatalf("generation = %q, want retained boot-2", v.Generation)
	}
	if _, err := s.Resolve(context.Background(), "cam-a"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Resolve(after withdrawal) = %v, want ErrUnavailable", err)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-2"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Verify(current gen, offline) = %v, want ErrUnavailable", err)
	}
	if got := s.List(context.Background()); len(got) != 1 || got[0].Available {
		t.Fatalf("List = %+v, want the offline object still listed", got)
	}
}

// TestStaleObservationCannotRearmAvailabilityAndRejoinNeedsFreshObservation
// pins the second half of B2: after a withdrawal, an observation older than
// the object's current state can neither rewrite it nor re-arm availability.
// A rejoin is admitted only as a FRESH observation (later observed time), and
// a fresh observation with a new generation restores availability.
func TestStaleObservationCannotRearmAvailabilityAndRejoinNeedsFreshObservation(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("boot-1", "hal://cam/0", 100))
	apply(t, s, Observation{Object: "cam-a", Generation: "boot-2", ObservedAtMS: 200}) // withdrawal

	// A late rejoin attempt (same generation, same address, older clock) arrives
	// after the withdrawal: it must not re-arm availability.
	late := camObs("boot-2", "hal://cam/0", 150)
	if err := s.Apply(context.Background(), late); !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("late rejoin = %v, want ErrStaleObservation", err)
	}
	// Replaying the pre-withdrawal observation is stale too.
	if err := s.Apply(context.Background(), camObs("boot-1", "hal://cam/0", 100)); !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("replayed pre-withdrawal observation = %v, want ErrStaleObservation", err)
	}
	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("stale observation re-armed availability: %+v", o)
	}
	// A FRESH observation (newer time, new generation, same address) rejoins.
	apply(t, s, camObs("boot-3", "hal://cam/0", 201))
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 {
		t.Fatalf("fresh rejoin did not restore availability: %+v", o)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-3"); err != nil {
		t.Fatalf("Verify(new generation after rejoin): %v", err)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "boot-2"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Verify(withdrawn generation) = %v, want ErrStaleGeneration", err)
	}
}

// TestUnavailableUnknownQuarantinedAreNeverOfferedButRetained pins the
// availability vocabulary: descriptors marked unavailable/unknown/quarantined
// stay in the object's set (identity and state retained) but are never
// offered for placement; flipping a descriptor back to available restores the
// offer atomically.
func TestUnavailableUnknownQuarantinedAreNeverOfferedButRetained(t *testing.T) {
	s := memStore(t)
	apply(t, s, Observation{
		Object:       "node-x",
		Generation:   "n1",
		Address:      "cell://node-x",
		ObservedAtMS: 100,
		Capabilities: []Capability{
			AvailableCap("cam", "cam-stream"),
			{ID: "rec", Type: "cam-stream-persist", Availability: AvailabilityQuarantined},
			{ID: "sens", Type: "mic-stream", Availability: AvailabilityUnknown},
			{ID: "maint", Type: "display-output", Availability: AvailabilityUnavailable},
		},
	})
	o := s.Offers(context.Background(), Query{})
	if len(o) != 1 || len(o[0].Caps) != 1 || o[0].Caps[0].ID != "cam" {
		t.Fatalf("offers = %+v, want only the Available cam descriptor offered", o)
	}
	// Quarantine the camera too: nothing offered, everything retained.
	apply(t, s, Observation{
		Object:       "node-x",
		Generation:   "n1",
		Address:      "cell://node-x",
		ObservedAtMS: 200,
		Capabilities: []Capability{
			{ID: "cam", Type: "cam-stream", Availability: AvailabilityQuarantined},
			{ID: "rec", Type: "cam-stream-persist", Availability: AvailabilityQuarantined},
		},
	})
	if o := s.Offers(context.Background(), Query{}); len(o) != 0 {
		t.Fatalf("quarantined object still offered: %+v", o)
	}
	v, _ := s.Object(context.Background(), "node-x")
	if len(v.Caps) != 2 || v.Caps[0].Availability != AvailabilityQuarantined {
		t.Fatalf("view = %+v, want the quarantined descriptors retained", v)
	}
	// A fresh observation marks the camera available again.
	apply(t, s, Observation{
		Object:       "node-x",
		Generation:   "n1",
		Address:      "cell://node-x",
		ObservedAtMS: 300,
		Capabilities: []Capability{AvailableCap("cam", "cam-stream")},
	})
	if o := s.Offers(context.Background(), Query{}); len(o) != 1 || len(o[0].Caps) != 1 {
		t.Fatalf("offer after recovery = %+v, want the camera back", o)
	}
}

// TestOffersFilterByTypeAndSortDeterministically pins deterministic read
// ordering and type filtering for placement.
func TestOffersFilterByTypeAndSortDeterministically(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("b1", "hal://cam/0", 100))
	apply(t, s, Observation{
		Object: "cam-b", Generation: "b1", Address: "hal://cam/1", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("cam", "cam-stream")},
	})
	apply(t, s, Observation{
		Object: "mic-a", Generation: "m1", Address: "hal://mic/0", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("mic", "mic-stream")},
	})
	cams := s.Offers(context.Background(), Query{Types: []string{"cam-stream"}})
	if len(cams) != 2 || cams[0].Object != "cam-a" || cams[1].Object != "cam-b" {
		t.Fatalf("cam offers = %+v, want cam-a then cam-b", cams)
	}
	for _, o := range cams {
		if len(o.Caps) != 1 || o.Caps[0].Type != "cam-stream" {
			t.Fatalf("offer %s caps = %+v, want its available cam-stream capability", o.Object, o.Caps)
		}
	}
	all := s.Offers(context.Background(), Query{})
	if len(all) != 3 {
		t.Fatalf("all offers = %d, want 3", len(all))
	}
	if o := s.Offers(context.Background(), Query{Types: []string{"mic-stream"}}); len(o) != 1 || o[0].Object != "mic-a" {
		t.Fatalf("mic offers = %+v, want mic-a only", o)
	}
	if o := s.Offers(context.Background(), Query{Types: []string{"display-output"}}); len(o) != 0 {
		t.Fatalf("display offers = %+v, want none", o)
	}
}

// TestVerifyDistinguishesUnknownOfflineStale pins the dispatch classifications
// a send boundary must fail closed on: never-observed identity, known-but-
// offline object, and stale generation are three different refusals.
func TestVerifyDistinguishesUnknownOfflineStale(t *testing.T) {
	s := memStore(t)
	if _, err := s.Verify(context.Background(), "never-seen", "g1"); !errors.Is(err, ErrUnknownObject) {
		t.Fatalf("Verify(unknown) = %v, want ErrUnknownObject", err)
	}
	apply(t, s, camObs("g1", "hal://cam/0", 100))
	apply(t, s, Observation{Object: "cam-a", Generation: "g2", ObservedAtMS: 200})
	if _, err := s.Verify(context.Background(), "cam-a", "g2"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Verify(offline, current gen) = %v, want ErrUnavailable", err)
	}
	if _, err := s.Verify(context.Background(), "cam-a", "g1"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Verify(offline, stale gen) = %v, want ErrStaleGeneration (stale wins)", err)
	}
}

// TestApplyRejectsInvalidObservations pins validation: structurally broken
// observations are refused before they can touch state, including when they
// name an object that already has valid state.
func TestApplyRejectsInvalidObservations(t *testing.T) {
	s := memStore(t)
	apply(t, s, camObs("g1", "hal://cam/0", 100))
	cases := []Observation{
		{Object: "", Generation: "g", Address: "a", ObservedAtMS: 1, Capabilities: []Capability{AvailableCap("c", "cam-stream")}},
		{Object: "cam-a", Generation: "", Address: "a", ObservedAtMS: 1, Capabilities: []Capability{AvailableCap("c", "cam-stream")}},
		{Object: "cam-a", Generation: "g", Address: "a", ObservedAtMS: 0, Capabilities: []Capability{AvailableCap("c", "cam-stream")}},
		{Object: "cam-a", Generation: "g", Address: "a", ObservedAtMS: -5, Capabilities: []Capability{AvailableCap("c", "cam-stream")}},
		{Object: "cam-a", Generation: "g", Address: "", ObservedAtMS: 1, Capabilities: []Capability{AvailableCap("c", "cam-stream")}}, // caps without a route
		{Object: "cam-a", Generation: "g", Address: "a", ObservedAtMS: 1, Capabilities: []Capability{{ID: "", Type: "cam-stream"}}},
		{Object: "cam-a", Generation: "g", Address: "a", ObservedAtMS: 1, Capabilities: []Capability{{ID: "c", Type: ""}}},
		{Object: "cam-a", Generation: "g", Address: "a", ObservedAtMS: 1, Capabilities: []Capability{AvailableCap("c", "cam-stream"), AvailableCap("c", "mic-stream")}},
	}
	for i, obs := range cases {
		if err := s.Apply(context.Background(), obs); !errors.Is(err, ErrInvalidObservation) {
			t.Fatalf("case %d: Apply = %v, want ErrInvalidObservation", i, err)
		}
	}
	v, _ := s.Object(context.Background(), "cam-a")
	if v.Generation != "g1" || !v.Available {
		t.Fatalf("valid state corrupted by refused observations: %+v", v)
	}
}

// TestPersistenceRoundTrip pins restart behaviour: an Open on the same
// directory reconstructs identical discovery state, and a withdrawal made by
// one process instance is still effective (identity retained, availability
// gone) after another instance opens the same directory.
func TestPersistenceRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s1, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	apply(t, s1, camObs("boot-1", "hal://cam/0", 100))
	apply(t, s1, Observation{
		Object: "mic-a", Generation: "m1", Address: "hal://mic/0", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("mic", "mic-stream")},
	})
	before := s1.List(context.Background())

	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	after := s2.List(context.Background())
	if len(before) != len(after) {
		t.Fatalf("reopen changed object count: %d -> %d", len(before), len(after))
	}
	for i := range before {
		if before[i].Object != after[i].Object || before[i].Generation != after[i].Generation ||
			before[i].Address != after[i].Address || before[i].Available != after[i].Available ||
			len(before[i].Caps) != len(after[i].Caps) {
			t.Fatalf("reopen mismatch at %d:\n before %+v\n after  %+v", i, before[i], after[i])
		}
	}
	// Withdraw the camera through the reopened store; a third open must see the
	// withdrawal effective and the identity retained.
	apply(t, s2, Observation{Object: "cam-a", Generation: "boot-2", ObservedAtMS: 200})
	s3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	v, err := s3.Object(context.Background(), "cam-a")
	if err != nil {
		t.Fatalf("identity lost across restart: %v", err)
	}
	if v.Available || v.Generation != "boot-2" {
		t.Fatalf("view after restart = %+v, want offline at boot-2", v)
	}
	if o := s3.Offers(context.Background(), Query{Types: []string{"cam-stream"}}); len(o) != 0 {
		t.Fatalf("withdrawn camera offered after restart: %+v", o)
	}
}

// TestConcurrentApplyAndReadsSeeWholeSets pins atomicity under concurrency:
// two writers racing full-set replacements of one object, while readers and
// dispatch checks run. A reader may see set A or set B but never a torn mix.
// Run under -race.
func TestConcurrentApplyAndReadsSeeWholeSets(t *testing.T) {
	s := memStore(t)
	apply(t, s, Observation{
		Object: "node-x", Generation: "g1", Address: "cell://node-x", ObservedAtMS: 100,
		Capabilities: []Capability{AvailableCap("a", "cam-stream"), AvailableCap("b", "display-output")},
	})
	setA := Observation{
		Object: "node-x", Generation: "g1", Address: "cell://node-x",
		Capabilities: []Capability{AvailableCap("a", "cam-stream"), AvailableCap("b", "display-output")},
	}
	setB := Observation{
		Object: "node-x", Generation: "g1", Address: "cell://node-x",
		Capabilities: []Capability{AvailableCap("a", "cam-stream"), AvailableCap("c", "edge-compute-on-node")},
	}
	var seq atomic.Int64
	seq.Store(1000)
	next := func() int64 { return seq.Add(1) }
	// Writers allocate their observed time and apply under one mutex so applies
	// land in observed-time order (a monotone observer clock cannot reorder);
	// readers run concurrently throughout, which is the access pattern under
	// -race.
	var writerMu sync.Mutex
	var writerWG, readerWG sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan error, 64)
	for w := 0; w < 2; w++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			for i := 0; i < 80; i++ {
				obs := setA
				if w%2 == 1 {
					obs = setB
				}
				writerMu.Lock()
				obs.ObservedAtMS = next()
				err := s.Apply(context.Background(), obs)
				writerMu.Unlock()
				if err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				v, err := s.Object(context.Background(), "node-x")
				if err != nil {
					errs <- err
					return
				}
				ids := map[string]bool{}
				for _, c := range v.Caps {
					ids[c.ID] = true
				}
				if !((ids["a"] && ids["b"] && !ids["c"]) || (ids["a"] && ids["c"] && !ids["b"])) {
					errs <- errors.New("reader observed a torn capability set")
					return
				}
				// The placement read must be just as torn-free: exactly one
				// offer carrying a whole set {a,b} or {a,c}.
				offers := s.Offers(context.Background(), Query{})
				if len(offers) != 1 || len(offers[0].Caps) != 2 {
					errs <- errors.New("placement reader observed a partial offer")
					return
				}
				oid := map[string]bool{}
				for _, c := range offers[0].Caps {
					oid[c.ID] = true
				}
				if !(oid["a"] && (oid["b"] || oid["c"])) {
					errs <- errors.New("placement reader observed a torn capability set")
					return
				}
				if _, err := s.Verify(context.Background(), "node-x", "g1"); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	writerWG.Wait()
	close(stop)
	readerWG.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Final state is one whole set, never both b and c.
	v, _ := s.Object(context.Background(), "node-x")
	seen := map[string]bool{}
	for _, c := range v.Caps {
		seen[c.ID] = true
	}
	if seen["b"] && seen["c"] {
		t.Fatalf("final set is torn: %+v", v.Caps)
	}
}
