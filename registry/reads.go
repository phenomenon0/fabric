package registry

import (
	"context"
	"sort"
)

// Object returns the current full view of one object. It returns
// ErrUnknownObject when the identity has never been observed.
func (s *Store) Object(ctx context.Context, id ObjectID) (ObjectView, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.rows[id]
	if r == nil {
		return ObjectView{}, ErrUnknownObject
	}
	return s.viewLocked(id, r), nil
}

// List returns every known object — including offline ones. Identity
// persists offline: a withdrawn or otherwise unavailable object still appears
// here with Available == false and its last generation, so operators and
// placement layers can distinguish "known, offline" from "never seen".
// Results are sorted by object ID.
func (s *Store) List(ctx context.Context) []ObjectView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ObjectView, 0, len(s.rows))
	for id, r := range s.rows {
		out = append(out, s.viewLocked(id, r))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Object < out[j].Object })
	return out
}

// Offers returns the placement-visible offers: every object that currently
// has at least one Available capability of one of the queried types (empty
// query = any type). Withdrawn objects and objects whose descriptors are all
// unavailable/unknown/quarantined are absent — a withdrawal or quarantine
// reaches this read immediately, with no TTL and no stale row behind it.
// Results are sorted by object ID; each Offer.Caps is the object's whole
// currently-Available set (not just the queried types), so a placement layer
// can see co-located capabilities (camera + on-node compute) in one read.
func (s *Store) Offers(ctx context.Context, q Query) []Offer {
	want := map[string]bool{}
	for _, t := range q.Types {
		if t != "" {
			want[t] = true
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]ObjectID, 0, len(s.rows))
	for id := range s.rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []Offer
	for _, id := range ids {
		r := s.rows[id]
		if !offersTypeLocked(r, want) {
			continue
		}
		out = append(out, Offer{
			Endpoint: Endpoint{
				Object:       id,
				Address:      r.address,
				Generation:   r.generation,
				ObservedAtMS: r.lastObservedAt,
			},
			Caps: availableCapsLocked(r),
		})
	}
	return out
}

// Resolve returns the object's current dispatch endpoint: the route bound to
// its current observed generation — but only while the object is available.
// An unavailable object has no dispatchable route (ErrUnavailable); an
// identity that was never observed is ErrUnknownObject.
func (s *Store) Resolve(ctx context.Context, id ObjectID) (Endpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.rows[id]
	if r == nil {
		return Endpoint{}, ErrUnknownObject
	}
	if !availableLocked(r) {
		return Endpoint{}, ErrUnavailable
	}
	return endpointLocked(id, r), nil
}

// Verify is the dispatch-time generation recheck (grand-plan §5: "recheck
// generation at dispatch to close discovery races"). A dispatch boundary that
// resolved an endpoint earlier carries its Endpoint.Generation and rechecks
// it here immediately before sending; Verify returns the current endpoint
// only when that generation is still the object's current generation.
//
// A returned address therefore never proves the same physical object
// returned: if the object was observed again at a newer generation — even at
// a byte-identical address — Verify refuses with ErrStaleGeneration, and the
// caller must resolve afresh instead of dispatching on the old plan.
func (s *Store) Verify(ctx context.Context, id ObjectID, generation string) (Endpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.rows[id]
	if r == nil {
		return Endpoint{}, ErrUnknownObject
	}
	if r.generation != generation {
		return Endpoint{}, ErrStaleGeneration
	}
	if !availableLocked(r) {
		return Endpoint{}, ErrUnavailable
	}
	return endpointLocked(id, r), nil
}

// CurrentGeneration returns the object's latest observed generation, and
// whether the identity is known at all. Known-but-offline objects keep their
// generation; only a never-observed identity reports ok == false.
func (s *Store) CurrentGeneration(ctx context.Context, id ObjectID) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.rows[id]
	if r == nil {
		return "", false
	}
	return r.generation, true
}

func (s *Store) viewLocked(id ObjectID, r *row) ObjectView {
	caps := make([]Capability, 0, len(r.caps))
	for _, c := range r.caps {
		caps = append(caps, c)
	}
	sortCaps(caps)
	return ObjectView{
		Object:            id,
		Generation:        r.generation,
		Address:           r.address,
		Caps:              caps,
		Available:         availableLocked(r),
		FirstObservedAtMS: r.firstObservedAt,
		LastObservedAtMS:  r.lastObservedAt,
	}
}

func endpointLocked(id ObjectID, r *row) Endpoint {
	return Endpoint{
		Object:       id,
		Address:      r.address,
		Generation:   r.generation,
		ObservedAtMS: r.lastObservedAt,
	}
}

// offersTypeLocked reports whether r offers an Available capability of one of
// the wanted types. An empty want matches any Available capability.
func offersTypeLocked(r *row, want map[string]bool) bool {
	for _, c := range r.caps {
		if c.Availability != AvailabilityAvailable {
			continue
		}
		if len(want) == 0 || want[c.Type] {
			return true
		}
	}
	return false
}

// availableCapsLocked returns the sorted Available capabilities of r.
// Capabilities marked unavailable/unknown/quarantined are never returned.
func availableCapsLocked(r *row) []Capability {
	out := make([]Capability, 0, len(r.caps))
	for _, c := range r.caps {
		if c.Availability == AvailabilityAvailable {
			out = append(out, c)
		}
	}
	sortCaps(out)
	return out
}

// ByAddress resolves the object currently bound to a route address in O(1)
// (FNDW7-06: dispatch gates must not scan the whole projection per send). The
// index covers every row with a non-empty address — Available and withdrawn
// alike, because offline objects keep their identity and route knowledge — so
// a caller can tell "unknown address" from "known object, currently
// unavailable" and read the row's Availability. ok is false when no row is
// bound to the address (never observed, or the route was cleared).
func (s *Store) ByAddress(ctx context.Context, address string) (ObjectView, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byAddr[address]
	if !ok {
		return ObjectView{}, false
	}
	r := s.rows[id]
	if r == nil {
		return ObjectView{}, false
	}
	return s.viewLocked(id, r), true
}
