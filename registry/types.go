package registry

import (
	"fmt"
	"sort"
)

// ObjectID is a stable fleet object identity — a camera entity, a microphone,
// a display, a node — as minted by the authoritative registry. An ID is never
// derived from an address: the same physical object keeps its ID across
// route changes, and a route that is reused by a different object is still a
// different object (ownership-nf-002: "route or connection continuity is not
// proof of hardware identity").
type ObjectID string

// Availability is the descriptor availability vocabulary frozen in
// capability-taxonomy-v1.md §3: `available | unavailable | unknown |
// quarantined`. Only Available is offered for placement or dispatch.
//
// The zero value is Unavailable on purpose: a capability descriptor is not
// offered unless an observation marks it Available, so a forgotten field
// fails closed instead of silently advertising a resource.
type Availability uint8

const (
	AvailabilityUnavailable Availability = iota
	AvailabilityAvailable
	AvailabilityUnknown
	AvailabilityQuarantined
)

func (a Availability) String() string {
	switch a {
	case AvailabilityAvailable:
		return "available"
	case AvailabilityUnavailable:
		return "unavailable"
	case AvailabilityUnknown:
		return "unknown"
	case AvailabilityQuarantined:
		return "quarantined"
	default:
		return fmt.Sprintf("availability(%d)", a)
	}
}

// Capability is one current capability descriptor on an object. The Type is
// an opaque type token (the drafts' vocabulary, e.g. "cam-stream",
// "mic-stream", "display-output", "edge-compute-on-node"); this package never
// validates the token set because the type taxonomy's schema language is OPEN
// (F01/D9). Absence of a descriptor from the current set means unsupported
// (capability-taxonomy-v1.md §2.2, §4): a capability that is not in the set
// is not offered, and a replaced set takes effect atomically.
type Capability struct {
	ID           string       // capability_id, unique within the object
	Type         string       // capability type token
	Availability Availability // zero value is AvailabilityUnavailable
}

// AvailableCap is the explicit constructor for an available descriptor. Use
// it instead of a bare composite literal so the fail-closed zero value of
// Availability can never be confused with intent.
func AvailableCap(id, typ string) Capability {
	return Capability{ID: id, Type: typ, Availability: AvailabilityAvailable}
}

// Observation is one observer's full current statement about one object at
// one observed time. It is a *whole-state* statement, never a delta: the
// capability list is the complete current set (empty = withdrawal), the
// generation is the observed boot/source generation of the entity, and the
// address is the current route observed for that incarnation.
//
// Mechanics rules (see Store.Apply):
//
//   - a newer observation for an object fully replaces the older one,
//     atomically, including route and generation;
//   - an observation older than the object's current state is refused
//     (ErrStaleObservation): a stale observation must never rewrite newer
//     state or re-arm availability after a withdrawal;
//   - capabilities are never offered without a current route: a non-empty
//     capability set requires a non-empty Address;
//   - ObservedAtMS is the observer's clock, supplied by the observation —
//     this package never reads the wall clock, so behaviour is deterministic.
type Observation struct {
	Object       ObjectID
	Generation   string // observed boot/source generation of the entity
	Address      string // current route observed for this incarnation
	Capabilities []Capability
	ObservedAtMS int64 // observer clock, milliseconds; must be > 0
}

// Endpoint is what a dispatch boundary resolves and then rechecks. It always
// pairs the address with the generation it was observed at: an address alone
// is never returned as proof of identity, and Verify refuses a dispatch whose
// carried generation is no longer current even when the address bytes are
// identical to today's route.
type Endpoint struct {
	Object       ObjectID
	Address      string
	Generation   string
	ObservedAtMS int64
}

// Offer is one placement-visible offer: an object that currently has at least
// one Available capability (optionally matching a Query's types). The
// embedded Endpoint carries the route bound to the current observed
// generation; Caps is the object's whole currently-Available set, sorted by
// capability ID, so a placement layer can see co-located capabilities (camera
// + on-node compute) in one read without a second query.
type Offer struct {
	Endpoint
	Caps []Capability
}

// Query selects which offers a placement read wants. An empty Types list
// matches every Available capability.
type Query struct {
	Types []string
}

// ObjectView is the full current state of one object for inspection: its
// route/generation binding, its complete current capability set (including
// descriptors that are unavailable/unknown/quarantined, which are retained in
// the set but never offered), and whether the object is currently available
// for placement. Offline objects (no Available capability) still appear in
// List with Available == false: identity persists offline, availability does
// not.
type ObjectView struct {
	Object            ObjectID
	Generation        string
	Address           string
	Caps              []Capability // complete current set, sorted by ID
	Available         bool
	FirstObservedAtMS int64
	LastObservedAtMS  int64
}

// availableLocked reports whether r offers at least one Available capability.
func availableLocked(r *row) bool {
	for _, c := range r.caps {
		if c.Availability == AvailabilityAvailable {
			return true
		}
	}
	return false
}

// sortCaps sorts caps by ID, deterministically.
func sortCaps(cs []Capability) {
	sort.Slice(cs, func(i, j int) bool { return cs[i].ID < cs[j].ID })
}
