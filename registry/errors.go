package registry

import (
	"errors"
	"fmt"
)

// Sentinel errors. All of them are *classification* errors for a dispatch
// boundary to fail closed on; none of them is a retry hint, and none implies
// that an effect was attempted.
var (
	// ErrUnknownObject means the identity has never been observed: there is
	// no registry row to bind a route to. This is different from offline —
	// an unknown object was never seen, an offline object is a known
	// identity that currently has no availability.
	ErrUnknownObject = errors.New("fabric/registry: object has never been observed")

	// ErrUnavailable means the object is known but currently has no
	// Available capability: withdrawn, or every descriptor is
	// unavailable/unknown/quarantined. Identity is retained; availability is
	// not. Nothing should be dispatched to an unavailable object.
	ErrUnavailable = errors.New("fabric/registry: object offline: no currently available capability")

	// ErrStaleGeneration means the caller's observed generation is no longer
	// the object's current generation. It is the dispatch-side half of "a
	// returned address does not prove the same physical object returned":
	// the address may be byte-identical to today's route while the entity
	// behind it is a new incarnation. A dispatch boundary must refuse.
	ErrStaleGeneration = errors.New("fabric/registry: observed generation is stale; a returned address does not prove the same physical object")

	// ErrStaleObservation means an incoming observation is older than the
	// object's current state. A stale observation must not rewrite newer
	// state, and must not re-arm availability that a withdrawal removed:
	// rejoin requires a fresh observation.
	ErrStaleObservation = errors.New("fabric/registry: observation is older than the object's current state")

	// ErrInvalidObservation means an observation is structurally invalid
	// (empty object/generation, capabilities without a route, malformed
	// capability entries). The wrapped message names the defect.
	ErrInvalidObservation = errors.New("fabric/registry: invalid observation")

	// ErrSnapshotTooLarge refuses a snapshot file that exceeds the size
	// bound, so a corrupted or attacker-controlled state directory cannot
	// make Open allocate without bound.
	ErrSnapshotTooLarge = errors.New("fabric/registry: snapshot file exceeds the size bound")
)

func invalidObs(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidObservation, fmt.Sprintf(format, args...))
}
