package halgw

// Registry binding (grand-plan §5 Phase 5 "Bind stable object IDs to current
// routes and observed boot/source generations"; registry/doc.go B1–B3;
// gateway-camera-contract.md "A socket coming back does not alone prove the
// same physical camera returned").
//
// The adapter's raw /list probe stays exactly what it was — the transport
// observation source, allowed to ask "is the door there" — but it is no longer
// the identity source. Identity, route and generation live in the registry
// projection (registry.Store), which the adapter feeds from a registry.Source
// on the roster ticker. Every effect-capable endpoint therefore resolves
// through the registry:
//
//   - offers/adverts include only endpoints whose registry row is currently
//     Available (a withdrawn object offers nothing even while the raw probe
//     still answers);
//   - the handler refuses every send to an endpoint whose registry row is
//     unknown or unavailable (withdrawn), before any lane or grant logic;
//   - mediation verifies the object's observed generation at send time with
//     the registry's current generation and hands that generation — never the
//     caller-supplied one — to the grant checks (a returned address does not
//     prove the same physical object returned).
//
// The projection is fed by observation only (Store.Sync); the adapter never
// mints identity or generation from an address. When no Roster source is
// configured the adapter keeps its legacy probe-only behaviour, so an
// unbound worker still serves its existing callers.

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/registry"
)

// registryEnabled reports whether the adapter is bound to a registry feed.
// Unbound adapters keep probe-only behaviour (all existing callers).
func (a *adapter) registryEnabled() bool { return a.roster != nil }

// regState carries the last roster-sync outcome so a clock regression or a
// wedged registry feed is visible (logged loudly and readable), never silent.
type regState struct {
	mu            sync.Mutex
	lastSyncErr   error
	lastSyncErrAt time.Time
}

// syncRoster applies one full registry snapshot to the projection. It reports
// whether the *offered set* moved (availability changes that require an advert
// republish) and returns any sync error. A failed snapshot applies nothing; a
// clock regression (ErrStaleObservation) is refused by the projection, logged
// loudly, and never rewrites newer state — the previous roster claim stays in
// force and the error is kept readable.
func (a *adapter) syncRoster(ctx context.Context) (bool, error) {
	if !a.registryEnabled() {
		return false, nil
	}
	before := a.offerDigest()
	applied, err := a.reg.Sync(ctx, a.roster)
	a.regState.mu.Lock()
	a.regState.lastSyncErr = err
	a.regState.lastSyncErrAt = a.now()
	a.regState.mu.Unlock()
	if err != nil {
		regression := errors.Is(err, registry.ErrStaleObservation)
		a.log.Error("fabric/halgw: registry sync refused",
			"err", err, "applied", applied, "clock_regression", regression)
		return false, err
	}
	after := a.offerDigest()
	return !offerDigestsEqual(before, after), nil
}

// offerDigest snapshots which endpoint addresses the projection currently
// offers (available rows only), deterministically: address -> generation.
// It runs once per roster sync/advert rebuild, not per send; per-send gates
// resolve by address in O(1) through the registry index (FNDW7-06).
func (a *adapter) offerDigest() map[string]string {
	out := map[string]string{}
	if a.reg == nil {
		return out
	}
	for _, v := range a.reg.List(context.Background()) {
		if !v.Available || v.Address == "" {
			continue
		}
		out[v.Address] = v.Generation
	}
	return out
}

func offerDigestsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// lastRosterError returns the most recent registry-sync error (nil when the
// last sync was clean or no feed is configured). Tests and operators read it
// to distinguish a wedged/regressed feed from a healthy one.
func (a *adapter) lastRosterError() error {
	a.regState.mu.Lock()
	defer a.regState.mu.Unlock()
	return a.regState.lastSyncErr
}

// filterOffered narrows the raw probe roster to endpoints the registry
// projection currently offers: only rows that are Available count. An
// endpoint the probe sees but the registry has never observed, or whose object
// was withdrawn, is offered nothing — even though the raw probe still answers.
// Without a registry feed the raw roster passes through unchanged.
func (a *adapter) filterOffered(eps []endpoint) []endpoint {
	if !a.registryEnabled() {
		return eps
	}
	digest := a.offerDigest()
	out := make([]endpoint, 0, len(eps))
	for _, e := range eps {
		if _, ok := digest[e.Name]; ok {
			out = append(out, e)
		}
	}
	return out
}

// rowForAddress returns the projection view whose route equals ep, in O(1)
// via the registry's by-address index (FNDW7-06: the per-send gate must not
// scan the whole projection). Available and withdrawn rows both resolve; the
// caller reads Availability to distinguish an offered object from a known but
// withdrawn one, and ok=false means the address is bound to nothing.
func (a *adapter) rowForAddress(ep string) (registry.ObjectView, bool) {
	if a.reg == nil {
		return registry.ObjectView{}, false
	}
	return a.reg.ByAddress(context.Background(), ep)
}

// registryGate refuses a send to an endpoint whose registry row is unknown or
// unavailable (withdrawn). It runs for every lane after the raw-probe roster
// check, so "offer nothing, send nothing" holds even while the raw probe still
// reports the door reachable.
//
// The gate reads the projection only: between the object's withdrawal at the
// registry.Source and the next syncRoster tick the projection still shows the
// object available, so the gate cannot refuse a send planned under that
// pre-withdrawal generation (the per-send gate closes the projection→send
// window, not the source→projection pull latency — FNDW7-03).
func (a *adapter) registryGate(ctx context.Context, ep string) error {
	if !a.registryEnabled() {
		return nil
	}
	v, ok := a.rowForAddress(ep)
	if !ok {
		return &fabric.Error{Code: fabric.ErrLeaseLost.Code, Retryable: false,
			Message: "fabric/halgw: " + ep + " has no registry identity (never observed)",
			Hint:    "a reachable address is not an object; the registry must observe the object before dispatch"}
	}
	if !v.Available {
		return &fabric.Error{Code: fabric.ErrLeaseLost.Code, Retryable: false,
			Message: "fabric/halgw: object " + string(v.Object) + " (" + ep + ") is withdrawn or unavailable",
			Hint:    "the registry shows no available capability; nothing is offered or sent"}
	}
	return nil
}

// registryVerifyClaim is mediation's registry half: immediately before a grant
// check and send, re-verify the claimed object against the projection —
// identity known, available, still bound to the endpoint being dispatched, and
// still holding the caller's observed generation. It returns the projection's
// current generation, which the caller hands to the grant checks instead of
// the caller-supplied value.
func (a *adapter) registryVerifyClaim(ctx context.Context, claim EffectClaim) (string, error) {
	if !a.registryEnabled() {
		return claim.ObservedGeneration, nil
	}
	if claim.EntityID == "" {
		return "", &fabric.Error{Code: fabric.ErrLeaseLost.Code,
			Message: "fabric/halgw: effect names no registry identity; an address is not identity"}
	}
	v, err := a.reg.Object(ctx, registry.ObjectID(claim.EntityID))
	if err != nil {
		return "", &fabric.Error{Code: fabric.ErrLeaseLost.Code,
			Message: "fabric/halgw: effect on unknown object " + claim.EntityID + ": " + err.Error(),
			Hint:    "the registry has never observed this identity"}
	}
	if !v.Available {
		return "", &fabric.Error{Code: fabric.ErrLeaseLost.Code,
			Message: "fabric/halgw: object " + claim.EntityID + " is withdrawn or unavailable",
			Hint:    "no effect may be sent to an object the registry does not offer"}
	}
	if v.Address != claim.Endpoint {
		return "", &fabric.Error{Code: fabric.ErrLeaseLost.Code,
			Message: "fabric/halgw: object " + claim.EntityID + " is served at " + v.Address +
				", not " + claim.Endpoint,
			Hint: "an address no longer binds the object once the route changes; resolve afresh"}
	}
	if claim.ObservedGeneration != "" && claim.ObservedGeneration != v.Generation {
		return "", &fabric.Error{Code: fabric.ErrLeaseLost.Code,
			Message: "fabric/halgw: object " + claim.EntityID + " generation advanced: dispatch planned at " +
				claim.ObservedGeneration + ", object is now " + v.Generation +
				" (a returned address never proves the same physical object)",
			Hint: "re-observe and re-resolve before sending"}
	}
	return v.Generation, nil
}
