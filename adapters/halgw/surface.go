package halgw

// Legacy-transition guardrails G1–G4 at the gateway boundary, plus the G5
// mediation surface list.
//
// Sources: docs/phase1-freeze/legacy-transition-tracker.md and
// docs/evidence/phase1-measurements/l4-legacy-quiescence.md. The legacy
// renderer (ipad-lab noderender/SceneServer.m) carries no epoch on the wire
// and never stops output on release/expiry/steal; the ensemble
// (ipad-lab director/ensemble.py) auto-steals on acquire-refusal with no
// staleness probe and clears its host belief even when the release reply is
// lost. None of that code is editable here (ipad-lab is read-only reference),
// so the guardrails are implemented as the mediating-gateway half: pure
// predicates the legacy paths can be routed through, and a quarantine the
// adapter enforces before every surface-affecting send.

import (
	"errors"
	"sync"
	"time"
)

// MinQuarantineWindow is the G3 floor: a quarantined surface is held at least
// this long from the receipt timestamp, configurable upward but never below
// max(measured stop time, 5000 ms) per deployment-limits and errata E4.
const MinQuarantineWindow = 5000 * time.Millisecond

// ---- G1: epoch/generation recheck before renderer-expiry reuse ------------

// RendererLease is the renderer's reported lease view: holder and expiry only.
// The legacy renderer carries no epoch on the wire (SceneServer.m), so a lease
// that merely elapsed is NOT evidence of release.
type RendererLease struct {
	Holder    string
	ExpiresAt time.Time
}

// SurfaceReuse is a G1 decision.
type SurfaceReuse struct {
	Allow  bool
	Reason string
}

// CheckRendererExpiryReuse decides whether a renderer whose lease merely
// elapsed may be treated as reusable, enforced at the mediating gateway and
// never inside the renderer (G1). Scenario (a) of the L4 measurement: at
// +30 001 ms the renderer lazily clears its holder and accepts a stranger's
// push while a fenced epoch-7 authority lease is still current — the renderer
// state carries no epoch, so reuse must recheck the authority's generation
// before admitting anyone.
//
// claimedGrantLive is whether the requesting principal holds a live grant for
// the surface under the current observed generation; observedGeneration is the
// authority's current generation; claimedGeneration is the grant's pinned
// generation.
func CheckRendererExpiryReuse(now time.Time, rl RendererLease, claimedGeneration, observedGeneration string, claimedGrantLive bool) SurfaceReuse {
	if !now.After(rl.ExpiresAt) {
		return SurfaceReuse{Reason: "holder-lease-still-live"}
	}
	if observedGeneration == "" {
		// No generation to recheck against: the mediating gateway cannot prove
		// the surface belongs to the requesting principal's authority. Refuse.
		return SurfaceReuse{Reason: "no-observed-generation"}
	}
	if !claimedGrantLive || claimedGeneration == "" || claimedGeneration != observedGeneration {
		// The stranger's push has no epoch-7 grant: stale-generation reuse is
		// refused even though the renderer expired (CT02/CT12; fixture
		// stale-generation reuse negative).
		return SurfaceReuse{Reason: "stale-generation-reuse-refused"}
	}
	// Renderer expiry plus a current-generation grant satisfies G1's epoch
	// recheck. It is NOT observed-stop evidence: G3 still requires a
	// quarantine admission (observed stopped/released) before a replacement is
	// actually admitted to the surface.
	return SurfaceReuse{Allow: true}
}

// ---- G2: steal only after verified staleness ---------------------------------

// StealProbe is the observation set a steal decision must prove (G2).
type StealProbe struct {
	HolderReachable  bool // the current holder answers probes
	LeaseExpired     bool // the renderer's lease has elapsed
	CurrentGrantLive bool // a current authority grant still fences the surface
}

// StaleForSteal is the G2 predicate for the legacy ensemble path: a lease may
// be stolen only after verified staleness — holder unreachable AND lease
// expired AND no current grant. Any other combination returns false with the
// reason it failed; unverifiable staleness must quarantine, never steal.
// The ensemble itself (ipad-lab director/ensemble.py) is read-only reference;
// this predicate is the boundary implementation its replacement routes
// through, and automatic steal stays disabled during quiescence windows.
func StaleForSteal(p StealProbe) (bool, string) {
	switch {
	case p.HolderReachable:
		return false, "holder-reachable"
	case !p.LeaseExpired:
		return false, "lease-not-expired"
	case p.CurrentGrantLive:
		return false, "current-grant-live"
	default:
		return true, ""
	}
}

// ---- G3: quarantine window + observed-stop admission -------------------------

// surfaceEntry is one quarantined endpoint surface.
type surfaceEntry struct {
	until         time.Time
	reason        string
	quarantinedAt time.Time
}

// surfaceGuard holds the adapter's quarantine state. Admission requires BOTH a
// completed quarantine window (>= max(measured stop, MinQuarantineWindow) from
// the receipt timestamp) AND an independently observed stopped/released report
// whose evidence passes the G4 rules (provenance, method, freshness) —
// renderer expiry alone, a bare bool, a transport ack or an unvalidated source
// never admits a replacement (G3/G4, FNDW6-04).
type surfaceGuard struct {
	mu sync.Mutex

	window   time.Duration // floored to MinQuarantineWindow
	now      func() time.Time
	observed func(endpoint string) (StopEvidence, bool) // independent observation hook; nil = never observed
	entries  map[string]surfaceEntry
}

func newSurfaceGuard(window time.Duration, now func() time.Time,
	observed func(endpoint string) (StopEvidence, bool)) *surfaceGuard {
	if window < MinQuarantineWindow {
		window = MinQuarantineWindow
	}
	if now == nil {
		now = time.Now
	}
	return &surfaceGuard{window: window, now: now, observed: observed, entries: map[string]surfaceEntry{}}
}

// Quarantine marks an endpoint surface quarantined from the receipt timestamp
// at. The window is measured from this receipt (errata E4), not from when the
// stop command arrived at the device.
func (g *surfaceGuard) Quarantine(endpoint, reason string, at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.entries[endpoint] = surfaceEntry{until: at.Add(g.window), reason: reason, quarantinedAt: at}
}

// Quarantined reports whether the endpoint is currently held, and why.
func (g *surfaceGuard) Quarantined(endpoint string, at time.Time) (bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e, ok := g.entries[endpoint]
	if !ok {
		return false, ""
	}
	if at.Before(e.until) {
		return true, e.reason + " (quarantined until " + e.until.Format(time.RFC3339Nano) + ")"
	}
	return true, e.reason + " (window elapsed; admission needs observed stopped/released)"
}

// Admit reports whether a replacement may be admitted to the endpoint surface
// now. Quarantined surfaces need the window AND observed stop evidence that
// passes ValidStopEvidence and is fresh enough (not older than the quarantine
// window, never before the quarantine receipt); an endpoint that was never
// quarantined is freely admitted.
func (g *surfaceGuard) Admit(endpoint string, at time.Time) (bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e, ok := g.entries[endpoint]
	if !ok {
		return true, ""
	}
	if at.Before(e.until) {
		return false, "surface quarantined: " + e.reason +
			" (window " + g.window.String() + " from " + e.quarantinedAt.Format(time.RFC3339Nano) + " not yet elapsed)"
	}
	if g.observed == nil {
		return false, "surface quarantined: " + e.reason +
			" (window elapsed but no observer is installed; unvalidated sources never admit)"
	}
	ev, have := g.observed(endpoint)
	if !have {
		return false, "surface quarantined: " + e.reason +
			" (window elapsed but no observed stopped/released record; renderer expiry alone never admits)"
	}
	if err := ValidStopEvidence(ev, at, g.window); err != nil {
		return false, "surface quarantined: " + e.reason +
			" (observation rejected: " + err.Error() + ")"
	}
	if ev.ObservedAt.Before(e.quarantinedAt) {
		return false, "surface quarantined: " + e.reason +
			" (observation predates the quarantine receipt " + e.quarantinedAt.Format(time.RFC3339Nano) + ")"
	}
	delete(g.entries, endpoint)
	return true, ""
}

// ---- G4: observation evidence rules -------------------------------------------

// Observation-evidence refusal sentinels carry the receipts.json reason codes
// so fixtures stay the executable semantics reference.
var (
	// ErrInvalidObservation is the family sentinel.
	ErrInvalidObservation = errors.New("fabric/halgw: invalid observation evidence")
	// ErrTransportAckObservation is rc-invalid-transport-ack-as-observation
	// (CT26): a delivery ACK never certifies an observed outcome.
	ErrTransportAckObservation = errors.New("fabric/halgw: a transport ACK never certifies observation (transport-ack-claims-observation)")
	// ErrObservationNoProvenance is rc-invalid-observation-without-provenance
	// (F07/CT26): an observed claim requires named observation provenance.
	ErrObservationNoProvenance = errors.New("fabric/halgw: an observed claim requires provenance (observation-without-provenance)")
	// ErrTTLNotStopProfile is G4: the renderer's passive 60 s TTL is never a
	// revocation-stop profile and cannot certify a stop.
	ErrTTLNotStopProfile = errors.New("fabric/halgw: a passive renderer TTL is never a revocation-stop profile")
	// ErrObservationStale is G4: observed-stop evidence whose observation time
	// is absent, in the future, or older than the quarantine window has no
	// standing at admission time.
	ErrObservationStale = errors.New("fabric/halgw: observed-stop evidence is stale or untimed (observation-is-stale)")
)

// ValidateObservation enforces the receipts contract (receipts.json): an
// observed claim needs a named observation provenance, and a transport ACK can
// never be the method of an observed-output claim (CT26, F07). Delivery never
// upgrades itself to observation.
func ValidateObservation(status, method, provenance string) error {
	if status == "observed" && method == "transport_ack" {
		return ErrTransportAckObservation
	}
	if status == "observed" && provenance == "" {
		return ErrObservationNoProvenance
	}
	return nil
}

// StopEvidence is what a quarantined surface needs for G3/G4 admission: an
// independently observed stopped/released report with a named source,
// provenance and observation time. A passive 60 s renderer TTL is never such
// evidence and must never be mapped to a revocation-stop profile (G4).
type StopEvidence struct {
	ObservedStopped bool      // independent observation (e.g. blank/capture-stopped claim)
	Provenance      string    // named observation provenance (F07)
	Method          string    // e.g. "screen-capture-observer", never "transport_ack"
	TTLExpiredOnly  bool      // true when the only evidence is the renderer TTL elapsing
	ObservedAt      time.Time // when the observation was taken (freshness/TTL)
}

// ValidStopEvidence implements the G4 admission rule: real stop/blank/
// revocation + observation is required before reuse, the observation must come
// from a validated method/provenance, must not be older than the quarantine
// window at admission time (TTL within the window) and must not claim the
// future. The 60 s TTL is never a stop profile.
func ValidStopEvidence(ev StopEvidence, now time.Time, window time.Duration) error {
	if ev.TTLExpiredOnly {
		return ErrTTLNotStopProfile
	}
	if err := ValidateObservation("observed", ev.Method, ev.Provenance); err != nil {
		return err
	}
	if !ev.ObservedStopped {
		return ErrInvalidObservation
	}
	if ev.ObservedAt.IsZero() || ev.ObservedAt.After(now) || now.Sub(ev.ObservedAt) > window {
		return ErrObservationStale // stale/future evidence has no standing at admission time
	}
	return nil
}

// ---- G5: the mediated surface list -------------------------------------------

// surfaceAffecting lists every method that mutates renderer surface content or
// ownership — the legacy actuation paths whose sends must pass the checked
// seam (authority + ledger) and the surface guard (G1/G3). Methods outside
// this list can change glass only through an effect send that is still
// mediated by authority + ledger; this list is the narrower set that also
// quarantines on uncertain outcome.
var surfaceAffecting = map[string]bool{
	"scene": true, "scene.prepare": true, "scene.present": true,
	"wallconfig": true, "asset.put": true,
	"lease.acquire": true, "lease.release": true, "lease.renew": true,
	"lease.steal": true,
}

// SurfaceAffected reports whether an effect on the named door is a renderer
// surface mutation subject to quarantine on uncertain outcome.
func SurfaceAffected(method, kind string) bool {
	return kind == "render" && surfaceAffecting[method]
}

// MediationEntry documents one actuation path's checks; G5's mediation list is
// enforced by construction — the only export that reaches the wire for effect
// lanes is the adapter handler, which funnels every non-query send through the
// single dispatch seam (authority → ledger → surface guard → POST).
func MediationEntry(method string) (affectsSurface, needsGrant bool) {
	return surfaceAffecting[method], effectRequiresGrant(method)
}
