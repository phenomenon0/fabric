// Package registry is the fabric-side projection of the fleet object
// registry: the component grand-plan §2 rows "Fleet/discovery" ("Stable
// object identity, observed generations, endpoints and current capabilities"
// — and never "a stale configuration file presented as live truth") and
// ownership-nf-002 ("Fleet routing seeds, gateway maps and Fabric's discovery
// projection must bind to registry identities and observations; they cannot
// mint a second physical identity from an address").
//
// This tree has no object registry of its own. The deployment's authoritative
// registry lives outside fabric (the ipad-lab/fleethub registry; read-only
// reference), and today's fabric code routes through worker adverts
// (worker.Advert over the FABRIC_WORKERS KV, consumed by sched's coordinator)
// and through halgw's roster probe — neither of which is a stable-object
// identity store. What this package adds is the *mechanic* the fabric side
// must own regardless of where the registry runs:
//
//   - B1 — bind a stable object ID to its current route and its observed
//     boot/source generation (one atomic statement per observation);
//   - B2 — atomic capability-set replacement, including empty withdrawal:
//     a withdrawal reaches placement reads immediately, no stale availability
//     survives, and an offline object keeps its identity while losing
//     availability;
//   - B3 — generation recheck at dispatch: dispatch is refused when the
//     caller's observed generation is no longer current, because a returned
//     address does not prove the same physical object returned
//     (gateway-camera-contract.md; scoped-grants-v1.md §4 "route reuse does
//     not establish physical continuity").
//
// # Schema discipline (operator decision D9 / F10)
//
// The registry-route binding *wire* schema is OPEN by operator decision
// (docs/phase1-freeze/operator-decisions-2026-09-05.md, D9: "registry-route
// binding schema" deferred to the Phase 5 wave with explicit open items).
// This package therefore defines no wire schema: Observation/Generation/Route
// are Go-only mechanics over opaque tokens supplied by an observer, and the
// on-disk snapshot is this package's private persistence format for restart,
// not a proposal for the binding schema. Vocabulary is reused only where the
// drafts already froze it: capability availability
// `available|unavailable|unknown|quarantined` (capability-taxonomy-v1.md §3),
// "absence of a descriptor means unsupported" (§2.2, §4), and
// `observed_generation` naming the incarnation of the entity a descriptor was
// observed against (§3.3).
//
// # What is deliberately not here
//
// No authorization. A discovery offer is evidence that an operation *can* be
// attempted at a route; it is never a grant (capability != authorization !=
// ownership). No issuer, no grant/lease rows, no revocation distribution
// (F10 OPEN). No TTL or freshness policy: unlike worker adverts, which expire
// on a heartbeat TTL, registry rows change only by observation or withdrawal
// — availability is removed by an explicit withdrawal or a newer observation,
// never by the passage of local time. No placement policy and no scheduler:
// Offers is a read the placement layer may consume.
package registry
