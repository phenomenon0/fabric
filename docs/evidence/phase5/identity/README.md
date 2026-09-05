# Phase 5 — authority & discovery: registry/identity side (evidence)

Date: work-packet wave at repo `github.com/phenomenon0/fabric` HEAD `d4e1ac4`
("fix(store): FNDW4-01 rev-1 refusal + FNDW4-02 journal-atomic
cancel-if-unreferenced"). Owner scope: registry/discovery/identity code paths —
this packet added the new additive package `registry/` and this evidence
directory. **No git commit/push; no live registry or fleet endpoint touched;
fakes only.** Raw logs: `identity-tests/vet/race/gofmt .{stdout,exit}` in this
directory. `./...` was intentionally not run: sibling work-packet agents are
editing `fabric.go`, `worker/`, `sched/`, `adapters/halgw/` in the same tree
right now (working tree shows their in-flight changes; none of those paths was
touched by this packet — see "Files changed / added" and "Required changes
outside owned packages").

## Gap table — grand-plan §5 (Phase 1/5 registry & discovery bullets) vs repo state

| Requirement | Status | Where | Note |
|---|---|---|---|
| One authoritative device-identity source; bind routing seeds to it (NF-002; grand-plan §1/§5) | **MISSING in fabric tree** (registry is external) | — | The authoritative object registry lives outside fabric (ipad-lab/fleethub `host/registry`; read-only reference). No fabric Go code consumes registry rows. `docs/fixtures/phase1-fleet.json` is a static seed (read-only fixture). Worker adverts (`worker/worker.go:845-862 Advert`: `worker_id` = `<node>.<boot_id>`, `node`, `boot_id`, `build`, caps, resources) and halgw's roster probe (`adapters/halgw/halgw.go:186-188 onRoster`) are *route-level* discovery, not stable-object identity. |
| Bind stable object IDs to current routes and observed boot/source generations | **MISSING → NEW** | `registry/` (B1) | New identity/route store: `Store.Apply` mints an identity row from the first observation and atomically binds `{route, observed boot/source generation, capability set}` on every later one. Pinned by `TestBindStableIdentityToCurrentRouteAndGeneration`. |
| Atomic capability replacement (whole-set swap in one step) | **PARTIAL (worker adverts) → NEW (registry rows)** | `registry/store.go`; `worker/worker.go:514 RegisterAll` | Worker `RegisterAll` replaces per-*capability-name* sets and refuses the empty advert; it is a compute-capability advertisement plane, not an object registry. The new store replaces the *whole capability set of an object* atomically (absent = unsupported) — `TestAtomicCapabilityReplacementDropsUnlistedCapabilities`. |
| Atomic capability replacement *including empty withdrawal* | **MISSING → NEW** | `registry/store.go` `Apply` | Empty capability set = withdrawal: availability leaves placement reads immediately, identity (row + generation) is retained. `TestEmptyWithdrawalRetainsIdentityLosesAvailabilityImmediately`; end-to-end over sync cycles in `TestConsumerPlacementNeverSeesStaleAvailabilityAfterWithdrawal`. |
| Withdrawal reaches placement immediately; no stale availability | **MISSING → NEW** | `registry/reads.go` `Offers`; `registry/sync.go` `Sync` | Offers is a pure read of current state (no TTL, no tombstone window); a withdrawal is visible to the next placement read. Stale *observations* cannot re-arm availability: an observation older than the object's current state is refused (`ErrStaleObservation`) — `TestStaleObservationCannotRearmAvailabilityAndRejoinNeedsFreshObservation`, `TestSyncRefusesRegistryClockRegression`. |
| Rejoin requires fresh observation | **MISSING → NEW** | `registry/store.go` | Rejoin is admitted only as a later observation (`ObservedAtMS` monotone per object; observer clock supplied by the observation — the store never reads the wall clock); same- or new-generation rejoin must be fresh, never a replay. |
| Recheck generation at dispatch to close discovery races | **PARTIAL (fabric task lanes) → NEW (registry consumers)** | `registry/reads.go` `Verify`; consumer contract test | Fabric's own assign path already keys the worker id `<node>.<boot_id>` and fences leases by epoch (subject-as-identity), and halgw's /call carries `expected_boot_id` (external). The *registry* side had no generation recheck: `Verify(object, generation)` now returns the current endpoint only while the caller's observed generation is current. |
| A returned address does not prove the same physical object returned | **MISSING (documented only) → NEW mechanic + test** | `registry` Endpoint/Verify | `Verify` refuses a dispatch planned against an older generation even when the address bytes are identical to today's route (gateway-camera-contract: "a socket coming back does not alone prove the same physical camera returned"). `TestGenerationChangeRebindsRouteAndRejectsStaleDispatch`, `TestConsumerDispatchProtocolRechecksGeneration`. |
| Offline objects retain identity but lose availability | **MISSING → NEW** | `registry/reads.go` `List`/`Object` | Offline (withdrawn, or all descriptors unavailable/unknown/quarantined) objects stay in `List` with `Available == false` and keep their last generation; placement (`Offers`) and dispatch (`Resolve`/`Verify`) exclude them. `TestUnavailableUnknownQuarantinedAreNeverOfferedButRetained`. |
| "Fleet/discovery must not be a stale configuration file presented as live truth" | **MISSING → NEW** | `registry/sync.go` `Source`/`Sync` | The projection is rebuilt from observer rosters through `Sync` (deterministic order, newest statement per object per snapshot); nothing in `registry/` reads a config file as truth. The registry-route binding *wire* schema stays OPEN (D9) — this package defines mechanics only. |

## Honest finding on registry identity

The fabric tree has **no object registry and never did**: the deployment's
stable entity/generation authority is the external fleethub/ipad-lab registry
(read-only reference for this packet), and the fabric's only "registry"-like
state is the worker-advert KV (`bus.KeyWorkers`, consumed by
`sched/coordinator.go:561`) plus worker/coordinator tables — a compute
capability-discovery plane keyed by route (`<node>.<boot_id>`), not stable
object identity with observed generations. Consistent with the packet brief,
this packet therefore built the **smallest additive fabric-side identity/route
store** (`registry/`) implementing the mechanics the grand plan and drafts
freeze, plus the **fabric-side consumer contract with a fake registry**
(`registry.Source`/`SliceSource` + `Sync` + consumer tests) — and reports
precisely which outside-package changes are still owed (below). No wire schema
was invented (operator decision D9: registry-route binding schema is OPEN);
`Observation`/`Generation`/`Route` are Go-only mechanics over opaque observer
tokens, and the on-disk snapshot (`objects.json`) is this package's private
restart format.

## What was implemented (all inside the new `registry/` package)

1. **`registry/doc.go`** — package contract: B1 route/generation binding, B2
   atomic capability replacement incl. empty withdrawal, B3 dispatch
   generation recheck; D9 schema-discipline note; what is deliberately not here
   (authorization, TTL/freshness policy, placement policy).
2. **`registry/types.go`** — `ObjectID`, availability vocabulary
   (`available|unavailable|unknown|quarantined`, capability-taxonomy-v1 §3;
   zero value is `unavailable` so a forgotten field fails closed),
   `Capability`/`AvailableCap`, whole-state `Observation`, route+generation
   `Endpoint`, placement `Offer`/`Query`, operator `ObjectView`.
3. **`registry/store.go`** — the concurrent `Store` (`Open(dir)`), the single
   mutation path `Apply` with the mechanics rules: mint identity; atomic
   full-set replacement of route/generation/capabilities; `ErrStaleObservation`
   refusal for out-of-order observations (no rewrite, no re-arm); empty set =
   immediate withdrawal. Deterministic: no wall clock, ordering entirely from
   `Observation.ObservedAtMS`. For durable stores the proposed state is
   snapshot-persisted before the in-memory swap (all-or-nothing Apply).
4. **`registry/reads.go`** — `Object`, `List` (offline identities retained),
   `Offers` (placement read; withdrawn/quarantined never offered), `Resolve`
   (current endpoint while available), `Verify` (dispatch-time generation
   recheck), `CurrentGeneration`.
5. **`registry/snapshot.go`** — private restart snapshot: deterministic sorted
   JSON, atomic temp-file + fsync + rename, 4 MiB bound, validated on load.
6. **`registry/sync.go`** — the consumer contract: `Source` (external registry
   full-roster snapshot), `Store.Sync` (deterministic apply, newest statement
   per object per snapshot, stops loudly at a refused/regressed observation),
   and `SliceSource`, the deterministic fake registry (Set/Fail/Snapshot) the
   consumer tests run against. No live endpoint.
7. **`registry/errors.go`** — sentinel classifications for a fail-closed send
   boundary: `ErrUnknownObject` (never seen), `ErrUnavailable` (offline),
   `ErrStaleGeneration` (dispatch recheck), `ErrStaleObservation` (registry
   ordering), `ErrInvalidObservation`, `ErrSnapshotTooLarge`.
8. Tests (18, all deterministic, no wall-clock assertions): `store_test.go`,
   `sync_test.go`, `consumer_test.go` — see test names in each file; every
   guarantee above maps to a named test, including the race/atomicity test
   `TestConcurrentApplyAndReadsSeeWholeSets` (readers of `Object` *and*
   `Offers` never observe a torn capability set while two writers race
   whole-set replacements).

## Test commands and exit codes

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto go test -count=1 ./registry/` | 0 (18 tests) |
| Vet | `GOTOOLCHAIN=auto go vet ./registry/` | 0 |
| Race (scoped, new tests incl.) | `GOTOOLCHAIN=auto go test -race -count=1 ./registry/` | 0 |
| Format | `gofmt -l registry/` | clean |

Raw outputs: `identity-tests.stdout`, `identity-vet.stdout`,
`identity-race.stdout`, `identity-gofmt.stdout` + `.exit` markers in this
directory. `GOTOOLCHAIN=auto` selects the pinned `go1.25.13`;
`GOTMPDIR=/home/omen/finalwave-tmp` used. `./...` intentionally not run
(concurrent agents editing other packages; see head note).

## Files changed / added

- `registry/doc.go`, `registry/types.go`, `registry/errors.go`,
  `registry/store.go`, `registry/reads.go`, `registry/snapshot.go`,
  `registry/sync.go` (new package; no existing file edited anywhere)
- `registry/store_test.go`, `registry/sync_test.go`,
  `registry/consumer_test.go` (new)
- `docs/evidence/phase5/identity/README.md` + `identity-*.stdout`/`.exit`
  (this directory)
- Root `fabric.go` seam: **none required** (see next section) — no existing
  file in any owned or unowned package was modified by this packet.

## Required changes outside owned packages (precise, for the owning packets)

1. **`adapters/halgw` (owned by the gateway packet; read-only here):** bind
   each reachable roster endpoint to a stable registry identity and observed
   generation instead of treating the address as identity — halgw currently
   keys adverts off `onRoster(ep)`/`attrs` (`adapters/halgw/halgw.go:186-301`)
   where `ep` is an address string. Consumer shape this packet provides:
   `registry.Store` projection + `registry.Verify(object, generation)` at the
   send boundary so a re-observed generation on the same address refuses
   stale sends. Wire/schema mapping is OPEN (D9) and stays outside fabric.
2. **`worker/` + `sched/` (owned by the placement packet):** today's advert
   plane already embeds boot identity (`Advert` carries `boot_id`,
   `worker/worker.go:862`) and coordinator ingest is
   `sched/coordinator.go:561`. To close the *dispatch-time* discovery race at
   the fabric layer, carry the advert generation used at placement into the
   assign path and recheck it at the worker send boundary (analogous to
   `registry.Verify`); no change needed for this packet's mechanics.
3. **agentd typed tools (agentd repo, NOT fabric):** verified — the
   per-attempt typed tool factory is `adapters/agentd.ToolFactory`
   (`adapters/agentd/agentd.go:81`) seeding `facade.NewRegistry(tools...)`
   (line ~225/291) from the agentd module's own `core.Tool`/`core.Registry`
   (`facade`). The grand-plan "typed query/command/admin tools through the
   per-attempt tool factory" bullet therefore belongs to the agentd repo /
   the packet owning `adapters/agentd`; **no new file under `adapters/` is
   needed from this packet**. No fabric-side tool-factory file was added.
4. **Fixture/registry feed:** a future packet wiring a live registry must map
   the external registry's rows into `registry.Observation` (fabric-side
   adapter only); `docs/fixtures/` remains read-only.

## Limitations

- Mechanics only, per D9: no registry-route binding wire schema, no
  grant/lease/revocation integration (F10 OPEN), no TTL/freshness *policy* —
  rows change only by observation/withdrawal, unlike worker adverts.
- Generation tokens are opaque and compared by equality; this packet never
  orders generations, only observations (`ObservedAtMS`).
- `Sync` aborts loudly at the first refused observation (partial application
  count returned); no cross-object transaction is claimed.
- Same-generation route *changes* are permitted on a fresh observation; the
  fail-closed half this packet proves is the dispatch recheck (`Verify`),
  since a registry alone cannot distinguish a replaced physical object from a
  rebooting one (documented in `TestGenerationChangeRebindsRouteAndRejectsStaleDispatch`).
- The projection is a single-process store with a restart snapshot; a
  multi-writer/coordinated authority design remains external (F10 OPEN).
- `./...` not run (concurrent sibling agents editing the tree mid-wave);
  scoped package suite, vet and race are green (logs above).
