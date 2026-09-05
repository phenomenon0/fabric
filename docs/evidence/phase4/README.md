# Phase 4 — Make compute allocation truthful and safe (evidence)

Date: work-packet wave at repo `github.com/phenomenon0/fabric` HEAD `a8a81dc`
("test(phase2): repair e2e fallback coverage + wave-2 review findings").
Owner scope: `resourcebroker/`, `adapters/llamaswap/`, `adapters/resourcebroker/`
and this evidence directory. No git commit/push; no live devices touched.

## Gap table — grand-plan §5 Phase 4 bullets vs repository state

| Phase 4 requirement | Status | file:func | Note |
|---|---|---|---|
| Observe → reserve/evict → re-observe → grant as one serialized host-resource lifecycle | EXISTS + NEW serialization | `resourcebroker/broker.go:AcquireWithEviction/AcquireAfterReconcile/acquireWithLifecycle`; `gate.go` | Lifecycle (observe, evict, re-observe, grant) already atomic under one lock. NEW: the lock is now a fair FIFO gate (`gate.go:gate.lock/unlock`) so arrival order is deterministic and waiters can leave. |
| Evict only observed idle, unpinned, unleased models | EXISTS | `broker.go:nextEvictableLocked`, `Evictable`, `modelPinned` | Existing; re-tested. |
| Uncertain memory charged until reconciliation proves it free | EXISTS + NEW test | `broker.go:markUncertainLocked/reconcileResidentSet`; `lifecycle_test.go:TestFailedObservationChargesUncertaintyUntilProvenFree` | Failed observation keeps last accounting and gates grants; a successful reconcile clears; reconcile computes a proposed total atomically and rejects over-capacity. |
| Reconcile before advertising readiness after restart/disconnect | PARTIAL → NEW | `adapters/llamaswap/llamaswap.go:Register/refreshLocked`; new test `llamaswap_phase4_test.go:TestBrokerReconcileFailureDropsAdvertisedResidency` | Refresh already reconciled before `loaded=true` claims. NEW: when the broker *refuses* a reconcile (observed set cannot fit the configured device), the adapter now drops every `loaded=true` claim immediately (previously kept the stale claim) and republishes cold. Probe-failure give-up behaviour unchanged. |
| Multi-backend merged occupancy OR explicit rejection of unsupported sharing | EXISTS (reject) | `broker.go:BindResidentAuthority` (+`ErrAuthorityConflict`); `adapters/llamaswap/llamaswap.go:newAdapter`; new test `locality_test.go:TestResidentAuthorityBindingIsPerDeviceAndFailClosed` | Sharing is explicitly rejected: one device binds one backend authority; a second, different authority fails closed at bind. Same authority (multiple readers of one backend) shares serialization. Merged cross-backend occupancy is deliberately NOT implemented (see Limitations). |
| One backend's observation must not erase another's reservations | EXISTS | `broker.go:reconcileResidentSet` keeps pending + pinned charges; authority gate at bind; lifecycle holds one host gate across observation and grant | Addressed by rejection + serialized authority. |
| Queue fairness | NEW | `gate.go` (FIFO handoff, cancellation unlink), `broker.go:Waiters` | `queue_test.go:TestAdmissionsQueueFairlyBehindTheHostGate`, `TestGateHandsOffInArrivalOrderUnderContention`. |
| Bounded waiting diagnostics | NEW | `gate.go:WaitError`, `gate.go:Waiter`, `broker.go:Waiters` | Waiter carries kind/device/model/id, queue position, queue time and the caller's bound; leaving a queue returns a `*WaitError` with position + waited time wrapping `ctx.Err`. `queue_test.go:TestBoundedWaitLeavesTheQueueWithPositionDiagnostics`, `TestPreExpiredBoundNeverQueuesNorObserves`. |
| Verify per-model unload compatibility before real replacement | PARTIAL → NEW | `broker.go:verifyEviction`, `ErrUnloadIneffective`, `ErrEvictionScope`, `ErrEvictionDisabled`; adapter maps retryability in `llamaswap.go:admissionRetryable` | Every unload is now re-observed before the replacement grant and must prove scope: target gone AND no pinned (active-work) model lost. A no-op unload fails closed (`ErrUnloadIneffective`, per-request); collateral loss of active work records a device fault and disables eviction-driven replacement (`ErrEvictionScope`/`ErrEvictionDisabled`), which the adapter marks non-retryable. Tests: `lifecycle_test.go:TestScopeCleanEvictionVerifiesPerModelUnload`, `TestIneffectiveUnloadFailsClosedAndRecoversWhenItTakesEffect`, `TestScopeViolatingUnloadFaultsAndDisablesReplacement`, `TestConcurrentLifecycleEvictionsSerializeObservationAndGrant`; `llamaswap_phase4_test.go:TestAdapterIneffectiveUnloadRefusesGrantAndGeneration`, `TestAdapterScopeViolatingUnloadIsRefusedAndFaultsTheDevice`, `TestAdmissionErrorClassification`. |
| No active eviction / no oversubscription / eventual progress | EXISTS + NEW tests | `lifecycle_test.go:TestConcurrentColdLoadsNeverOversubscribe`, `TestScopeCleanEviction…`, `TestIneffective…` | Concurrency tests assert used ≤ capacity, only idle unleased unpinned models evicted, no grant after failed/collateral unload, and progress once capacity frees (OOM/reconcile). |
| Backend timeout / restart / conflicting authorities / unknown model / missing size (test coverage) | EXISTS + NEW | broker & llamaswap suites | Existing tests covered unknown-model, missing-size, wedged backend, restart-reconcile, authority conflict. NEW: lifecycle backend timeout fail-closed (`TestLifecycleBackendTimeoutFailsClosed`), fresh-broker reconcile-before-grant (`TestFreshBrokerGrantsOnlyAfterReconciliation`). |
| Node-local inference accounted alongside other compute consumers; bound I/O sessions | EXISTS + NEW tests | `locality_test.go:TestNodeLocalAndRemoteConsumersShareOneChargeAndBlockEviction`, `TestDeviceLedgersDoNotSpillAcrossDevices`, `TestResidencyDoesNotTravelBetweenDevices` | Broker charges each resident model once across every consumer lease (node-local inference session and remote `llm.generate` share one charge); pinned leases block idle replacement and survive reconcile as charged non-resident (reloaded, never stale-adopted); sessions are bound by lease TTL/pins. Device ledgers never spill: capacity/residency is per node. |
| Job requiring the sensor's node cannot move to remote capacity | Verified: NOT at broker layer | `sched/place.go:rank/score/CapOf` (read-only) | Enforced by the scheduler, not the broker: `CapOf` hard-filters capability instances by task attributes and per-node headroom/quota (`res.Fits(nodeFree,…)`, `underQuota`). `Scope` and `localFrac` locality terms are preferences (+20/+30) only — there is no hard "must run on node N" pin yet. Required-other-package change below. |

## What was implemented (all inside owned packages)

1. **`resourcebroker/gate.go` (NEW)** — a fair FIFO gate replacing the raw
   serialization mutex: strict arrival-order handoff, waiters may leave on
   context end, and the queue is observable (`Waiters`, `WaitError`,
   `Waiter`). Every public broker op now queues FIFO; lifecycle acquisitions
   honour the caller's context bound before any backend work.
2. **`resourcebroker/broker.go`** — swapped `grantMu` for the gate; added
   `Waiters()`; added unload-scope verification (`verifyEviction`,
   `pinnedResidentLocked`) so real replacement only follows a re-observed,
   scope-clean unload; new sentinel errors; `DeviceSnapshot` now reports
   `EvictionFault`/`EvictionVerified`.
3. **`adapters/llamaswap/llamaswap.go`** — a refused broker reconcile now drops
   all `loaded=true` claims and republishes cold (no false-ready); admission
   failures classify permanent eviction faults as non-retryable.
4. Tests (deterministic: orchestrated channels/fixed clocks, temp dirs, no
   wall-clock assertions) in new files listed above.

## Test commands and exit codes

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto go test -count=1 ./resourcebroker/... ./adapters/llamaswap/... ./adapters/resourcebroker/...` | 0 |
| Vet | `GOTOOLCHAIN=auto go vet ./resourcebroker/ ./adapters/llamaswap/ ./adapters/resourcebroker/` | 0 |
| Race (scoped, new tests incl.) | `GOTOOLCHAIN=auto go test -race -count=1 ./resourcebroker/ ./adapters/llamaswap/ ./adapters/resourcebroker/` | 0 (≈4 s wall; full race feasible, no need to skip) |
| Format | `gofmt -l resourcebroker/ adapters/llamaswap/ adapters/resourcebroker/` | clean |

Raw outputs: `phase4-tests.stdout`, `phase4-vet.stdout`, `phase4-race.stdout`
in this directory. `./...` was intentionally not run (concurrent agents edit
other packages). `GOTMPDIR=/home/omen/finalwave-tmp` used.

## Files changed / added

- `resourcebroker/gate.go` (new), `resourcebroker/broker.go` (modified)
- `resourcebroker/queue_test.go`, `resourcebroker/lifecycle_test.go`,
  `resourcebroker/locality_test.go` (new)
- `adapters/llamaswap/llamaswap.go` (modified),
  `adapters/llamaswap/llamaswap_phase4_test.go` (new)
- `docs/evidence/phase4/README.md` + `*.stdout` logs (this directory)
- `adapters/resourcebroker/` unchanged: its operator surface maps
  `broker.Snapshot`; new broker diagnostics are not reachable through the
  existing proto (see required changes).

## Required changes outside owned packages

1. **Hard source-node pin for journey-7A jobs** in `sched/place.go` (and task
   submission): today a "must run on the sensor's node" job is only a
   `Scope`/locality *preference* (+20/+30) and can still be placed on remote
   capacity. Add a task-level required-node constraint enforced in `rank`
   before candidate scoring (mirrors the existing attr/headroom filters).
   `worker/` and `fabric.go:TaskSpec` need the field carried through.
2. **`proto/fabric/v0` (host.resource)**: expose queue diagnostics and device
   eviction-fault state to operators — e.g. `ResourceOperation` waiters op and
   `ResourceDeviceSnapshot` fault fields — plus `adapters/resourcebroker`
   mapping. Currently operators can only infer these from admission errors.
3. Optional: worker-startup drift tests / advert changes if a node should stop
   advertising `loaded` when its device ledger is faulted (policy choice).

## Limitations

- Merged multi-backend occupancy is not implemented; unsupported sharing is
  rejected at bind. Two genuinely disjoint backends cannot yet share one
  broker device.
- Eviction-fault is process-lifetime (cleared by restart); there is no
  operator reset API. An ineffective (2xx but still resident) unload is
  treated as per-request failure, not a permanent fault, to tolerate async
  unloads.
- Collateral detection keys on *pinned* (active) models at re-observation;
  a backend restart during an eviction also faults the device (fail closed).
- Queue diagnostics are broker-local; not yet surfaced on `host.resource`.
- Existing 2 s probe / 30 s unload timeouts are package constants; live
  backend verification remains in the live window.
