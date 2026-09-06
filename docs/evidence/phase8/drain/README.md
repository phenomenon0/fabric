# Phase 8 — coordinator node drain + operations status (evidence)

Wave-11 packet at repo `github.com/phenomenon0/fabric` HEAD `7bf8cca`.
Ownership: `sched/` (new drain + status files, coordinator wiring) + root
`ops.go` (new seams) + this evidence directory + tests. Read-only:
`store/`, `adapters/*`, `registry/`, `cmd/fabricd/`, `cmd/fabric-worker/`,
`proto/`. No git ops; all checks are deterministic (journal-backed store,
fixed clock, coordinator methods driven directly).

Semantics sources: grand-plan §5 Phase 8 ("Drain must quiesce its consumers
and outputs before releasing the binding set"); the on-node session teardown
from the wave-10 packet (`sched/onnode.go`); deployment-limits
`drain_time_max ≤ 10 min/node`.

## What was implemented

### 1. Coordinator drain (`sched/drain.go`, new)

- `Coordinator.DrainNode(now, node)` — operator request, idempotent: records
  the node's current worker boots, fences placement to the node immediately,
  and completes synchronously only when the node already holds nothing
  (offline-node drain completes without stuck state). A re-request while a
  drain stands returns the existing record (never double-closes).
- Placement fence: `sched/place.go` pass gains a `draining func(node) bool`
  predicate filled from the coordinator; `rank` skips every worker on a
  drained node with the reason "node draining (Phase-8 drain fence)". Drain
  is a fence, not quarantine's preference: a drained node takes no new work
  even when it is the only candidate.
- Bounded completion: `drainStep` (per cycle, after placement) leaves running
  work untouched — no cancel, no acknowledged state dropped. When
  `store.ReservedByNode` no longer attributes any leased/running task to the
  node, it closes every on-node session bound to the node via the existing
  `TeardownOnNodeSession`, which releases each binding lease exactly once
  (already-released leases are skipped by the store authority) and journals
  TEARDOWN rows.
- Durable half of the fence: worker-side drains already write
  `draining=true` rows through `store.UpsertWorker`; `reconcileDrains` (per
  cycle) re-derives the ledger from a node whose live worker rows are ALL
  draining, so a coordinator that restarted mid-drain keeps the node fenced
  and finishes closing its sessions. An operator drain that never reached the
  workers is coordinator memory (like quarantine) and is re-issued after a
  coordinator replacement — `DrainNode` is idempotent (runbook 1).
- Rejoin gate: `drainStep`/`RejoinNode` clear the fence only on a **fresh
  observation** — a non-draining worker whose boot id was not present when
  the drain ran (a restarted process = fresh observations). Same-boot rejoin
  is refused with `ErrDrainNeedsFreshObservation`; a node that drained while
  offline rejoins when any new process appears.
- New on-node sessions are refused on a drained node (`BindOnNodeSession`
  guard in `sched/onnode.go`).

### 2. Phase-8 status rows the coordinator can truthfully report
(`sched/status.go` + root `ops.go`, new)

`Coordinator.Ops(now)` (and `(*Fabric).OpsStatus()` when a coordinator is
attached) returns: node drains (phase/since/done/boots/sessions closed/leases
released), the fence list, stopped-writes from `store.Durability()`, active
on-node sessions from the coordinator's own registry, dependency-wait count
(blocked rows whose reason parses as a dependency park), and occupancy
uncertainty where the broker advertises a free number that disagrees with the
ledger's reservations. Adapter-owned rows (device generations, action
receipts, projection lag, stream/recording sessions) are deliberately absent
— a coordinator that cannot see a fact must not render one. `fabric
DrainNode`/`RejoinNode`/`OpsStatus` are the root operator seams.

### 3. Runbooks (`runbooks.md` in this directory)

Coordinator replacement, gateway ledger loss, artifact loss, expired
credentials, failed upgrade — each with detect / safe action / verify tied to
code that exists, and the forward-recovery rule (restoring an obsolete SQLite
file is not rollback) stated up front.

## Tests (deterministic; `sched/drain_test.go`, package internal)

| Test | Claim pinned |
|---|---|
| `TestDrainWaitsForRunningWorkThenCompletes` | drain during running (model-generation/device-style) work: job not cancelled, drain stays draining while node holds it, completes only after the job reaches terminal; a second drain never double-closes |
| `TestDrainDuringChildWaitIsNonLossy` | parent parked on a delegated child running on the drained node: child not cancelled, parent's wait untouched, drain completes only after the child finishes; child result preserved |
| `TestDrainClosesOnNodeSessionReleasingBindingLeasesExactlyOnce` | drain closes a bounded on-node session on the drained node at completion: 1 session closed, both binding leases released exactly once, session dropped; a second drain step releases nothing more |
| `TestDrainOfflineNodeCompletesImmediately` | drain of a node with no workers/no work completes (drained) without stuck state |
| `TestDrainIsIdempotent` | re-drain returns the existing record, no double closure |
| `TestDrainRejoinRequiresFreshObservation` | same-boot rejoin refused (`ErrDrainNeedsFreshObservation`); a new non-draining boot id rejoins and clears the fence |
| `TestDrainRestartReconcilesFromDurableRows` | durable `draining=true` worker rows fence the node across a coordinator restart (reconcileDrains); fresh worker observation rejoins |
| `TestDrainStatusRowsAreTruthfulUnderLoad` | Ops rows: fenced node list, no false stopped-writes, dependency wait counted, other node untouched by the drain |
| `TestDrainFenceIsConsultedByPlacement` | shared rank refuses the drained node with the draining reason (fence wired where placement decides) |

## Verification (recorded in `drain-*.exit` / `drain-*.stdout`)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... .` → exit 0
  (sched, worker, root all `ok`).
- `GOTOOLCHAIN=auto go vet ./sched/ ./worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -count=1 -race -run 'TestDrain' ./sched/` → exit 0
  (9 drain tests, all pass under race). gofmt clean.

## Required changes elsewhere
- fabricd's HTTP/CLI status route is a `cmd/fabricd` (read-only here) change:
  call `fabric.OpsStatus`/`fabric.DrainNode` when the Fabric is
  coordinator-attached; the seams and their deterministic tests exist now.
- Device generations / action receipts / projection lag / stream-recording
  sessions are adapter-owned rows (halgw/registry owners); add them to the
  gateway status surface, not to a coordinator that cannot see them.
- A coordinator-memory operator drain is re-issued after coordinator
  replacement (idempotent); persisting operator drain intent on the store is a
  store-schema change for a later wave (the worker-side `draining` row is the
  durable half today).

## Limitations
- Drains are node-scoped at the coordinator: bounded completion honors
  existing leases/deadlines, sessions close after the node holds no work, and
  only CONFIRMED resources are released. drain_time_max is the operator's
  caller deadline; the coordinator does not hard-kill past it (non-lossy drain
  is the point).
- Occupancy uncertainty is reported only where a broker advert advertises a
  free number (place.go's conservativeFree input); nodes that publish nothing
  report nothing.
- Camera feeds/streams remain fakes at the coordinator seam (adapter-owned);
  no live device is claimed.
