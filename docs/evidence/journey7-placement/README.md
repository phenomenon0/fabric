# Journey-7A hard source-node placement pin

Wave-5 packet (integrator-authorized). The placement-pin claims below were
implemented and COMMITTED as `44e941a` (feat(journey7): hard source-node
placement pin + cross-worker migration e2e + FNDW4 repairs), with the
store-side FNDW4 companion in `d4e1ac4` (rev-1 refusal + journal-atomic
cancel-if-unreferenced). The FNDW5 repair packet (this working tree, uncommitted)
updates those commits: reserved-pin-prefix validation, one shared
`worker.RequiredNodeScopePrefix` constant (writer + both parsers), a
wall-clock-free pin e2e, and doc/claim pointers (see "FNDW5 repairs" below).
Ownership of the original packet: `sched/` (place.go + tests), root
`fabric.go`/`types.go` TaskSpec/locality plumbing, `worker/` (assign-time
refusal); read-only then: `cmd/fabricd/`, `store/`, `resourcebroker/`,
`adapters/llamaswap/`, `adapters/agentd/`, `proto/fabric/v0/`.

## Problem

Grand-plan Phase-4 sentence (and the frozen CT14 fixture
`job-invalid-ct14-remote-capacity-locality`, errata E4): a job that must run on
the sensor/source node cannot be moved to a remote provider merely because that
provider has spare capacity. Before this packet `sched/place.go` treated
`Scope` as a +20 preference (`HasPrefix(t.Scope, w.Node)`) and CAS locality as
+30, so a source-local job could still land on remote capacity. Fix = a HARD
required-node pin, distinct from the preference fields, default any-compatible.

## Changes

### root `fabric.go` / `types.go`
- `TaskSpec.RequiredNode string` + `fabric.Node(name string)` TaskOption (docs:
  journey-7A source-host/exact-host hard locality; empty = any-compatible).
- `validateTaskSpec`: required node must be a valid node token
  (`bus.CheckToken`), and `RequiredNode` is mutually exclusive with `Scope`
  (a preference is not a fence; combining them fails closed).
- `submitRaw`: when `RequiredNode != ""` the durable submission scope is
  written as the encoded pin `"required-node:"+node`; otherwise the verbatim
  `Scope` is stored as before (default behaviour for every existing caller
  unchanged). The scope column is the one per-task string that travels to
  placement AND to the worker on the Assign envelope (and is inherited by
  delegated child turns, keeping a pinned job's children on the same node).
- No proto change was required: the pin rides the existing durable `scope`
  column and the existing `Envelope.scope` wire field. `Capability`/capProto
  untouched (the pin is per task, not per capability).

### `sched/place.go`
- `requiredNodeOfScope(scope)` decodes `"required-node:<node>"`.
- `rank()` (shared by placement and Explain): when a task is pinned, every
  worker whose `Node != required` is dropped BEFORE capability/room/quota
  filtering with the reason "job pinned to node X; this worker is on node Y".
  A pinned job therefore has candidates only on the required node: remote
  capacity never substitutes, an offline/stale required node leaves the task
  eligible (it waits, it does not fail or drift), the required node's
  worker/node reservations (`p.reserved`, `p.nodeReserved`) are only ever
  booked on that device, quarantine keeps the pin (a sick required node may be
  used; a sick remote node is never substituted for a pin), and the reaper's
  requeue re-runs the same filter — reconciliation cannot move the job.
- The +20 Scope preference term is untouched for non-pin scopes.

### `worker/worker.go`
- `requiredNodeOfScope(scope)` mirror + assign-time refusal
  (`onAssignInner`, right after the coord-epoch check): a grant whose envelope
  scope declares a required node different from `w.cfg.Node` is refused fail
  closed (`SCHEMA_MISMATCH`, retryable, reason naming both nodes, e.g.
  CT14's wrong-node-execution). Placement never produces such a grant; the
  refusal is the defence against a stale coordinator or a replayed grant.
- Non-pin scopes and the existing validations are unchanged.

## Tests (deterministic; fx harness uses the fake clock; no wall-clock
assertions — the root negative test uses a bounded wait as a deadlock bound)

- `sched/nodepin_test.go`
  - `TestNodePinIgnoresRemoteCapacity`: pinned to A while B advertises 4×
    capacity → placed on A, B never runs and books nothing.
  - `TestNodePinRequiredNodeOfflineWaits`: pin to an absent node with live
    remote capacity → job stays eligible, B books nothing.
  - `TestNodePinStaleRequiredNodeRefused`: required node dead to placement
    (16 s silence) → job waits, B never takes it.
  - `TestNodePinReconcileDoesNotMoveTheJob`: lease reaped (attempt loss) →
    requeued and still waiting on its pin, B untouched.
  - `TestNodePinConcurrentJobsShareTheRequiredDevice`: two pinned jobs book the
    required node's ledger (2 of its 2 units) while remote stays idle.
- `worker/worker_test.go` `TestAssignRefusesAGrantForTheWrongRequiredNode`:
  grant pinned to another node refused (SCHEMA_MISMATCH naming both nodes, no
  reservation); same pin for this node accepted; non-pin scope unchanged.
- Root `nodepin_test.go`:
  - `TestNodePinRidesTheDurableScopeAndIsDistinctFromScope`: `Node("node-a")`
    → row scope `required-node:node-a`; `Scope("node-a/session-7")` stored
    verbatim; `Node`+`Scope` and an invalid node token both fail closed.
  - `TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity`: pinned to
    the present node completes; pinned to an absent node never runs on local
    remote capacity (bounded wait then still eligible/leased to nobody).

## Verification (recorded in `j7-*.exit` / `j7-*.stdout`)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... .` → exit 0.
- `GOTOOLCHAIN=auto go vet ./sched/ ./worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -race` scoped to the new pin/refusal tests →
  exit 0. gofmt clean.

## Required proto/other edits
None. The pin rides the existing durable `scope` column and `Envelope.scope`;
no store, proto, or capability-contract change was needed.

## Limitations
- This pins PLACEMENT and the assign-time refusal; it does not add the
  on-node runtime, camera binding, or generation registry the full journey-7A
  manifest (`locality:{kind, source_binding_id, relationship_generation}`)
  carries. Generation staleness is honoured today only through worker
  liveness and the capability-contract fingerprint (a re-advertised required
  node with a changed contract is refused by the existing
  `taskCapabilityMatches` fence); binding-level relationship generations
  remain future node-job-manifest work.
- The encoding is the string `required-node:<node>` in the durable scope
  column (audit-readable, delegation-inherited). A future structured
  locality/manifest field can supersede it; the parse is confined to
  `sched/place.go` and `worker/worker.go`, both pinned by tests against the
  root encoder.
- Node identity is the worker advert's `Node` field; workers are per-boot, so
  "stale generation" is expressed as liveness/contract staleness, not a
  generation ordinal.

---

## FNDW5 repairs (docs/evidence/phase5-review/findings-wave5-2026-09-05.md)

- **FNDW5-01 (MAJOR) — reserved pin prefix.** `validateTaskSpec` now rejects ANY
  user `Scope` starting with `worker.RequiredNodeScopePrefix` (a preference typo
  must fail closed, never silently become a hard pin; `"required-node:"` with an
  empty/invalid node must never silently demote to an inert non-pin). Only the
  validated `fabric.Node` path produces the prefix, and `fabric.Node("")` is
  rejected (an explicit `nodeSet` marker distinguishes "no pin requested" from
  "pin requested with an empty name"). Tests:
  `TestReservedPinPrefixRejectedInScope` (prefix+node, bare prefix, blank,
  invalid token) and extended `TestNodePinRidesTheDurableScopeAndIsDistinctFromScope`
  (`Node("")` rejected; verbatim unrelated scopes unchanged).
- **FNDW5-02 (MINOR) — one shared prefix constant.** New exported
  `worker.RequiredNodeScopePrefix`; the writer (`fabric.go` submitRaw) and both
  parsers (`sched/place.go`, `worker/worker.go`) and the tests reference it —
  no raw literal remains in production code. Writer==parser symmetry tests:
  `TestRequiredNodeScopeParserIsCanonical` (worker + sched) and the root
  durable-scope assertion (`Node("node-a")` → row scope ==
  `worker.RequiredNodeScopePrefix+"node-a"`).
- **FNDW5-04 (MINOR) — wall-clock second removed.** The root pin e2e no longer
  sleeps or awaits on a 1 s timer: the pinned-to-absent job is submitted first,
  the pinned-to-present job is awaited to completion (the deterministic sync
  point — the coordinator cycles that ran it also saw the remote job), then the
  handler counter (== 1) and the remote row's waiting, unleased state are
  asserted. State asserts are load-bearing; no wall-clock assertion remains.
- **FNDW5-05 (MINOR) — stale claims.** No "0 -> 1" adoption wording exists in
  this packet's files (the store/journal.go comments and the migration-e2e
  README belong to the store/migration agents; not edited here). This README's
  packet-time "at c7c9f52, working tree uncommitted" framing is superseded by
  commits `44e941a` / `d4e1ac4`; the header now attaches the claims to those
  commits.

### Verification (fndw5-*.exit / fndw5-*.stdout)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... .` → exit 0.
- `GOTOOLCHAIN=auto go vet ./sched/ ./worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -race` scoped to the new/changed pin tests → exit 0.
- gofmt clean. Not touched: store/, cmd/fabricd/, adapters/halgw/, registry/enroll.

---

## Advert-generation carry into assign + send-boundary recheck (wave 7)

Follow-on to the phase-5 identity packet's required change #2 ("carry the
advert generation used at placement into the assign path and recheck it at the
worker send boundary, analogous to registry.Verify").

- **proto/fabric/v0/task.proto**: `Assign.worker_generation` (field 15) — the
  advert generation (the chosen worker advert's `boot_id`) placement granted
  against. No existing carrier existed on Assign, so a field was added; the
  frozen `internal/fp` Assign constant was rotated in the same change per the
  Invariant IX procedure (comment appended at the rotation site). Empty on
  Assigns from pre-generation coordinators = no fence (backward compatible).
- **sched/place.go**: `assign()` now stamps `WorkerGeneration: cd.w.BootID` on
  every Assign it sends.
- **worker/worker.go**: `attempt.generation` records the Assign's generation
  at `start()`; `currentGeneration()` is the worker's birth boot id (a
  `genOverride` seam lets tests model a reboot while an attempt is alive);
  exported `RequireCurrentGeneration(ctx)` is the send-boundary stale-self
  recheck (nil on non-attempt lanes and pre-generation grants), and
  `DelegateBytesWithAttrs` calls it before any delegated request goes out — a
  mismatch refuses fail-closed with a LEASE_LOST-style coded error and sends
  nothing. The coordinator that receives such an outcome ignores it (its own
  reaper owns a genuinely dead worker) — mirroring stale-worker fencing at the
  worker's own send boundary.
- Worker restart between assign and send can therefore never act under a stale
  placement grant.

Tests (deterministic):
- `worker/advertgen_test.go`: `TestDelegateSendsUnderMatchingGeneration`
  (grant generation == current → one delegated send); `TestStaleGenerationRefusesBeforeAnySend`
  (boot advances between grant and send → LEASE_LOST refusal, zero delegate
  requests).
- `sched/advertgen_test.go`: `TestAssignCarriesTheAdvertGenerationChosenAtPlacement`
  — capture the real coordinator's Assign for a placed job and assert
  `worker_generation == "boot"` (the advert boot placement matched).
- Coordinator-level restart simulation is at the worker boundary (attempt
  alive across a generation advance); the sched seam proves the generation is
  carried; a full process-restart end-to-end remains the migration harness's
  territory (disclosed SKIP in the migration e2e).

### Verification (advertgen-*.exit/stdout)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... . ./internal/fp/` → exit 0 (sched 21.5s, worker 0.6s, root 28.0s, fp 0.01s). One earlier combined run hit a transient TempDir cleanup error in an unrelated root test (directory-not-empty during RemoveAll); an immediate clean re-run passed and the recorded exit files are the clean run.
- `GOTOOLCHAIN=auto go vet ./sched/ ./worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -race` scoped to the new tests (+ pin tests) → exit 0.
- gofmt clean. Untouched: adapters/halgw, registry/, cmd/fabricd, store/, adapters/agentd.
