# Journey-7A hard source-node placement pin

Wave-5 packet (integrator-authorized) on repo `github.com/phenomenon0/fabric` at
`c7c9f52` (working tree carries this packet's uncommitted edits only). Ownership:
`sched/` (place.go + tests, coordinator untouched), root `fabric.go`/`types.go`
TaskSpec/locality plumbing, `worker/` (assign-time refusal). Read-only this
wave: `cmd/fabricd/`, `store/`, `resourcebroker/`, `adapters/llamaswap/`,
`adapters/agentd/`, `proto/fabric/v0/`.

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
