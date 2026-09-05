# Phase-3 residuals evidence — cancellation ownership, typed continuation marker, Await semantics

Wave-4 (integrator-authorized) work on repo `github.com/phenomenon0/fabric` at
`a8a81dc` (working tree carries this wave's uncommitted edits only). Ownership
this wave: `store/`, `proto/fabric/v0/`, root `fabric.go`, minimal
`worker/`/`sched/` edits, plus a one-line capability declaration in
`adapters/agentd` (required to keep agent.run's existing behaviour identical
under the new typed marker). `resourcebroker/` and `adapters/llamaswap/`
untouched (Phase-4 broker agent's area).

Wave-3 gap list (`docs/evidence/phase3/continuation/README.md`) items 1–4 are
implemented here; item 5 (cross-worker migration e2e harness) stays out of
scope by instruction.

## 1. Owned-descendant cancel cascade + ownership policy (store + root Cancel)

### Schema (`store/schema.sql`, `store/migrate.go`, revision 2)

- `tasks.cancellation_policy` (`'detach'` default | `'owned_descendants'`):
  what cancelling this task does to the children it delegated. Declared by the
  capability, frozen onto the task row at Submit (a contract field, exactly
  like `Idempotent`).
- `task_dependencies.ownership` (`'owned'` | `'shared'`) and
  `task_dependencies.cancel_policy` (`'leave_running'` default |
  `'cancel_when_unreferenced'`): the per-binding §5 semantics
  (`SemanticChildBinding`). A shared child survives one parent's cancel while
  another live parent depends on it; the final dependent's own binding policy
  decides whether the child goes down with it.
- Conservative defaults preserve pre-upgrade behaviour exactly (detach never
  cascades; leave_running never cancels). `CurrentSchemaRevision` 1 → 2.
- `store/schema_revision.go` header updated.

### Store (`store/tasks.go`, `store/dependencies.go`)

- `Task`/`Submission` carry `CancellationPolicy`; `Submit` validates it
  (unknown values fail closed) and persists it; `scanTask`/`taskCols` extended.
- `Dependency` carries `Ownership`/`CancelPolicy`; reads/inserts extended;
  defaults normalized to `owned`/`leave_running` so pre-ownership callers
  behave unchanged.
- `DependenciesForParent(parent)` — the parent-side view the cascade needs.
- `CascadeCanceledOwners(now) ([]CanceledDependent, error)` — the cascade
  pass, documented in `store/dependencies.go`. Rules:
  (a) select children whose binding says `cancel_when_unreferenced`, whose
      parent is cancelled with task policy `owned_descendants`, with **no
      other live parent** (pending/eligible/leased/running/blocked);
  (b) the **final dependent decides**: a cancelled co-parent cancelled later
      (larger `finalized_at`, parent id tie-break) whose binding is
      `leave_running` suppresses the cancel;
  (c) loops to a fixpoint so grandchild chains cascade one level per pass;
  (d) idempotent: only nonterminal rows are selected, `store.Cancel`'s state
      predicate fences concurrent passes, a repeat pass is a no-op — this is
      the crash-mid-cascade reconciliation.
- Cause separation: only `store.Cancel` (user) and `store.ExpireDeadlines`
  (deadline) ever write `state='cancelled'`; attempt loss re-queues via Reap
  and approval rejection fails via Reject, so neither can cascade. Approval
  and dependency waits are states, not cancellations, and are never selected.

### Wiring

- `fabric.Cancel` (root): after the parent's own cancel succeeds, calls
  `CascadeCanceledOwners` and publishes a worker `Cancel` (fenced, stamped
  with coord epoch) for every cascaded child that held a lease — the child's
  worker is told to let go exactly like the parent's.
- Coordinator cycle (`sched/coordinator.go`): runs `CascadeCanceledOwners`
  after admit (which expires deadlines) and before placement, so a
  deadline-cancelled or user-cancelled parent's orphaned children are cancelled
  before a new cycle could re-lease them; this is also the periodic repair for
  a crash between a user Cancel and its cascade (idempotent).
- `sched/coordinator.go:delegate` writes bindings through a new
  `delegateBinding` helper: an `owned_descendants` parent records
  `owned`/`cancel_when_unreferenced`; a detach parent records
  `owned`/`leave_running`. The decision is frozen at creation and replayed
  identically after a crash (both bind call sites: orphan rebind + fresh bind).

### Tests

`store/owned_cancel_test.go` (7 tests, deterministic, fixed clock):
per-policy cascade; detach never cascades (child still completes); shared child
with two live parents (cancel one → child untouched and the other parked
parent still wakes on child completion); final-dependent leave_running keeps
the child; attempt loss (Reap) does not cascade; deadline expiry cascades like
a user cancel; crash-mid-cascade reconciles the whole unreferenced subtree in
one idempotent pass (no double cancel).

Root `cancel_cascade_test.go` (package `fabric_test`, 2 tests): `fabric.Cancel`
wired end-to-end — orphaned owned child cancelled and its lease owner told to
let go; detach parent cancels alone and the child still completes.

## 2. Typed continuation marker

- `proto/fabric/v0/worker.proto`: `Capability.resumable` (field 14) and
  `Capability.cancellation_policy` (field 15); `worker.pb.go` regenerated with
  buf.
- Root `fabric.go:capProto` maps `Capability.Resumable`/`CancelPolicy`;
  `validateCapabilitySet` rejects unknown cancellation policies;
  `submitRaw` persists the policy onto the task row. Both fields ride the
  advert contract fingerprint (a changed marker/policy refuses the
  fingerprint, like Risk).
- `worker/worker.go`: `attempt.resumable` is set from the registered
  capability's `Resumable` at `start`; `RequireDependency` and
  `checkpointed` gate on the marker, not the capability name.
- `sched/coordinator.go`: `checkpointedCapabilities` name-set deleted;
  `dependencyEligible` reads `GetResumable()` off the live parent advert.
- `adapters/agentd/agentd.go`: agent.run declares `Resumable: true` (the typed
  marker the adapter's journaled-replay resume implements) and keeps the
  default cancellation policy (`detach`) — cancelling an agent.run task ends
  the run's wait but leaves its delegated children running, the documented
  deployment choice.

### Tests

- `sched/continuation_test.go:TestDependencyParkEligibilityUsesTheResumableMarker`
  — non-resumable capability refused the park (`errDependencyUnsupported`) at
  the exact boundary the string name-set covered before; the same capability
  declared resumable is admitted.
- Existing worker boundary tests updated to the marker: the deferred-parking
  test now registers the capability with `Resumable: true`;
  `TestDelegateWaitWithoutContinuationContractIsRefused` still refuses a
  non-marked capability with a pending child (SCHEMA_MISMATCH, one round
  trip). agent.run's external behaviour is unchanged (agentd e2e dependency,
  resume, approval suites pass).

## 3. fabric.Await distinguishes dependency parks

- `fabric.go awaitBytes`: a `blocked` task whose `block_reason` has the
  `dependency:` prefix is a continuation checkpoint, not a terminal state —
  Await keeps polling through it and completes when the child terminal event
  wakes the parent. Human-gated blocks (approval, §5.3 non-idempotent
  interruption) still return the distinct `BLOCKED`/`ErrBlocked` the caller
  re-polls against. No wall-clock assertions anywhere.

### Tests

- Root `await_dependency_park_test.go:TestAwaitWaitsThroughDependencyParkCompletes`
  — the exact previously failing shape (immediate `fabric.Await` on an
  agent.run task that must delegate, child provider gated so the parent parks):
  Await started before the park lands still completes after the child runs;
  `fabric.Status` meanwhile reports the park distinctly (state `blocked`,
  `block_reason: dependency:<child>`). Stable over repeated runs; the
  one-shot first-assign "no responders" transient no longer surfaces as a
  caller-visible failure (Await's wait lets the coordinator's retry land).

## Commands and exit codes

```
GOTOOLCHAIN=auto go test -count=1 ./store/... ./worker/... ./sched/... ./adapters/agentd/...
  + root package "." and ./cmd/fabric-worker/... for regressions
  → exit 0 (residuals-tests.stdout / residuals-tests.exit)
GOTOOLCHAIN=auto go vet ./store/ ./worker/ ./sched/ ./adapters/agentd/ ./cmd/fabric-worker/ .
  → exit 0 (residuals-vet.stdout / residuals-vet.exit)
GOTOOLCHAIN=auto go test -race -count=1 -run '<all new residual tests>'
    ./store/ . ./sched/ ./worker/
  → exit 0 (residuals-race.stdout / residuals-race.exit)
```

## Out of scope (unchanged from wave-3 list)

- Cross-worker migration e2e harness (second worker entity materializing the
  workspace over the object bus) — needs a fabricd/`fabric.Attach` topology
  harness with controllable clocks (model: `sched/twonode_test.go` netFx) or a
  `cmd/fabricd` e2e extension.
- `resourcebroker/` and `adapters/llamaswap/` untouched (Phase-4 broker).

## Limitations

- The coordinator-level shared-child *producer* still does not exist (semantic
  keys are parent-scoped); multi-parent graphs are built at the durable store
  layer and through bindings, as before. Cascade semantics for such graphs are
  fully specified and tested there.
- `tasks.cancellation_policy` CHECK constraint lives in the fresh-schema
  DDL; ALTER-based migrations add the column with the same default but no
  CHECK (SQLite limitation) — values are validated in Go at Submit, which is
  the enforcement point for both fresh and upgraded stores.
- agentd (agent.run) deliberately stays on `detach`/leave-runnning semantics;
  operators/adopters opt into `owned_descendants` per capability.

---

## Repairs note — FNDW3 review findings (docs/evidence/phase3-review/findings-wave3-2026-09-05.md)

### FNDW3-01 (MAJOR) — dependency-park refusal now has its own code
- Added the 14th §4.2 vocabulary member in `internal/apierror`:
  `ErrDependencyUnsupported` / code `DEPENDENCY_UNSUPPORTED`, non-retryable
  (a runtime dependency-state refusal: the handler has no continuation contract
  to park on — not a request-vs-capability contract mismatch). Re-exported as
  `fabric.ErrDependencyUnsupported`; the vocabulary guard test
  (`errors_test.go`) updated to the new set.
- `worker/worker.go`: `RequireDependency` (non-resumable) and
  `dependencyParkRefused` now emit `DEPENDENCY_UNSUPPORTED` instead of
  `SCHEMA_MISMATCH` (importing `internal/apierror`).
- `sched/coordinator.go`: `wireError(errDependencyUnsupported)` now surfaces
  `DEPENDENCY_UNSUPPORTED` instead of `SCHEMA_MISMATCH`, so the park refusal
  can no longer be recorded/attributed as fp capability-contract evidence.
- Tests updated: `worker/worker_test.go:TestDelegateWaitWithoutContinuationContractIsRefused`
  now asserts `DEPENDENCY_UNSUPPORTED`; new end-to-end distinction test
  `TestParkRefusalIsDistinctFromSchemaMismatch` asserts at the worker
  Complete boundary that a park refusal carries `DEPENDENCY_UNSUPPORTED` while
  a genuine oversized-delegate schema violation on the same API still carries
  `SCHEMA_MISMATCH`.

### FNDW3-06 (MINOR) — coordinator outcome pinned at the owned boundary
- New `sched/continuation_test.go:TestDependencyRefusalTerminalAndWakeShareTheDurableChild`,
  driven through the coordinator's `onComplete` exactly as a worker's fenced
  Complete arrives:
  - refusal half: a parent attempt failing with non-retryable
    `DEPENDENCY_UNSUPPORTED` is terminal (`failed`, error_json carries the
    code, `Retryable=false`) — not re-queued, no retry budget spent on a
    refusal that would refuse again; the already-durable child is not
    cancelled, the binding stays, and the child's later completion does not
    resurrect the failed parent;
  - park half: a genuinely parked parent wakes to `eligible` on the child's
    terminal event with `Attempt == 0` (no dependency wake consumes retry
    budget), and the binding still names the same durable child — the
    "resumed attempt re-asks" contract.
  Limitation: this is the deepest owned boundary (coordinator store/wire
  handling); a full worker→coordinator harness (fabricd seams) remains outside
  this packet's packages, as before.

### Verification (recorded in `fndw3-*.exit`/`.stdout`)
- `GOTOOLCHAIN=auto go test -count=1 ./worker/... ./sched/... ./adapters/agentd/... .` → exit 0 (worker 0.6s, sched 21.6s, agentd 110.5s, root 23.1s).
- `GOTOOLCHAIN=auto go vet ./worker/ ./sched/ ./adapters/agentd/ ./cmd/fabric-worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -race` scoped to the new/changed tests → exit 0.
- gofmt clean.

Out of scope (unchanged): FNDW3-02/03/04/05 are the durability agent's store/
transitionlog area; FNDW3-07 is an operator NOTE on the workspace-gate
compile-tag proxy.

---

## Repairs note — FNDW4 review findings (docs/evidence/phase4-review/findings-wave4-2026-09-05.md)

Wave scope this round: `store/tasks.go` + `store/dependencies.go`,
`sched/coordinator.go` + tests, root `fabric.go`, `worker/worker.go` (reason
format only). The other store agent owns migrate/journal/schema-revision this
wave (untouched); FNDW4-01/-04/-06..-10 are out of scope (store migration /
resourcebroker / notes).

### FNDW4-02 (MAJOR) — cascade cancel is now journal-atomic against the live-parent rule
- `store/tasks.go`: `Cancel` refactored onto a shared `cancelWhere` core (plain
  `Cancel` semantics unchanged: 0 rows still maps to `ErrNotFound`); new
  `CancelIfUnreferenced(now, id, reason) (moved, owner, epoch, err)` appends
  `AND NOT EXISTS (<any live parent binding this child>)` INSIDE the same
  BEGIN IMMEDIATE as the cancel UPDATE, event and refund.
- `store/dependencies.go` `CascadeCanceledOwners`: the per-child write is now
  `CancelIfUnreferenced`; `moved=false` (a bind committed between the pass's
  read and the cancel, or an already-terminal row) → the cascade stops for that
  child (shared child survived). Belt: the SELECT additionally refuses any
  child carrying a `shared` binding with a live co-parent.
- Tests: `TestCancelIfUnreferencedRefusesWhenLiveParentBindsMidCascade` (bind
  B after A's cancel, before the cancel write → refused, child survives and
  completes); existing CT07/cascade/crash tests re-run green (cascade still
  cancels unreferenced children).

### FNDW4-03 (MINOR) — ownership recorded and consumed
- `sched/coordinator.go`: `delegateBinding(..., shared bool)` records
  `ownership='shared'` when the child already has a LIVE binding from another
  parent; both delegate bind sites compute it via the new
  `childSharedWithLiveParent(childID, parentID)`. (No producer creates
  second-parent bindings through delegate() today — this is the seam the
  deferred shared-child producer feeds.)
- Cascade consumes ownership as belt-and-braces (`shared` + live co-parent
  never cascaded under a single parent's cancel); the live-parent predicate
  remains the source of truth, documented as such.
- Tests: store `TestCascadeNeverCancelsSharedMarkedChildUnderSingleParentCancel`
  (A owned / B shared → A's cancel no-op, B's final cancel_when still takes the
  child); coordinator `TestCoordinatorRecordsSharedForSecondParentBinding`
  (detection true, binding row ownership=shared, first parent's cancel no-op).

### FNDW4-05 (MINOR) — canonical dependency block reason
- `store/dependencies.go` exports `DependencyBlockPrefix` ("dependency:"),
  `DependencyBlockReason(child)` and `ParseDependencyBlockReason(reason)`; the
  durable writer (`SuspendDependency`/`ResumeDependency`), the coordinator
  `onBlock` parse, `WakeReadyDependencies` SQL, the worker's Block hint
  (worker now imports store for the reason builder only), and `fabric.Await`
  all use the shared helpers instead of raw `"dependency:"` literals.
- Test: root `fndw4_blockkind_test.go`
  `TestAwaitBlockKindDistinguishesHumanGateFromDependencyPark` — a
  `human:…` and a lookalike `dependency-review:…` reason both return
  `BLOCKED`; only the canonical `dependency:<child>` park keeps Await waiting.

### Verification (fndw4-*.exit/stdout)
- `GOTOOLCHAIN=auto go test -count=1 ./store/... ./sched/... ./worker/... .` → exit 0 (store 2.4s, sched 21.5s, worker 0.6s, root 24.1s).
- `go vet ./store/ ./sched/ ./worker/ .` → exit 0.
- `go test -race` scoped to the new FNDW4 + CT07/cascade tests → exit 0. gofmt clean.

Out of scope: FNDW4-01 (rev-1→rev-2 DDL migration; the other store agent's
migrate/journal/schema-revision files), FNDW4-04 (resourcebroker), FNDW4-06..10 (notes).
