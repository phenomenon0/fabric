# Phase 3 evidence — agent continuation and cancellation completeness

Work packet: continuation/cancellation on `worker/`, `sched/`,
`adapters/agentd/`, `cmd/fabric-worker/` (+ evidence dir). Revision under test:
`753206176786367a89560a841d45040a85ff8808` (working tree carries this packet's
uncommitted edits only in the packet's owned paths; the tree is shared with
concurrent packets, whose files were not touched).

Mandate: gap-first. Map every grand-plan Phase 3 bullet to EXISTS / PARTIAL /
NEW with `file:func`, implement only the missing pieces inside the packet's
packages, add deterministic tests for the Phase-3 test list, and list precisely
the changes that belong outside those packages.

## Gap table — grand-plan Phase 3 Fix/work bullets

| # | Grand-plan bullet | Status | Where |
|---|---|---|---|
| 1 | Immutable parent/semantic/child bindings; look up existing children before provider discovery | EXISTS | `store/dependencies.go:LookupDependency/BindDependency` (read-only) and `sched/coordinator.go:delegate` (lookup first, `fillDelegatedTaskReply` on durable child). Tests: `sched/delegate_test.go:TestDelegateCreatesDedupedConstrainedChild`, `store/dependencies_test.go` |
| 2 | Atomic child creation+binding, or prove crash-gap recovery cannot duplicate | PARTIAL → NEW test | Crash gap (child row committed, dependency row not) is recovered in `sched/coordinator.go:delegate` (`LookupTaskByIdempotency` → `BindDependency`, no live advert consulted) but was untested. **NEW** `sched/continuation_test.go:TestDelegateCrashGapRebindsOrphanChild` |
| 3 | Park only handlers with an explicit continuation contract, after unwind and resource release | EXISTS | `worker/worker.go:RequireDependency` (capability gate) and `run`'s first-registered deferred Block (`fabric/worker: worker.go:2236-2285`; park runs last, after `drop`/`releaseAttempt`); `sched/coordinator.go:dependencyEligible` double-check (durable binding + checkpointed capability + declared Delegates) |
| 4 | Wake durably when the child completes without spending a failure retry | EXISTS | `store/dependencies.go:ResumeDependency` (decrements the lease's attempt so re-lease nets out), `WakeDependencies`/`WakeReadyDependencies`; driven from `sched/coordinator.go:onComplete` and `cycle`. Test: `store/dependencies_test.go:TestDependencySuspensionReleasesSingleRunningSlot` (asserts `Attempt == 0`) |
| 5 | Do not generalize suspension to arbitrary non-resumable code | EXISTS | capability-name gates on both sides (worker `RequireDependency`; sched `checkpointedCapabilities`, `errDependencyUnsupported`) |
| 6 | Reject an unsupported same-capacity blocking dependency; generic handlers must not deadlock | NEW | **NEW** `worker/worker.go:dependencyParkRefused` replaces the 20 ms non-continuation poll: a delegated child still pending under a handler with no continuation contract now fails deterministically (SCHEMA_MISMATCH, non-retryable) instead of polling while holding the slot the child needs. Test: `worker/worker_test.go:TestDelegateWaitWithoutContinuationContractIsRefused` (asserts exactly one delegate round trip) |
| 7 | Advertise continuation support explicitly | PARTIAL | agentd advertises `agent.run` as idempotent with `Delegates`, and the continuation set is enforced by capability name in two packages. No typed continuation marker exists on `Capability` (proto) — OUT OF SCOPE: needs `proto/fabric/v0/task.proto` + root `fabric.go` (see below) |
| 8 | Cancellation policy for owned descendants; distinguish user cancel / attempt loss / approval wait / dependency wait | PARTIAL | The four causes are distinct in the row/event vocabulary (state `cancelled` w/ CANCELLED; attempt loss = reaped/re-queued; blocked with `APPROVAL_REQUIRED`/human reason; blocked with `dependency:<child>`). **NEW behavioral coverage** `adapters/agentd/cancel_parked_test.go:TestCancelParkedAgentRunLeavesChildDurable` (cancel a parked parent: child survives to its own terminal state, no stuck reservation, no resurrection, one logical child per parent lifecycle). Owned-descendant cascade (a cancelled parent cancelling its unowned child) does NOT exist anywhere: `fabric.Cancel`→`store.Cancel` touches only the row — OUT OF SCOPE (root `fabric.go` + `store`), listed below |
| 9 | Handle cycles, orphaned children, late results | PARTIAL | Late results: `ResumeDependency`'s state predicate makes a wake after parent-cancel a no-op (no resurrection) — covered by the two NEW tests above and `sched/coordinator.go:cycle`'s `WakeReadyDependencies`. Orphaned-children cleanup and delegation-cycle guardrails need store/schema work — OUT OF SCOPE (below). Worker-side abandoned/late attempts: existing tests (`worker/worker_test.go`, `sched/redteam_test.go`) |
| 10 | Integrity-checked agent/workspace checkpoints linked to durable tool receipts; resumed tool reuses semantic identity, never silently repeats a device effect | EXISTS + NEW test | EXISTS: `adapters/agentd/workspace_gate.go` (digest-verified MANIFEST rows, leaf-CAS-before-row ordering, digest-verified `materialize`), ledger step dedupe in `adapters/agentd/store.go`, non-idempotent interruption parks via `parkSuspendedRun`; tests `approval_test.go`, `resume_test.go`, `workspace_gate_test.go`. **NEW** `adapters/agentd/workspace_resume_test.go:TestResumeAfterWorkspaceWriteReplaysExactlyOnce` — reap mid-run after a file write is mirror-durable; resume materializes the workspace, re-runs only the interrupted tool, never re-runs the completed one (edit effects == 1), and the post-resume deletion keeps the mirror exact |
| 11 | Snapshots accelerate recovery, never override newer history | EXISTS (store checkpoint engine, read-only) | `store/checkpoint_recovery.go` + tests (Phase 2 evidence `docs/evidence/phase2/`); journal rows are append-only with dedupe. Not re-litigated here |
| 12 | Shared children: cancel only the requesting parent's wait while another live parent depends; ownership policy for the final dependent | PARTIAL + NEW test | Multi-parent-per-child is durable in the schema and wake is plural (`DependenciesForChild`/`WakeDependencies`, store read-only; wake invoked by `sched/coordinator.go:onComplete`). **NEW** `sched/continuation_test.go:TestSharedChildCancelPreservesLiveParentDependency` exercises the CT07 invariant on the coordinator-facing store handle: cancelling parent A leaves child untouched and parent B's dependency live; the child's terminal event wakes exactly B. Ownership policy (`owned/shared`, `cancel_when_unreferenced/leave_running`) and final-dependent cancel → child cascade need `store` schema+funcs and a coordinator-level shared-child producer — OUT OF SCOPE (below) |

## Grand-plan Phase 3 Test list → coverage

| Scenario | Status | Test / cite |
|---|---|---|
| Parent + child share MaxRunning=1 and MaxConcurrency=1 | EXISTS | `adapters/agentd/dependency_test.go:TestAgentRunDependencyReleasesSameQueueMaxRunningSlot` |
| Crash after child creation | NEW | `sched/continuation_test.go:TestDelegateCrashGapRebindsOrphanChild` |
| Crash after child completion / before wake | EXISTS | `store/dependencies_test.go:TestDependencyBindingAndWakeSurviveStoreReopen` (read-only store); recovery also runs every coordinator cycle (`sched/coordinator.go:cycle` → `WakeReadyDependencies`) |
| Crash during checkpoint publication | NEW + EXISTS | `adapters/agentd/workspace_resume_test.go` (workspace-manifest publication boundary); cites `resume_test.go`, `approval_test.go` (ledger recovery; interrupted non-idempotent tool parks instead of repeating), `store/checkpoint_recovery_test.go` (read-only) |
| Remove the provider after a completed child | NEW | `sched/continuation_test.go:TestDelegateReplayReadsDurableResultWithoutProvider` |
| Change the request under the same key | EXISTS | `sched/delegate_test.go` (ErrDependencyConflict) + `store/dependencies_test.go` |
| Cancel a parked parent | NEW | `adapters/agentd/cancel_parked_test.go:TestCancelParkedAgentRunLeavesChildDurable` |
| Lose an attempt without canceling the workflow | EXISTS | `adapters/agentd/resume_test.go:TestAnInterruptedRunResumesFromTheLedgerOnTheNextAttempt` |
| One logical child, correct workspace contents, no stuck reservations, no consumed retry budget | NEW + EXISTS | one-logical-child & reservation: `dependency_test.go` + `cancel_parked_test.go` + store reopen test (attempt budget); workspace contents: `workspace_resume_test.go` |
| Shared child with one parent canceled | NEW (invariant) | `sched/continuation_test.go:TestSharedChildCancelPreservesLiveParentDependency` — note: no coordinator-level producer of a shared child exists yet (semantic keys are parent-scoped; children carry one `parent` column), so the graph is exercised through the coordinator's own durable dependency surface; an end-to-end producer needs store/root work (below) |
| Failure during deferred parking | NEW | `worker/worker_test.go:TestDependencyParkFailureReportsAttemptLossNotAComplete` (park Block cannot land → OnDone error, and NO Complete is sent for the attempt) |
| Migration to a second worker after a workspace write, incl. deletions and isolation | PARTIAL | Same-node reap/resume with workspace writes + deletions: `workspace_resume_test.go`. True cross-worker migration (a second worker entity with a different workspace root materializing the MANIFEST over the object bus) needs the fabricd/attached-coordinator harness with controllable clocks — not buildable robustly inside this packet's seams today; see limitations |
| agent.run advertised only where workspace safety is verified | NEW (code + linux test) | **NEW** `adapters/agentd/workspace_safe_{linux,other}.go:workspaceGateAvailable` and `agentd.go:Register` fail-closed checks (root + platform gate) before `fabric.Provide`; `adapters/agentd/register_guard_test.go:TestRegisterRefusesBeforeAdvertisingWithoutVerifiedWorkspace`. The negative platform branch compiles in the `!linux` build; linux tests prove the guard + registration path |

## Code changes in this packet

- `worker/worker.go` — `DelegateBytes` loop: non-continuation attempt with a
  pending child now returns `dependencyParkRefused` (SCHEMA_MISMATCH,
  non-retryable, names the child) instead of polling in a 20 ms spin; agent.run
  (`checkpointed`) path unchanged (RequireDependency → ErrDependencyWaiting).
- `adapters/agentd/agentd.go` — `Register` validates `WorkspaceRoot` non-empty
  and calls `workspaceGateAvailable()` before `fabric.Provide`, so an
  unsupported/unconfigured node never advertises `agent.run`.
- `adapters/agentd/workspace_safe_linux.go` / `workspace_safe_other.go` —
  per-platform `workspaceGateAvailable()` (linux: ok; elsewhere: fail-closed
  error naming the fd-relative requirement).

## Tests added (all deterministic; temp dirs; no wall-clock assertions)

| File | Test |
|---|---|
| `worker/worker_test.go` | `TestDelegateWaitWithoutContinuationContractIsRefused`, `TestDependencyParkFailureReportsAttemptLossNotAComplete` |
| `sched/continuation_test.go` | `TestDelegateCrashGapRebindsOrphanChild`, `TestDelegateReplayReadsDurableResultWithoutProvider`, `TestSharedChildCancelPreservesLiveParentDependency` |
| `adapters/agentd/register_guard_test.go` | `TestRegisterRefusesBeforeAdvertisingWithoutVerifiedWorkspace` |
| `adapters/agentd/cancel_parked_test.go` | `TestCancelParkedAgentRunLeavesChildDurable` |
| `adapters/agentd/workspace_resume_test.go` | `TestResumeAfterWorkspaceWriteReplaysExactlyOnce` |

## Commands and exit codes

```
GOTOOLCHAIN=auto go test -count=1 ./worker/... ./sched/... ./adapters/agentd/... ./cmd/fabric-worker/...
   → exit 0 (see phase3-continuation-tests.stdout)
GOTOOLCHAIN=auto go vet ./worker/ ./sched/ ./adapters/agentd/ ./cmd/fabric-worker/
   → exit 0 (see phase3-continuation-vet.stdout)
GOTOOLCHAIN=auto go test -race -count=1 \
    -run 'TestDelegateWaitWithoutContinuationContractIsRefused|TestDependencyParkFailureReportsAttemptLossNotAComplete|TestDelegateCrashGapRebindsOrphanChild|TestDelegateReplayReadsDurableResultWithoutProvider|TestSharedChildCancelPreservesLiveParentDependency|TestRegisterRefusesBeforeAdvertisingWithoutVerifiedWorkspace|TestCancelParkedAgentRunLeavesChildDurable|TestAgentRunDependencyReleasesSameQueueMaxRunningSlot' \
    ./worker/ ./sched/ ./adapters/agentd/
   → exit 0 (see phase3-continuation-race.stdout)  [race scoped to the packet's tests]
```

Notes: the packet's long agentd e2e (`TestResumeAfterWorkspaceWriteReplaysExactlyOnce`)
takes ~35 s (real lease/renew cycles, as in the pre-existing `resume_test.go`);
all waits are bounded channel/state waits, none assert wall-clock.

## Observations / pre-existing findings (not introduced by this packet)

- `fabric.Await` treats any `blocked` task as terminal for the caller, including
  a dependency park (`block_reason: dependency:<child>`), returning ErrBlocked
  while the run is only checkpointed. Callers of agent.run tasks with delegated
  children must poll `fabric.Status` (the existing `dependency_test.go` already
  does). Fixing Await to keep waiting through `dependency:` parks belongs to root
  `fabric.go` (OUT OF SCOPE).
- Reproducer: submitting an agent.run task that delegates and immediately
  calling `fabric.Await` can surface a one-shot `fabric/sched: assign … no
  responders` while the child is first placed; the placement self-heals on a
  later coordinator cycle (poll/Status callers never observe it), and it
  reproduces with the packet's worker.go change stashed (pre-existing
  coordinator/worker/inproc timing, not caused here).

## Required changes outside this packet's packages (precise list)

1. **Owned-descendant cancellation + ownership policy** (grand-plan bullets 8/12;
   contracts §5 `cancellation_policy: owned_descendants|detach`,
   `SemanticChildBinding.ownership: owned|shared`,
   `cancellation_policy: cancel_when_unreferenced|leave_running`):
   - `store/schema.sql`: add `cancellation_policy` to `tasks`, `ownership` +
     `cancellation_policy` to `task_dependencies`; migration (read-only area).
   - `store/dependencies.go`: `DependenciesForParent(parent)` (reverse of the
     existing child index), terminal-parent cascade helper.
   - `fabric.go:Cancel` (root): when a parent reaches `cancelled`, cancel owned
     children only while no other live parent binds them; final-dependent policy.
2. **Shared-child producer**: coordinator-level `delegate` semantics keyed to
   capability+request digest across parents (or an explicit shared-binding API),
   so two live parents can durably bind one child end-to-end; today the graph is
   constructible only at the store layer.
3. **Capability continuation marker** (bullet 7): typed
   `Capability.continuation` / resumable-contract field in
   `proto/fabric/v0/task.proto` + root `fabric.go:capProto`, replacing the
   duplicated `agent.run` name sets in `worker/worker.go` and
   `sched/coordinator.go` (`checkpointedCapabilities`).
4. **`fabric.Await` dependency-park behavior** (observation above, root
   `fabric.go:awaitBytes`).
5. **Cross-worker migration e2e harness** (second worker entity materializing
   the workspace over the object bus): needs a fabricd/`fabric.Attach` topology
   harness with controllable clocks (model: `sched/twonode_test.go` netFx +
   coordinator Attach), or an extension of `cmd/fabricd` e2e — neither is inside
   this packet's packages.

## Limitations

- Shared-child scenario tested at the durable-graph level (sched-facing store
  handle), not end-to-end through a coordinator-produced shared child (no
  producer yet — item 2 above).
- The `!linux` registration guard is compile-time coverage only on this host;
  no Darwin/other runtime test is possible here.
- Cross-worker migration test not added (item 5 above); the workspace
  materialize, deletion and isolation mechanics are covered piecewise by
  `workspace_gate_test.go`, `workspace_resume_test.go` and `resume_test.go`.
- Other packets share this working tree; full-repo suites are the integrator's.
