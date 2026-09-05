# Phase 3 — cross-worker migration e2e (last Phase-3 residual)

Date: 2026-09-05. Repo `/home/omen/Documents/Project/fabric` @ `c7c9f52`
(working tree, no commits made by this packet). Scope: prove grand-plan §5
Phase 3's "migration to a second worker after a workspace write, including
deletions and isolation between concurrent runs" end to end through the real
coordinator, with controlled clocks.

## What this proves and at which seams

Prior packets proved the pieces at lower layers: durable child result without
provider and park/wake machinery (sched/continuation_test.go), exactly-once
workspace resume at the agentd facade (adapters/agentd/workspace_resume_test.go),
checkpoint recovery at the fabricd boot seam (cmd/fabricd/recovery_e2e_test.go).
This packet wires the coordinator-level story — worker loss, re-lease onto a
second worker, coordinator restart, stale-worker fencing — over a real
embedded NATS server with the fabric's clocks injected.

| Seam | What runs | What is modeled |
|---|---|---|
| Coordinator | `sched.New` + `sched.Coordinator.Start` (real cycle, REAP, placement, delegate lane, onComplete/WakeDependencies) | — |
| Workers A/B | `worker.New` + `worker.Serve` over two distinct NATS connections | "Worker A goes offline" = its bus connection closes (`CloseBus`); leases then expire on the injected clock and the coordinator reaps |
| Clock | one injected `time.Time` shared by coordinator, workers and tests (`migtest` harness, netFx shape: `sched/twonode_test.go`) | leases (30 s), liveness (15 s) and retry backoff are `Advance`, never sleeps |
| Workspace | a shared single-host directory whose per-run `state.json` journal records applied steps | the agentd facade's durable run mirror/ledger; `adapters/agentd` proves the real facade exactly-once, this harness applies the same discipline across two workers through the coordinator |
| Effect accounting | a mutex-guarded ledger the handlers write (task → node → epoch entries; write-effect and delete-effect counters) | what "ran exactly once" means: handler *entries* (2: A attempt 1, B attempt 2) vs *effects* (1, on A) |

No wall-clock assertions: every wait is either a bounded readiness poll on the
store journal (`WaitState`) or the `AdvancePastLeases` loop that re-reads
granted leases until none outlives the clock (netFx's shape). Temp dirs only.

## Ownership

| Path | Change |
|---|---|
| `migtest/migtest.go` (new root package) | Harness: one embedded NATS server + coordinator + N workers with a shared fake clock; `RestartCoordinator` (lease takeover at epoch+1), `AdvancePastLeases`, `WaitState`, `WaitWorkers`, `AddWorker` with per-capability handlers, `URL` for extra test connections. |
| `cmd/fabricd/migration_e2e_test.go` (new) | MIG-1/MIG-2/MIG-3 e2e tests (package main, so they run under `go test ./cmd/fabricd/...`). |
| `docs/evidence/phase3/migration-e2e/` (this dir) | Evidence README + logs. |

No existing production file was edited: `store/`, `sched/` (other agent's
current wave), `worker/` and `cmd/fabricd/*.go` are untouched. `fabric.go` was
not modified; the parent side uses the worker package's own `DelegateBytes`
over the real coordinator delegate lane.

## Scenario table

| # | Scenario (grand-plan Phase 3) | How driven | Outcome | Result |
|---|---|---|---|---|
| MIG-1 | Migration to a second worker after a workspace write, including deletions and isolation between concurrent runs | Two concurrent parent/child runs; each parent parks on its delegated child; each child's attempt 1 runs on worker A (the only worker), performs the write effect, journals it durably (`[write]`) and holds; worker B joins; A's link closes; the coordinator reaps both children (pending → eligible after backoff) and leases them to B; B resumes from the durable journal — no second effect — mirrors the later deletion (`[write delete]`, `plan.txt` removed), completes; both parked parents wake and finish on B | Same child row migrated A@1 → B@2 (handler-entry ledger), write effect exactly 1 per child on A, delete exactly 1 on B, `plan.txt` gone, journal `[write delete]`, each child's workspace holds only its own files (concurrent runs isolated); parent succeeded at attempt 1 (the park's lease increment was unwound at wake — no retry budget burned), same durable child id bound, exactly one COMPLETED event per task | PASS — `TestE2EMigCrossWorkerResumeAfterWorkspaceWriteExactlyOnce` |
| MIG-2 | Crash during migration: child bound but unclaimed → no duplicate on restart | Same story, but after the child is reaped to pending (bound, unclaimed) the coordinator itself is stopped and restarted at a new lease epoch (`migtest.RestartCoordinator`); the restarted coordinator then claims the child on B and completes it; the woken parent's re-delegate must return the same durable child | Child succeeds at attempt 2, effect 1, parent succeeds at attempt 1, binding still names the one child row, idempotency index has exactly one row, one COMPLETED event | PASS — `TestE2EMigCoordinatorRestartRebindsUnclaimedChild` |
| MIG-3 | A returns after B took over: stale worker fenced, cannot commit | After B completed the child at epoch 2, a Complete from A's superseded attempt (epoch 1) is sent over the real transport (`fabric.<cell>.task.complete.A.boot`) | Coordinator refuses with code `LEASE_LOST`; the child row/result is unchanged, one COMPLETED event, effect count 1, parent untouched | PASS — `TestE2EMigStaleWorkerFencedCannotCommitAfterTakeover` |
| — | Cross-host / cross-process worker loss (Phase 10) | Requires multiple hosts/processes; workers here are distinct bus connections in one process | — | SKIP — documented reason |
| — | agentd facade's real ledger/mirror under migration | Proved at the facade on one node (adapters/agentd); driving the real agentd adapter across two workers is future work because the adapter binds one worker's private mirror | — | SKIP — documented reason |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`
(toolchain go1.25.13).

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=400s ./cmd/fabricd/...` | exit 0 — 31/31 PASS (28 pre-existing incl. all recovery e2e + 3 new MIG tests) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` (and `./migtest/`) | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestE2EMig' ./cmd/fabricd/` | exit 0 — no races | `mig-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -run 'TestE2EMig' -v ./cmd/fabricd/` | exit 0 — 3/3 PASS | `mig-verbose.log` |

Per grand-plan §7 and the packet constraints, `./...` was **not** run (other
agents edit `store/` and `sched/` concurrently; the sched suite may be dirty
mid-wave).

## Limitations

- **Single-host process model.** Coordinator, workers A and B, the embedded
  NATS server and the shared workspace directory all live in one process on
  one host. This proves coordinator behavior over real transport; it does not
  prove multi-host durability, real process death, or disk-level loss
  (Phase 10).
- **Workspace durability is a harness stand-in.** The shared-directory
  `state.json` journal models the agentd facade's durable mirror; exactly-once
  of the *real* agent adapter is proven separately at the facade boundary
  (`adapters/agentd/workspace_resume_test.go`). The coordinator-level
  properties asserted here (same row migrated, no duplicate child, effect
  exactly once across two workers, wake without retry budget, stale fence) do
  not depend on the workspace implementation.
- **Worker "death" is a closed connection.** Lease expiry is judged on the
  injected clock exactly as the coordinator judges real leases; no SIGKILL.
- **Determinism.** All waits are store-journal polls or clock advances; no
  sleeps gate an assertion. Repeated runs are deterministic by construction of
  the ordering (children lease to A only while B is absent; after A dies and
  the clock advances past liveness, placement can only pick B).
