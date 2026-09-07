# Phase 6 — binary-level restart e2e for the on-node Start gate (FNDW10-01)

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `70959ff` (no
git commits by this packet; `store/` was concurrently mid-edit by its owner
while this packet ran — the final verification below was re-run after those
edits landed). Scope: close the wave-10 review residual — FNDW10-01 was proven
at sched level (fresh coordinator over the same journal store: released-meanwhile
→ Start refused, all-held → starts; `sched/onnode.go` `rebuildSessionsForTask`),
but no restart BETWEEN bind and Start had been exercised at the composition
level. Ownership: `cmd/fabricd/` only (new `onnode_restart_e2e_test.go`, this
directory). Read-only: `sched/`, `store/`, `adapters/*`.

## What is proven

Two e2e scenarios drive the real fabricd composition pieces (journal-backed
store + `sched` coordinator on a bus) through the bind → kill-without-teardown
→ restart → Start sequence:

| Test | Scenario | Claim |
|---|---|---|
| `TestFNDW10BinaryRestartGateRefusesReleasedBinding` | bind an on-node session with its two required node leases → stop the composition without teardown → fresh composition over the same journal store → one binding lease released meanwhile → submit the Start | the restarted coordinator's first session lookup rebuilds the registry from the journaled `ONNODE.MANIFEST` row (`ONNODE.RESTORE` note: the released binding is visible at restore), the on-Start gate refuses: the job **stays leased** (never running), `ONNODE.REJECTED` is journaled with a reason naming the released binding, the manifest row is not duplicated, and teardown through the restarted coordinator releases exactly the one surviving capture hold |
| `TestFNDW10BinaryRestartAllowsStartWhenBindingsHeld` | same restart with every required binding lease still held | the rebuilt session flows through the gate and the Start is accepted — job reaches `running`, no `ONNODE.REJECTED`, no `ONNODE.RESTORE`, manifest row count unchanged |

Restart fidelity is asserted on the durable seam, not just the registry: the
projection reports mode `journal` with an **unchanged journal identity** across
the restart and an applied sequence that never regresses (the same pattern
`TestPhase8RestartComponentsKeepsAcknowledgedWorkIntact` proves for the ops
restart).

## Where the boundary is (composition-level, stated explicitly)

The harness is the fabricd composition `serve()` builds (journal-backed store +
`store.OpenJournal` + `sched.New`/`Start` on a bus) with a fixed clock and
`Interval: 0` (no background cycles, so reap/admit cannot disturb the leased
job). The restart crosses the **composition boundary**, not an `exec`:

- composition A is stopped without any session teardown (`Close` only — the
  process-death boundary that loses the in-memory session registry);
- composition B opens the **same journal store** at a **fresh term** with
  `import=false` — exactly the production fabricd restart path — and starts a
  fresh coordinator whose registry is empty;
- the Start is submitted on the **lease holder's own §9.2 lane**
  (`bus.SubjStart(cell, worker)` + the `fabricv0.Start` message worker.go
  sends) as the worker identity frozen on the job row that survived the
  coordinator crash: the coordinator's `onStart` handler — and its
  rebuild-on-demand restore — cannot tell it from a real worker's Start.

A true `exec`-level restart (and a real bus worker + adapter) is impractical in
this harness: the session-bind surface (`Coordinator.BindOnNodeSession`) is a
coordinator seam that `serve()` does not expose, and the in-proc bus carries no
worker process. The seam under test — durable journal + lease rows survive,
coordinator registry starts empty, gate re-arms from the journal — is exactly
what FNDW10-01 repairs and what a process death loses.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=600s ./cmd/fabricd/` | exit 0 — full cmd/fabricd suite green (53 pre-existing + 2 new) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -run 'TestFNDW10BinaryRestart' -v ./cmd/fabricd/` | exit 0 — both new e2es PASS under the race detector | `onnode-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -run 'TestFNDW10BinaryRestart' -v ./cmd/fabricd/` | exit 0 — deterministic run | `onnode-tests.log` |

`./...` was not run (sched/, store/, adapters/ owned concurrently); `./sched`
tests untouched.

## Deferred / limitations

- No exec-level restart and no live bus worker/adapter: the harness drives the
  coordinator's real Start lane over an in-proc bus (see above).
- Session lifecycle coverage here is the bind→restart→Start window; phase
  verification and drain-closure of restored sessions on a restarted
  coordinator remain covered by the sched-level onnode/drain suites.
