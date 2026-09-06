# FNDW10-01 / FNDW10-02 repairs — sched/onnode.go (+ sched/onnode_test.go)

Work-packet evidence, on-node session binding (journey-7A) repair round.
Repo `github.com/phenomenon0/fabric` @ HEAD `38cfe6b` with the uncommitted
concurrent tree (Phase-7 evidence feed, Phase-8 drain, ops HTTP, session
composition). Owner scope: `sched/onnode.go` + `sched/onnode_test.go` only;
everything else read-only (store authority API, coordinator boot path, drain
ledger, evidence logs untouched). Findings source:
`docs/evidence/phase10-review/findings-wave10-2026-09-05.md`.

## FNDW10-01 (MAJOR) — the on-Start binding gate must survive a coordinator restart

**Before.** The in-memory on-node session registry (`Coordinator.onnode`) was
populated only by `BindOnNodeSession`. After a coordinator restart between
bind (leases issued, `ONNODE.MANIFEST` journaled) and Start, the registry was
empty, `sessionFor` missed, and `onStart`'s "every required binding still
held" gate silently no-oped — a job could start with a binding lease that was
released/revoked/expired in the interim. The partial-activation invariant was
process-lifetime-only.

**Fix (in `sched/onnode.go`).** `sessionFor(task)` — the exact seam `onStart`
already uses for the gate — now restores sessions from the durable journal on
a registry miss (`rebuildSessionsForTask`): it reads the task's run journal
(`store.Events`, the same read-only source `BindOnNodeSession` writes), takes
every `ONNODE.MANIFEST` row whose session id has no later `ONNODE.TEARDOWN`
row on that task (a torn-down session stays forgotten, matching no-restart
semantics), validates the manifest, re-verifies every required binding lease
via `store.ResolveLease` (term/epoch/state), and registers the session. A
restore that finds a binding lease already gone/released/revoked/expired
journals a best-effort `ONNODE.RESTORE` note (dedupe `onnode:restore:<sid>`)
recording the incomplete binding set.

Registration is unconditional for a journaled, not-torn-down manifest — the
rebuilt session then flows through the existing `onStart` gate, so the *gate*
(not the rebuild) is the enforcement point and post-restart behavior is
identical to no-restart behavior:

- binding lease released/revoked/expired between restore and Start → the gate
  refuses (`ErrOnNodeIncomplete`), the job stays leased, `ONNODE.REJECTED` is
  journaled; and because the session is registered, `TeardownOnNodeSession`
  through the restarted coordinator still releases whatever survived (a pure
  "drop at boot" would instead leak the surviving holds and would re-open the
  finding's harm: a dropped session's Start would proceed ungated);
- all bindings held → Start proceeds normally;
- no `ONNODE.MANIFEST` rows → no gate, plain jobs unchanged (no regression).

`BindOnNodeSession` also restores before judging idempotency, so a re-bind of
the identical manifest after a restart is still the tolerated idempotent
re-bind (re-verify, no re-issue, no duplicate journal row).

**Restart-mechanics note (residual).** The store exposes run journals only
per task id (`Events`/`EventsPage`) and leases only per id (`ResolveLease`,
`ResolveLeaseEntity`); there is no exported by-type event or task
enumeration, so a *boot-time full-journal scan* is not implementable without a
store change (store is read-only this wave). The restore therefore runs on
demand at the first session lookup for a task — i.e. at the first Start after
restart, before the gate evaluates — which yields the same observable gate
behavior the finding requires. Residual gaps of the same root cause (to be
closed by a durable session/event enumeration seam or the README's future
store-manifest row): phase-verify / teardown-by-session-id and Phase-8
drain session closure on a restarted coordinator that has seen no Start yet
cannot find sessions by session id / node without enumeration.

## FNDW10-02 (MINOR) — `BindOnNodeSession`'s `ErrLeaseConflict` tolerance is now conditional

**Before.** On `ErrLeaseConflict` the bind skipped issuance and accepted
whatever `ResolveLease` reported as held — a manifest naming a lease id held
by a *different* entity/capability/holder silently passed "binding verified".

**Fix (in `sched/onnode.go`).** Idempotency is now decided before any lease is
issued (`rebindIfKnown`): a session this coordinator already holds (bound in
process, or restored from the journal per FNDW10-01) may only be re-bound with
the *identical* canonical manifest — that re-bind re-verifies every required
binding still holds and journals nothing new; a different manifest or a
different job under the same session id is refused with the new
`ErrOnNodeBindingConflict` (one manifest per session id is durable via the
journal dedupe key; overwriting the registered view would silently diverge the
in-memory gate from the journaled record). For a session that is NOT known,
any `ErrLeaseConflict` is resolved (`conflictingLease`) and:

- the colliding row is **held** → refuse `ErrOnNodeBindingConflict`: the
  session never issued it, so it belongs to another holder; the store's
  read-only row surface (entity via `ResolveLeaseEntity`, term/epoch/held via
  `ResolveLease`) is compared for a precise refusal (different object →
  object mismatch; stale fence → adequacy refusal) and the coordinator's
  registry is the holder/capability record the row does not expose;
- the colliding row is **not held** (released/revoked/expired) → the conflict
  is tolerated only so the existing held re-check refuses with
  `ErrOnNodeIncomplete` — a terminal lease can never be re-verified, exactly
  like re-binding a torn-down session (existing semantics preserved).

## Tests (all in `sched/onnode_test.go`, internal package)

| Test | Claim |
|---|---|
| `TestOnNodeRestartGateRefusesReleasedBinding` | bind → restart → restore keeps the session → one binding lease released → Start refused `ErrOnNodeIncomplete`, job stays leased, `ONNODE.REJECTED` journaled, no spurious restore note |
| `TestOnNodeRestartAllowsStartWhenBindingsHeld` | restart with all bindings held → Start runs; manifest row not duplicated |
| `TestOnNodeRestartWithoutManifestsIsUnchanged` | restart over a store with no ONNODE rows → plain Start unchanged (no gate regression) |
| `TestOnNodeRestartDoesNotRestoreTornDownSessions` | teardown before restart → session not restored; Start ungated (parity with no-restart) |
| `TestOnNodeRestartRestoresDegradedSessionWithNote` | binding revoked before restart → session restored, `ONNODE.RESTORE` note journaled, Start refused, teardown through restarted coordinator releases the surviving hold exactly once |
| `TestOnNodeRestartIdempotentRebindTolerates` | identical re-bind after restart (restore path) → nil, no duplicate manifest row, leases intact |
| `TestOnNodeIdempotentRebindToleratesAndReVerifies` | in-process identical re-bind tolerates; re-bind after a revocation refuses `ErrOnNodeIncomplete` (re-verify, not paper-over) |
| `TestOnNodeConflictDifferentObjectRefused` | a second session naming session 1's held lease id for a different object → `ErrOnNodeBindingConflict`, nothing bound, session 1 untouched |
| `TestOnNodeConflictDifferentHolderSameObjectRefused` | a second session reusing the held lease id for the same object (different holder/capability) → `ErrOnNodeBindingConflict` |
| `TestOnNodeRebindDifferentManifestRefused` | same session id with a different manifest → `ErrOnNodeBindingConflict`, registered manifest unchanged |

Existing 6 onnode tests (valid activation, incomplete set never activates,
inference-implies-export, shape refusals, generation invalidation, teardown
exactly-once + journal replay incl. re-bind-after-teardown `ErrOnNodeIncomplete`)
all still pass unchanged.

## Verification (recorded here)

- `GOTOOLCHAIN=auto go test -count=1 -run 'TestOnNode|TestFNDW10|TestRebuild|TestBind' ./sched/` → `ok`, exit 0 (`fndw10-tests.exit/.stdout`).
- `GOTOOLCHAIN=auto go vet ./sched/` → exit 0 (`fndw10-vet.exit/.stdout`).
- `go test -race -count=1 -run 'TestOnNode|TestFNDW10' ./sched/` → `ok`, exit 0 (`fndw10-race.exit/.stdout`).
- Full suite `GOTOOLCHAIN=auto go test -count=1 ./sched/` → `ok`, 22.1s, exit 0 (`fndw10-fullsuite.exit/.stdout`) — includes the Phase-8 drain suite
  (`TestDrainClosesOnNodeSession…`, `TestDrainRestartReconciles…`) and the
  Phase-7 evidence-feed tests; no flake observed.
- `gofmt -l sched/onnode.go sched/onnode_test.go` → clean.

## Interactions respected

- **Drain packet (Phase 8):** `BindOnNodeSession`'s drained-node refusal
  (`drainingNode`) is untouched and still precedes everything; `drain.go`
  teardown/`sessionsOnNodeLocked` semantics and `DrainStatus` counts are
  unchanged; drain tests green. Registry restores make a later drain able to
  close restored sessions exactly as before (same code path).
- **Phase-7 evidence feed / ops HTTP / store:** no edits outside the two owned
  files; store authority (`authority.go`) read-only — the lease-row compare in
  `conflictingLease` uses only the existing read seams.
- No git commits; no live devices; camera feeds remain fakes (fixed clock,
  journal-backed store).
