# FNDW4-04 repair — bounded gate waits for every broker operation

Source finding: `docs/evidence/phase4-review/findings-wave4-2026-09-05.md`
FNDW4-04 (MINOR): the fair FIFO gate's bounded-wait guarantee covered only the
ctx-carrying lifecycle admissions; the six legacy public ops queued with
`context.Background()` and their waiters were unbounded.

## Fix

**`resourcebroker/broker.go`** — every exported method that can block on the
gate now has a ctx-accepting variant; the pre-gate signatures remain as thin
wrappers that delegate with `context.Background()` and document the unbounded
caveat on each wrapper:

| Legacy method (wrapper, unbounded) | Ctx variant (bounded wait) |
|---|---|
| `Acquire` | `AcquireContext(ctx, r)` |
| `RequireReconcile` | `RequireReconcileContext(ctx, device, required)` |
| `BindResidentAuthority` | `BindResidentAuthorityContext(ctx, device, authority)` |
| `MarkUncertain` | `MarkUncertainContext(ctx, device)` |
| `Evictable` | `EvictableContext(ctx, device)` |
| `ReconcileResidentSet` | `ReconcileResidentSetContext(ctx, device, residents)` |

A variant whose context ends while queued returns the gate's `*WaitError`
(wrapping `ctx.Err`, with queue position at departure) and touches no ledger
state; an already-ended context never queues (`Position: -1`). A
`ReconcileResidentSetContext` bound expiry does NOT apply the observation —
callers can distinguish "gate busy" from a genuine refused reconcile by
`errors.Is(err, context.DeadlineExceeded|Canceled)`.

**`resourcebroker/gate.go`** — package doc now states the scope of the
bounded-wait property: it applies to ctx-carrying callers; the legacy wrappers
still wait unbounded (FIFO order preserved) and the variants are preferred
wherever a bound exists.

**`adapters/llamaswap/llamaswap.go`** (`refreshLocked`) — broker reconcile and
uncertainty marks now go through `ReconcileResidentSetContext` /
`MarkUncertainContext` with their own probe-sized bound (derived from the
caller context, not a share of the fetch probe's spent budget), so a busy host
gate cannot wedge the refresh ticker. A gate-wait expiry on reconcile is
reported distinctly ("host resource gate") and does NOT drop loaded claims or
mark uncertain (the observation was never applied; claims rest on the last
successful reconcile); a genuine reconcile refusal still drops claims and
republishes cold.

**`adapters/resourcebroker/resourcebroker.go`** — the `host.resource` handler
threads its caller context into `handle`, and ACQUIRE/RECONCILE use
`AcquireContext`/`ReconcileResidentSetContext`; `brokerError` classifies a
gate-wait expiry (ctx deadline/cancel) as retryable `ADMISSION_REJECTED`
instead of a schema error. Startup binds (`BindResidentAuthority`,
`RequireReconcile` in `newAdapter`) intentionally stay on the documented
unbounded wrappers: registration happens before serving and never contends.

## Tests added (`resourcebroker/gate_ctx_test.go`)

- `TestCtxVariantOpLeavesQueueOnCancelWithoutOvertakingFIFOHead` — a blocked
  ctx-bounded acquire and a queued ctx-bounded evict query behind a wedged
  lifecycle holder: `Waiters()` diagnostics reflect both (kind, id, position,
  deadline); cancelling the later arrival returns promptly with a `WaitError`
  at its position and does not overtake the FIFO head; cancelling the head
  leaves the queue drained; the cancelled ops mutate nothing.
- `TestCtxVariantsMatchTheirLegacyWrappers` — conservative-mode gating,
  authority conflict, adopt-resident and evictable behaviour identical via the
  ctx variants; legacy wrappers remain callable on the same broker.
- `TestPreExpiredCtxVariantMutatesNothing` — pre-expired context returns
  `WaitError{Position:-1}` and changes nothing.
- `TestCtxBoundReconcileExpiryDoesNotApplyObservation` — a reconcile whose
  bound expires while queued does not apply its observation.

## Commands and exit codes

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto go test -count=1 ./resourcebroker/... ./adapters/llamaswap/... ./adapters/resourcebroker/...` | 0 |
| Vet | `GOTOOLCHAIN=auto go vet ./resourcebroker/ ./adapters/llamaswap/ ./adapters/resourcebroker/` | 0 |
| Race (new tests) | `go test -race -count=1 -run 'TestCtx\|…' ./resourcebroker/ ./adapters/llamaswap/` | 0 (~2.8 s) |
| Race (full, 3 pkgs) | `go test -race -count=1 ./resourcebroker/ ./adapters/llamaswap/ ./adapters/resourcebroker/` | 0 (~5.6 s) |
| gofmt | `gofmt -l resourcebroker/ adapters/llamaswap/ adapters/resourcebroker/` | clean |

Logs: `fndw4-tests.stdout`, `fndw4-vet.stdout`, `fndw4-race-new.stdout`,
`fndw4-race-full.stdout` in this directory. `./...` not run (concurrent
agents); note: during this repair a concurrent agent's in-flight `store/` edit
transiently broke the module build; verification above was re-run after it
landed.

## Files changed (this repair)

- `resourcebroker/broker.go`, `resourcebroker/gate.go`,
  `adapters/llamaswap/llamaswap.go`, `adapters/resourcebroker/resourcebroker.go`
- `resourcebroker/gate_ctx_test.go` (new)
- `docs/evidence/phase4/fndw4/` (this section + logs)

## Remaining caveat (documented, not changed)

The six legacy wrappers (no ctx) still wait unbounded; the adapter paths that
can block at runtime now all use bounded ctx variants. A genuinely stuck gate
*holder* (a backend that ignores its context inside observe/unload) still
strands queued waiters — ctx bounds let waiters leave; they cannot evict a
non-cooperative holder.
