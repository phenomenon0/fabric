# FNDW11-02 repair — on-Start session restore fails closed (sched/onnode.go)

Follow-on to the onnode store-seams wave. Repo @ `70959ff` + in-tree edits
(drain repair agent edits `sched/drain.go` concurrently; untouched). Finding
source: `docs/evidence/phase11-review/findings-wave11-2026-09-06.md` FNDW11-02.
Owner scope: `sched/onnode.go` + `sched/onnode_test.go` only; store/ read-only;
no git ops.

## Finding
The on-Start demand restore failed open: a run-journal read error or a
`ONNODE.MANIFEST` decode error was logged and skipped, `sessionFor` returned
not-found, and the Start gate silently no-op'ed — Start proceeded unguarded
even though a bound manifest row existed. (Lease death between restore and the
gate was already caught — the gate re-verifies at Start.)

## Fix (fail closed)
- New sentinel `ErrOnNodeSessionNotEstablished` — distinct from
  `ErrOnNodeIncomplete` (binding-missing): every binding lease may still be
  held, but the session itself could not be established.
- `OnNodeManifest.RestoreFailed string` (`json:"-"`, internal, never
  serialized / never a bind input) carries the cause; `verifyBindingsHeld`
  refuses on it first, so the existing `onStart` gate (coordinator.go,
  read-only) turns the failure into the usual refusal: the job stays leased
  and an `ONNODE.REJECTED` row is journaled (best effort) whose reason names
  the restore failure.
- `rebuildSessionsForTask` now returns an error and fails closed instead of
  logging-and-skipping: a task-journal read failure, a journaled MANIFEST row
  that does not decode, or one that decodes but fails validation (a manifest
  validated at bind cannot fail later unless the row is corrupt) is returned.
  `sessionFor` turns that error into a restore-failed session
  (`restoreFailedSession`, returned not registered) so the gate refuses.
  `BindOnNodeSession` wraps the same failure (a bind cannot judge idempotency
  against an unreadable job journal).
- The eager boot-restore path surfaces loudly too: a bound/restored row with
  no establishable manifest in the task journal is logged at error level; the
  per-task fallback remains the Start-time fail-closed net for both the eager
  and the demand paths.

## Tests (`sched/onnode_test.go`, `TestFNDW11*`)
- `TestFNDW11OnNodeCorruptManifestRefusesStart`: a journaled MANIFEST whose
  payload is not JSON (AppendRunEvent validates metadata, not payload shape)
  → Start refused `ErrOnNodeSessionNotEstablished`, reason names the decode
  failure, job stays `leased`, `ONNODE.REJECTED` reason names the restore
  failure; a healthy leased job on the same store still starts (no gate
  regression).
- `TestFNDW11OnNodeRestoreReadErrorRefusesStart`: session bound in lifetime A,
  store handle dies, fresh coordinator over the dead handle → every restore
  read errors → Start refused `ErrOnNodeSessionNotEstablished` (reason names
  the restore failure); the job is verified `leased` (never `running`) through
  a second handle reopened over the same journal at a fresh term.

Healthy rows unchanged-green: all prior onnode/FNDW10/seams tests pass
(all-held Start allowed, released-meanwhile refused, torn-down not restored,
no-manifest no-regression, boot restore, drain close, etc.).

## Verification (recorded here; all exit 0)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/` (full, incl. concurrent drain
  repairs) → `ok`, 19.9s (`fndw11-fullsuite.{stdout,exit}`).
- `GOTOOLCHAIN=auto go vet ./sched/` → clean (`fndw11-vet.{stdout,exit}`).
- `go test -race -count=1 -run 'TestOnNode|TestFNDW10|TestSeams|TestFNDW11'
  ./sched/` → `ok` (`fndw11-race.{stdout,exit}`).
- sanity `go build ./cmd/fabricd/` → exit 0 (`fndw11-build.{stdout,exit}`).
- `gofmt -l sched/onnode.go sched/onnode_test.go` → clean.
