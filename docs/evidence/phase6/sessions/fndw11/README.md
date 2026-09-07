# Wave-12 repairs — FNDW11-05/-06 (halgw session layer)

Date: work-packet at repo `github.com/phenomenon0/fabric` HEAD `70959ff` (+
in-tree store rev-5 seams; restart-e2e landed). Owner scope:
`adapters/halgw/` (session.go, session_route.go + tests) + this evidence
directory. `sched/`, `store/`, `cmd/*` read-only (concurrent owners; transient
sched edits observed mid-packet and cleared — re-verified at the end). No git
ops. Sources: docs/evidence/phase11-review/findings-wave11-2026-09-06.md
(FNDW11-05/-06).

## Finding → fix

### FNDW11-05 — MINOR — watchdog-stop authority bounded by the opener's honesty

The watchdog `OwnerPrincipalID` was caller-declared inside `session_spec`;
stop identity is the adapter/manager enforcer, so any opener naming
owner = enforcer could also stop. Fix: at `Open` the watchdog owner is now
**bound from the composition context** (`SessionManagerConfig.Enforcer`) — the
declared spec field is not trusted:

- a caller-declared owner that disagrees with the composition principal is
  **refused** at Open (`watchdog-not-independent`); a matching or absent
  declaration is **ignored and rebound** to the composition principal
  (documented on the check and in `Open`'s copy);
- only the composition principal can stop (`WatchdogStop` unchanged, already
  context-bound);
- with no enforcer configured (legacy/probe-only managers) the declared owner
  is used, documented.

`session.go:Open` (pre-lock refusal + lock-section rebind).

### FNDW11-06a — MINOR — registry recheck before the admission section

Frame previously rechecked the registry source generation *between* two lock
sections, so an advance in that gap could deliver one frame under the old
generation. Fix: the generation recheck now runs **inside the single frame
admission critical section** — registry `Verify`, stop decision and enqueue
share the manager lock (the registry read is local and lock-order safe), so a
source advance or a stop observed before admission refuses this frame and
nothing is delivered past it. The FNDW10-05 deterministic test was rewritten
for the single-section shape (frames admitted pre-stop; post-stop frames
refused); the concurrency stress stays under `-race`. `session.go:Frame`.

### FNDW11-06b — MINOR — recorder errors swallowed

`recordReceipt` now returns the recorder error and logs it loudly (via an
optional `SessionManagerConfig.Log`); the terminal ops (`FinalizeRecording`,
`ConsumerFailed`, `Disconnect`) propagate the failure to the caller instead of
returning silent success; internal expiry/invalidate paths keep the loud log.
`session.go:recordReceipt` + terminal ops.

## Tests (3 new, `session_fndw11_test.go`)

| Test | Asserts |
|---|---|
| `TestSSWatchdogOwnerBoundToCompositionPrincipalAtOpen` | composition principal enforcer-gw-1: caller-declared owner enforcer-halgw refused at Open; declared matching owner opens and only the composition principal can stop (non-composition caller refused) |
| `TestSSRecorderFailureSurfaces` | a failing recorder (`disk full`) surfaces on ConsumerFailed, FinalizeRecording and Disconnect instead of silent success |
| `TestSSFrameRechecksGenerationInsideAdmission` | frames under the current registry generation are admitted; after a source advance the next frame is refused (stale-source-generation) — the recheck and admission share the lock |

## Test commands and exit codes (recorded)

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -count=1 -timeout=180s ./adapters/halgw/...` | 0 (92 top-level tests; 3 new) |
| Vet | `GOTOOLCHAIN=auto go vet ./adapters/halgw/` | 0 |
| Race (session tests) | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -race -count=1 -timeout=300s -run 'TestSS\|TestSession' ./adapters/halgw/` | 0 (≈1.0 s) |
| fabricd build sanity | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go build ./cmd/fabricd/` | 0 |
| Format / whitespace | `gofmt -l adapters/halgw/`; `git diff --check` | clean |

Raw outputs: `fndw11-tests.stdout`, `fndw11-vet.stdout`, `fndw11-race.stdout`,
`fndw11-fabricd-build.stdout` in this directory.

## Files changed

- `adapters/halgw/session.go` (Open watchdog binding from context;
  `recordReceipt` error surfacing + optional logger; single-critical-section
  Frame with in-lock registry recheck).
- `adapters/halgw/session_fndw10_test.go` (frame-race test rewritten for the
  single-section shape), `adapters/halgw/session_fndw11_test.go` (new).
- This evidence directory.

## Residual notes

- FNDW11-01..-04/-07..-10 belong to other owners / are NOTE/verified items;
  FNDW11-01 (operator drain restart loss, sched) remains a tracked MAJOR for
  the sched agent.
