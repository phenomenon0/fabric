# On-node session store-seams consumer wave (sched; FNDW10-01/02 close-out)

Consumer packet over the store rev-5 seams (`store/onnode.go`: session state
rows + by-type event enumeration; `store/authority.go` `GetLease` full-row
reads). Repo @ `70959ff` with the store agent's rev-5 seams in the working
tree (store read-only this packet). Owner scope: `sched/onnode.go` +
`sched/onnode_test.go` only, plus this evidence section. No git ops.

The seams README (`../onnode-store-seams/README.md`) prescribes what the sched
consumer should call; this packet implements it.

## What changed (all in `sched/onnode.go`)

### 1. Eager boot restore (FNDW10-01)
`ensureRestored(now)` runs once per coordinator lifetime under a dedicated
`restoreMu` and registers every durable bound/restored session row
(`ListOnNodeSessions(["bound","restored"])`, paged) plus every legacy row the
boot scan derives from `ONNODE.*` task_events rows written by a pre-rev-5
handle that never called `RecordOnNodeSession`
(`ScanOnNodeSessionsFromJournal(["bound","restored"])`). It is invoked from
every registry entry point — `allSessions()` (drain closure, status, the
Start gate's lookup), `sessionFor`, `BindOnNodeSession`, `TeardownOnNodeSession`,
`PhaseVerify` — so a restarted coordinator that never sees a Start still has
its pre-restart sessions present for teardown, phase verify and drain closure.
Each restored session re-verifies every required binding lease; a restore that
finds a binding gone/not-held journals the best-effort `ONNODE.RESTORE` note
and moves the state row to `restored`, and the session is registered either
way so the existing on-Start gate (the single enforcement point) refuses a
Start whose binding set is incomplete. The demand-driven per-task journal
rebuild remains as the fallback for the window after the boot restore
(sessions bound by another handle whose rows appeared later); it now reads
bounded per-task pages through `EventsByType(&task, "ONNODE.", …)` instead of
materializing the whole task journal.

### 2. Row-authoritative lifecycle
Every ONNODE.* event append is paired with `RecordOnNodeSession`:
- bind (new session): MANIFEST event → row `bound`. A terminal
  (torn-down/closed) row under a reused session id makes the store refuse the
  transition — an internal invariant violation: the bind refuses, nothing is
  registered, the manifest row is not duplicated (journal dedupe), and the
  leases the bind had just issued are released exactly once
  (`releaseIssuedLeases`) so the refusal leaves no held holds behind.
- degraded restore: RESTORE note → row `restored` (a repeated
  already-restored transition from a second boot is the idempotent repeat and
  is logged, not fatal).
- teardown: TEARDOWN event → row `torn-down`, recorded even when the job
  lease is gone and no TEARDOWN event could be fenced; a transition refusal
  there is logged (releases and the journal row are already done) and the
  session is forgotten either way, preserving exactly-once teardown.

### 3. Session-id addressing (teardown/phase-verify/drain of pre-restart sessions)
`TeardownOnNodeSession(sessionID)` and `PhaseVerify(sessionID, …)` call
`ensureRestored` first and, on a registry miss, resolve the session by id from
the journaled bound/restored rows (`findSessionRow` over `ListOnNodeSessions`
+ `resolveSessionForID` restoring the manifest from the task journal) — a
session that never saw a Start in this lifetime can still be torn down/closed
and phase-verified. Drain closure benefits automatically: after the boot
restore, `sessionsOnNodeLocked` (drain.go) finds pre-restart sessions in
`allSessions()` and closes them exactly as post-restart ones.

### 4. Row-based conflict compare (FNDW10-02 refinement)
`conflictingLease` now reads the colliding row via `GetLease`
(holder/capability/entity are columns): not active/expired → tolerated so the
held re-check refuses with `ErrOnNodeIncomplete`; active but entity,
capability or holder (`coordinator:<session>`) differs, or the fence is older
than the requested term/epoch → `ErrOnNodeBindingConflict` with the row-backed
reason; active and this session's own identity on every field → tolerated:
that is this session's own prior issuance from a bind that crashed between
issuing leases and journaling the manifest, so the bind resumes (a case the
previous registry-inference compare refused). Only when the row is somehow
absent (`ErrLeaseNotFound`) does it fall back to resolve + registry inference.

## Tests (sched/onnode_test.go; 9 new + 25 total under the packet's run filter)

| Test | Claim |
|---|---|
| `TestSeamsBootRestorePresentsSessionsWithoutStart` | bind in one coordinator lifetime → fresh coordinator over the same store lists/registers the session at first registry read, no Start; Start then flows normally |
| `TestSeamsTeardownByIDAfterRestartNoStart` | a session id that never saw a Start is torn down by id through the restarted coordinator: 2 leases released, row torn-down, second teardown `ErrOnNodeNotBound` |
| `TestSeamsDrainClosesPreRestartSession` | a drain requested on the restarted coordinator closes the pre-restart session exactly once (`SessionsClosed 1`, `LeasesReleased 2`); another step releases nothing |
| `TestSeamsLegacyJournalRowsRestoredAtBoot` | MANIFEST rows written without state rows (pre-rev-5 handle simulation) are restored via the derived journal scan; Start allowed |
| `TestSeamsLegacyTornDownRowNeverRestored` | a legacy MANIFEST+TEARDOWN pair never comes back |
| `TestSeamsCrashedPartialBindResumesRowBased` | leases this session itself issued in a crashed partial bind (holder match, no manifest) are recognized row-based and the bind resumes |
| `TestSeamsTerminalSessionIdRebindRefused` | re-binding a torn-down session id (even with fresh lease ids) refuses, nothing registered/journaled anew, issued leases released |
| `TestSeamsPhaseVerifyByIDAfterRestart` | phase verify resolves by id after a restart and keeps generation/expiry/unknown semantics |
| `TestSeamsStateRowsTrackLifecycle` | bind → bound; idempotent re-bind leaves one bound row; degraded restore → restored; teardown → torn-down (terminal) |

All 16 prior onnode/FNDW10 tests pass unchanged, including the restart gate
tests (released-meanwhile refused, all-held allowed, torn-down not restored,
no-manifest no-regression) and the row-based FNDW10-02 conflict tests (now
with holder/capability/entity from the row).

## Verification (recorded here)

- `GOTOOLCHAIN=auto go test -count=1 ./sched/` (full suite incl. Phase-8
  drain tests and Phase-7 evidence feed) → `ok`, 22.4s, exit 0
  (`seams-fullsuite.stdout/.exit`).
- `GOTOOLCHAIN=auto go vet ./sched/` → exit 0 (`seams-vet.stdout/.exit`).
- `go test -race -count=1 -run 'TestOnNode|TestFNDW10|TestSeams' ./sched/` →
  `ok`, 15.3s, exit 0 (`seams-race.stdout/.exit`).
- sanity `go build ./cmd/fabricd/ ./cmd/fabric-worker/` → exit 0
  (`seams-build.stdout/.exit`).
- `gofmt -l sched/onnode.go sched/onnode_test.go` → clean.

## Interactions respected

- store/ read-only: only the rev-5 seams are consumed, never modified.
- Drain (Phase 8, drain.go) untouched: its session closure path benefits from
  the boot restore without any drain edit (drain test `TestDrainRestart…` and
  closure tests green).
- The cmd/fabricd binary restart e2e (`cmd/fabricd/onnode_restart_e2e_test.go`,
  another agent's file) compiles against the unchanged sched API
  (`go vet ./cmd/fabricd/` exit 0 at the time of writing).
- No git commits; fixed-clock journal-backed tests only.
