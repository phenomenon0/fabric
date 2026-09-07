# FNDW11-03 / FNDW11-04 repair — evidence engine

Wave-11-review repairs in `resourcebroker/evidence/` (engine + tests +
evidence dir). Repo @ `70959ff`. `store/`, `sched/`, `adapters/`, `cmd/*`
READ-ONLY — no edits there. No git ops.

## FNDW11-03 — durable append + in-memory apply are now one atomic step

**Finding:** `Record` appended to the store outside the engine lock and applied
to memory later, so two concurrent Records could invert the in-memory EWMA
order relative to the durable log order (live scoring diverging from what a
Rebuild would produce).

**Fix (`evidence.go`):** `Record` now holds the engine lock across the durable
append AND the in-memory apply (`applyLocked`); the memory-only path does the
same under one lock (its previous split had the same inversion hazard). Memory
order therefore always equals durable sequence order; a failed append still
applies nothing (memory is never ahead of the durable log). `apply` (used by
`Rebuild`'s per-event replay) locks; `applyLocked` assumes the lock.

**Tests (`fndw11_test.go`):**
- `TestConcurrentDurableRecordsKeepMemoryAndDurableOrder` — 16 goroutines × 4
  mixed success/failure records over two keys on one durable engine; asserts
  per-key in-memory reconstruction is strictly ascending by durable seq and
  matches the durable rows field-for-field, and that a fresh `Rebuild` from the
  same store reproduces the same summary.
- `TestDurableRecordApplyOrderMatchesSequentialReplay` — a sequential
  success/failure interleave on the durable engine yields the exact EWMA of the
  same sequence through the memory-only engine.

## FNDW11-04 — arm intent persists across restart; gate disarm is surfaced

**Finding:** `active`/`compares` are memory-only; after a coordinator restart
the gate silently disarms and the operator cannot re-arm until new windows
record (safe direction, invisible to an armed operator).

**Fix (engine-owned journal, no store edits):** `Config.ArmJournal string`
(`arm.go`) — an append-only JSON-lines journal of operator
`Activate`/`Deactivate` transitions, caller-clock stamped (`recorded_at_ms` from
the engine's injectable clock), fsynced per marker, read at construction.
Deliberately not an `evidence_events` row: that table's `kind` CHECK admits
only the five outcome tokens, so an `'arm'` sentinel would require a store
change; a separate engine-owned journal keeps arm state out of the outcome
stream without editing the store.

- `Activate` appends the `arm` marker before flipping (a journal write failure
  fails the arm — an arm the engine cannot remember is unreliable).
  `Deactivate` appends `disarm` (best-effort; disabling must never fail).
- `New` reads the journal; a persisted `arm` with no later `disarm` sets
  `armedBeforeRestart`.
- `Status` gains `ArmJournaled`, `ArmedBeforeRestart`, `Note`
  ("armed-before-restart: the gate silently disarmed … needs re-arm after a
  comparison window records" when a persisted arm exists but the engine is
  inactive); `Explanation` gains the same note via `ArmNote`.
- No arm journal (empty `ArmJournal`) keeps the historical in-memory behavior.

**Tests:**
- `TestArmStateSurvivesRestartAndNeedsRearm` — arm on engine 1 → journal
  written; fresh engine over the same durable store + journal reports inactive,
  `ArmedBeforeRestart`, note in `Status` and `Explain`; re-arm still requires a
  comparison window (`ErrNoComparisonWindow`) and then succeeds.
- `TestDisarmStatePersistsAcrossRestart` — operator disables before restart;
  the next engine reports a clean inactive gate (no armed-before-restart).
- `TestNoArmJournalKeepsHistoricalInMemoryBehavior` — no journal: historical
  per-process arm semantics unchanged.

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Tests | `GOTOOLCHAIN=auto go test -count=1 ./resourcebroker/... ./adapters/llamaswap/...` | 0 (`fndw11-tests.stdout`) |
| Vet | `GOTOOLCHAIN=auto go vet ./resourcebroker/evidence/` | 0 (`fndw11-vet.stdout`) |
| Race (new tests) | `go test -race -run 'TestConcurrentDurableRecords\|TestDurableRecordApplyOrder\|TestArmStateSurvives\|TestDisarmStatePersists\|TestNoArmJournal' ./resourcebroker/evidence/` | 0, ~3.7 s (`fndw11-race.stdout`) |
| Format | `gofmt -l resourcebroker/evidence/` | clean |

Review-time note: a concurrent agent's in-flight `sched/onnode.go` edit
transiently broke the module build mid-packet; the runs above were re-executed
after it settled (sched was not touched by this packet).

## Deferred integration (documented)

Production arm persistence needs the future `cmd` wiring to set
`Config.ArmJournal` to a stable path next to the evidence store; empty keeps
the historical behavior until then.
