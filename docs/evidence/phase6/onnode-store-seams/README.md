# Store read/enumeration seams for on-node session residuals (schema rev 5)

Residual packet (integrator-authorized). Repo @ `70959ff`, worktree clean;
ownership store/ only; no git ops. Consumers (sched restore/teardown,
registry identity, drain-closure) land in a later wave — this packet ships the
seams + tests only.

## Schema rev 5 (4 → 5)

New journal table `onnode_sessions` (schema.sql + migrate.go idempotent CREATE;
appended to store/journal.go `journalTables` — rows ride journal/checkpoints/
StateDigest; caller clock; no unprotected writes): task_id, session_id, state
CHECK IN (bound, restored, torn-down, closed), updated_at_ms; PK
(task_id, session_id). State tokens mirror the sched/onnode vocabulary
(ONNODE.MANIFEST → bound, ONNODE.RESTORE → restored, ONNODE.TEARDOWN →
torn-down; `closed` is the drain/closure terminal). `CurrentSchemaRevision`
4 → 5; the FNDW9-04 shape gate adds "missing revision-5 tables:
onnode_sessions" so rev-4 projections refuse with ErrSchemaMigrationRequired
naming exactly what is missing.

## Store API

- **EventsByType(task *string, typePrefix string, after *EventCursor, limit)
  ([]TypedEvent, more, error)** — enumerates task_events rows whose type starts
  with the prefix, ordered by seq within a task; per-task reads stay indexed on
  the primary key (the hot path — no full-table scan for one task's rows);
  task=nil is a bounded boot-time walk ordered by (task_id, seq) with an
  explicit (task, seq) cursor. (No extra index: the global walk is a boot scan,
  and per-task reads are already keyed; documented tradeoff.)
- **RecordOnNodeSession(now, taskID, sessionID, state) error** — journaled
  per-session state row; legal transitions bound → restored/torn-down/closed,
  restored → torn-down/closed; torn-down and closed are terminal (illegal
  transitions → ErrOnNodeSessionTransition; unsafe ids/states refused; local
  stores refused with ErrOnNodeRequiresJournal).
- **ListOnNodeSessions(states []string, after *OnNodeSessionKey, limit)
  (OnNodeSessionPage, error)** — ordered by (task_id, session_id), state
  filter, (task, session) cursor.
- **ScanOnNodeSessionsFromJournal(filter []string) ([]OnNodeSessionRow, error)**
  — eager boot scan that derives per-session state from ONNODE.* task_events
  rows a PRIOR store handle wrote (bound from ONNODE.MANIFEST, restored from a
  later ONNODE.RESTORE, torn-down from ONNODE.TEARDOWN), mirroring
  sched/onnode.go rebuildSessionsForTask: a torn-down session is never listed
  as bound/restored; state filter optional. Read-only bounded walk over ONNODE
  rows only (no full-stream JSON parse per task).
- **GetLease(id) (Lease, error)** and **ListLeases(states, after, limit)
  ([]Lease, more, error)** — full-row lease reads. holder/capability/entity
  ARE stored columns on `leases` (schema rev 3), so the FNDW10-02 collision
  compare can be row-based; no schema change or backfill was needed. (If a
  lease lacked those columns, this seam would return only what is stored and
  document the registry-side identity; not applicable here.)

## Tests (store/onnode_test.go, 6 functions)

Event enumeration ordering + paging (per-task pages with (task, seq) cursor;
global boot walk ordered by task/seq with prefix filter); session-state
transition rules (terminal torn-down/closed, illegal re-restore, unknown state
and unsafe ids refused, state-filtered + ordered enumeration); boot scan sees
manifest/teardown/restore rows written by a PRIOR store handle and applies the
sched vocabulary (torn-down excluded from active, RESTORE note attaches
restored); full-row lease seam (holder/capability/entity/grant ids round-trip;
active/released state filters; ordering); session rows + digest survive
fresh-DB replay and checkpoint RecoverToStore identically; shape gate wording
for rev-4 DBs (message names exactly "missing revision-5 tables:
onnode_sessions", never claims rev-3/rev-4 tables missing; head untouched);
rev-5 opens clean.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | exit 0 | onnode-store-seams-full-test.{stdout,stderr,exit} |
| `GOTOOLCHAIN=auto go vet ./store/` | exit 0 | onnode-store-seams-vet.{stdout,stderr,exit} |
| `go test -count=1 -v -run 'TestEventsByType\|TestOnNode\|TestBootScan\|TestLeaseFullRow\|TestEvidenceSchemaRevision5' ./store/` | exit 0 (6/6) | onnode-store-seams-new-tests.{stdout,stderr,exit} |
| `go test -race -count=1 -run 'TestEventsByType\|TestOnNode\|TestBootScan\|TestLeaseFullRow\|TestEvidenceSchemaRevision5\|TestCheckpoint\|TestRecover' ./store/` | exit 0 | onnode-store-seams-race.{stdout,stderr,exit} |
| sanity: `go build ./sched/` | exit 0 | onnode-store-seams-sched-build.{stdout,stderr,exit} |

## What the sched consumer wave should call

- At boot: eager scan — `ListOnNodeSessions(["bound","restored"])` for
  journaled state rows; fall back to `ScanOnNodeSessionsFromJournal(["bound",
  "restored"])` (or first, for legacy rows written by pre-rev-5 handles) and
  register each row with the session registry; use `EventsByType(&task,
  "ONNODE.", …)` per task for bounded demand-driven refresh instead of
  `Events(task, 0)` full-journal reads.
- On bind/teardown/restore/drain-close: after appending the ONNODE.* event row
  via AppendRunEvent, call `RecordOnNodeSession(task, sessionID, state)` so the
  (task, session) state row stays authoritative and enumeration never needs
  payload parsing.
- Teardown/phase-verify/drain-closure addressing pre-restart sessions: look up
  by id through the boot-registered rows (state bound/restored), then resolve
  each binding lease with the row-based `GetLease`/`ResolveLease` seam (holder/
  capability identity now from the lease row, not the registry).
