# Store durability for provider-outcome evidence (schema rev 4)

Residual packet (integrator-authorized). Repo @ `38cfe6b`; ownership store/
only; no git ops. Gives the in-memory broker evidence engine
(`resourcebroker/evidence`, docs/evidence/phase7/README.md required-change
note 3) a durable append-only keyed event table.

## Schema rev 4 (3 → 4)

New journal table `evidence_events` (schema.sql + migrate.go idempotent CREATE
IF NOT EXISTS + `evidence_events_key_seq` index; appended to store/journal.go
`journalTables`, so rows ride the same journal, checkpoints and StateDigest;
no unprotected writes). Append-only by design — no update/delete/revoke path.
Columns: seq (global monotonic, assigned MAX(seq)+1 inside the journaled
transaction), term (journal term of the recording transition), provider,
capability, model, runtime (the Key bucket), kind CHECK IN
success/failure/user_cancel/approval_wait/dependency_wait (mirrors
evidence.OutcomeKind.String(); wait/cancel kinds are recorded for audit, never
provider outcomes), latency_ms ≥ 0, pressure REAL NULL=unknown (broker NaN →
NULL), code (short safe classifier), policy_version, recorded_at_ms (the
CALLER's clock — the store never reads a wall clock). `CurrentSchemaRevision`
3 → 4; the FNDW9-04 shape gate enumerates a new "missing revision-4 tables:
evidence_events" group, so pre-rev-4 projections refuse with
`ErrSchemaMigrationRequired` naming exactly what is missing.

## Store API (journaled; refuse on local stores with ErrEvidenceRequiresJournal)

- `AppendEvidenceEvent(EvidenceEvent) (seq uint64, error)` — validates the key
  fields against the evidence engine's safe alphabet + runtime descriptor rule,
  the kind vocabulary, latency ≥ 0, pressure ∈ [0,1] or nil (NaN refused —
  callers map broker NaN to nil), code ≤ 32 safe chars, recorded_at ≥ 0; one
  journal transition; returns the global monotonic seq.
- `ReadEvidenceEvents(key, fromSeq, limit) (EvidencePage, error)` — ordered
  (seq), bounded page with NextSeq/More continuation (default limit 256).
- `EvidenceHead(key *EvidenceKey) (uint64, error)` — per-key or global (nil)
  highest recorded seq; 0 when empty.

## Tests (store/evidence_test.go, 5 functions)

Append/read ordering + paging (interleaved keys keep globally monotonic seq;
per-key page continuation and heads); invalid events and local-store refusal
(bad key chars, invalid runtime descriptor, unknown kind, negative latency,
pressure >1 / NaN, payload-y code → ErrEvidenceInvalid; nothing written);
journaled recovery — fresh-DB full replay AND checkpoint RecoverToStore
reconstruct identical event streams with equal StateDigest, sequences and
heads; append-only API surface (reflection asserts no exported
Update/Delete/Revoke/Prune/Clear-Evidence mutator; rows stable across reads);
shape-gate wording — a rev-3 canonical-shape projection refuses naming exactly
"missing revision-4 tables: evidence_events" (never claims rev-3 tables
missing), head untouched; rev-4 opens clean.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | exit 0 | store-durability-full-test.{stdout,stderr,exit} |
| `GOTOOLCHAIN=auto go vet ./store/` | exit 0 | store-durability-vet.{stdout,stderr,exit} |
| `go test -count=1 -v -run 'TestEvidence' ./store/` | exit 0 (5/5) | store-durability-new-tests.{stdout,stderr,exit} |
| `go test -race -count=1 -run 'TestEvidence\|TestFNDW9\|TestSchemaRevision3\|TestAuthority\|TestCheckpoint' ./store/` | exit 0 | store-durability-race.{stdout,stderr,exit} |

## What the broker consumer must call

- The broker/adapter evidence recorder (and its durable flush path) calls
  `AppendEvidenceEvent` per raw outcome: map `evidence.RecordInput` →
  `store.EvidenceEvent` (Key fields 1:1; kind via `OutcomeKind.String()`;
  `Latency` → `LatencyMS`; `Pressure` NaN → nil; `Code` verbatim;
  `PolicyVersion` from the engine's policy; `RecordedAtMS` from the caller's
  clock). The returned seq is the durable per-key/global cursor.
- Reconstruction/backfill reads `ReadEvidenceEvents(key, fromSeq, …)` in
  ascending order and maps rows back to `evidence.OutcomeRecord` (seq, at from
  RecordedAtMS, kind parsed via the String table, latency, pressure with nil →
  NaN, code); `EvidenceHead` seeds the cursor so restart resume = from last
  durable seq + 1. No payload field exists, so prompts/secrets/media can never
  enter the table (the broker's structural guard is preserved).
