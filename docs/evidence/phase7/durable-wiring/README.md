# Phase 7 durable wiring — resourcebroker/evidence ↔ store evidence_events

Residual packet at `github.com/phenomenon0/fabric` @ `38cfe6b`. Scope:
`resourcebroker/evidence`, `adapters/llamaswap`, tests, this evidence dir.
`store/` was READ-ONLY (its agent finished): the engine was wired to the
existing public surface `store/evidence.go` (`AppendEvidenceEvent`,
`ReadEvidenceEvents`, `EvidenceHead`, schema rev 4 `evidence_events`), with no
store edits. No git ops; `./sched/...` tests not run (concurrent editor).

## Store API consumed (read-only, recorded precisely)

- `store.AppendEvidenceEvent(EvidenceEvent) (uint64, error)` — journaled,
  append-only, global monotonic `seq` (MAX+1 inside the tx); refuses on
  journal-less stores (`ErrEvidenceRequiresJournal`).
- `store.ReadEvidenceEvents(EvidenceKey, fromSeq, limit) EvidencePage` —
  per-key ascending `seq`, paged (`NextSeq`/`More`).
- `store.EvidenceHead(key *EvidenceKey) (uint64, error)` — global or per-key
  head.
- Row shape: `EvidenceKey{Provider,Capability,Model,Runtime}`, kind token,
  `latency_ms`, nullable `pressure`, short `code`, `policy_version`,
  `recorded_at_ms` (caller clock — the store never reads a wall clock).
  Validators mirror the engine's safe-alphabet rules.

## What was implemented

**`resourcebroker/evidence/durable.go`** (new) + edits to `evidence.go`:
- `Config.EvidenceStore *store.Store` — nil keeps today's in-memory engine
  (both paths tested). With a backend, `New` resumes the local seq cursor
  above `EvidenceHead(nil)`.
- `Record` maps `RecordInput` → `store.EvidenceEvent`: kind via
  `OutcomeKind.String()` (tokens equal the store constants), latency in whole
  ms, pressure NaN→NULL, short code, engine `PolicyVersion`, `RecordedAtMS`
  from the engine's injectable clock. Append policy: the durable row is
  written BEFORE the in-memory apply, so a failed append fails the Record
  loudly ("durable append failed; outcome not recorded") and leaves memory
  untouched — memory is never ahead of the durable log, no silent half-apply
  (documented in `durable.go`).
- `Rebuild(key)` pages `ReadEvidenceEvents` ascending per key and re-applies
  every stored event (reset bucket first ⇒ idempotent), reproducing the
  pre-restart buckets: same EWMA window, all-time counters, provenance
  cursors. Callers supply the key universe (their own advertised
  provider/contracts); no store key-list API exists, so the engine cannot
  discover keys on its own (documented limitation).
- `ErrNoDurableBackend` for `Rebuild` without a store.

**llamaswap** — no code change needed: `Config.Evidence` already carries the
`*evidence.Store` (whose Config now holds the durable backend), preserving the
same optional shape and the exactly-one-outcome-per-backend-call invariant.

## Tests (deterministic; temp-dir journal-backed stores, fixed clocks)

`resourcebroker/evidence/durable_test.go` (4):
- `TestDurableAppendWritesRowsAndReturnsStoreSeq` — rows visible per key with
  typed fields; returned seq is the store's global monotonic cursor; pressure
  NaN stored as NULL; ms latency; policy version; in-memory summary agrees.
- `TestRebuildAfterRestartMatchesPreRestartState` — fresh engine +
  `Rebuild` (twice, idempotent) reproduces summaries, EWMA, adjustment,
  Explain and provenance reconstruction exactly (whole-ms latencies).
- `TestDurableAppendFailureLeavesMemoryUntouched` — closed store ⇒ Record
  fails loudly; no new bucket, original bucket intact.
- `TestRebuildWithoutBackendIsRefused`.

`adapters/llamaswap/llamaswap_durable_test.go` (1):
- `TestDurableGenerateExactlyOneOutcomePerCallAndNoLeakage` — two real
  generations (success + 500 failure) via the actual `generate` handler write
  exactly two durable rows (kinds `success`/`failure`, policy v1); a restart
  rebuild reproduces the bucket (latency floored to whole ms, never larger);
  the prompt secret appears in no durable column or in-memory string.

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Tests | `GOTOOLCHAIN=auto go test -count=1 ./resourcebroker/... ./adapters/llamaswap/... ./adapters/resourcebroker/...` | 0 (`durable-tests.stdout`) |
| Vet | `GOTOOLCHAIN=auto go vet ./resourcebroker/... ./adapters/llamaswap/...` | 0 (`durable-vet.stdout`) |
| Race | `GOTOOLCHAIN=auto go test -race -count=1 ./resourcebroker/... ./adapters/llamaswap/` | 0, ~3 s (`durable-race.stdout`) |
| Format | `gofmt -l resourcebroker/ adapters/llamaswap/` | clean |

`./sched/...` and `./...` not run (concurrent agent on `sched/onnode.go`).

## Required integration elsewhere (not in scope)

1. **cmd/fabric-worker / cmd/fabricd**: the llamaswap adapter runs in the
   worker process, whose `fabric.Open` store is journal-less — durable appends
   there would be refused. Production wiring needs the worker to reach a
   journal-backed evidence sink (open its own local journal store, or ship
   outcomes to the coordinator's store over the bus), then construct the
   evidence engine with that store and call `Rebuild` per advertised
   provider/contract after startup.
2. Key universe: no store key-list API exists; whoever owns startup must know
   its keys (the worker's configured models/server) — documented in `Rebuild`.
3. `host.resource`/proto surfaces for operator read-back remain future work.

## Limitations

- In-memory EWMA window still bounded by `RingCapacity`; durable rows retain
  everything (all-time counters keep the 20-sample floor on rebuild).
- Milliseconds quantization of latency at the durable boundary.
- Durable append is synchronous on the record path; a wedged store fails
  records loudly rather than buffering (choice documented in `durable.go`).
