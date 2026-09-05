# Phase 2 durability — verified checkpoints, fresh-database recovery, staged import

Revision pointer: this evidence file is the layered record of the store-side Phase 2
waves, written at packet time and appended to across the integrator-authorized
follow-up, residuals, and Wave-3.5 repair waves. Per-wave statements such as "new
files only / no existing file edited" or "no git commits" describe the state at the
moment that wave ran; the integrator later wrapped the work in commits (reviewed
Wave-2 commit `3525592`, parent `f4b054c`), and authorized waves went on to edit
`store/journal.go`, `store/migrate.go`, `transitionlog/nats.go`,
`transitionlog/log.go`, and `cmd/fabricd/main.go` (delegation). The "Phase-1 freeze
fixtures unaffected (93/93)" claim belongs to commit `f4b054c`'s own fixture wave,
not to this evidence. See the adversarial review at
`docs/evidence/phase2-review/findings-wave2-2026-09-05.md` and the "Repairs
(Wave-3.5)" section at the bottom for how its store-side findings were closed.

Wave scope: grand-plan §5 Phase 2 ("Finish operational durability"), store-package
local checkpoint/recovery layer. Replication remains NATS-backed
(`transitionlog`, `bus/nats`) — this evidence covers the *local* checkpoint/recovery
layer plus fault-window coverage.

Date: 2026-09-04 onward. Go: `go 1.25.13` floor; every command run with
`GOTOOLCHAIN=auto`. Module: `github.com/phenomenon0/fabric` at
`/home/omen/Documents/Project/fabric`. No network services; all tests are
deterministic, temp-dir only, no sleeps.

## Gap table (grand-plan §5 Phase 2 → status)

Legend: EXISTS = present in repo before this wave; PARTIAL = exists but incomplete;
MISSING → NEW = absent, implemented by this wave (new store files, no edits).

| # | Requirement (grand-plan §5 Phase 2) | Pre-wave status | Where (file:func / test) |
|---|---|---|---|
| F1 | Journal-before-acknowledgment path | EXISTS | `store/journal.go` `commitJournal`; `store/transaction.go` `Commit`; store/journal_test.go:112 |
| F2 | Writer fencing / stale writers | EXISTS (extended) | `transitionlog/log.go` `checkAppend`; `store/journal.go` `EnableJournal` term preflight; NEW `TestFaultStaleWriterRestartFencedAfterTakeover` |
| F3 | Replay of committed transitions | EXISTS | `store/journal.go` `replayJournal` |
| F4 | Artifact verification before commit and during replay | PARTIAL → extended | `store/journal.go` `verifyChangeArtifacts`; NEW checkpoint-row re-verification at Build/Recover (`verifyCheckpointRefs`); remote CAS remains external |
| F5 | Protected startup; untracked ledgers refused | EXISTS | `store/journal.go` `journalOpenPreflight` |
| F6 | Protect every operational table incl. dependencies, receipts, export cursors | EXISTS | `store/journal.go` `journalTables` (7 tables incl. `run_secrets`, `task_dependencies`, `schema_meta`); `store/export_checkpoint.go`; NEW `StateDigest` + rich-state recovery compare |
| F7 | Audit mutation paths for bypasses | EXISTS (audit done, no bypass) | Every operational write routes through `s.begin()`/`s.exec` → `transaction.Commit` → `commitJournal`; migrations only run on unprotected opens (`store.go` `openStore`) |
| F8 | Uncertain appends resolved by stable command identity; writes stop when unknown | EXISTS (task-level tests added) | `store/journal.go` `commitJournal` resolve/poison path; NEW `TestFaultLostAckResolvesByStableCommandIdentityNoDuplicateWork`, `TestFaultCrashBeforeAppendLeavesNoCommittedTrace` |
| F9 | Node-job manifests / leases / session receipts in durable recovery | PARTIAL (store layer) | task lease/epoch fields, `task_events`, dependencies, MANIFEST run events are journaled rows and replay (rich fixture); full Phase-5 manifest/lease domain is outside the store package |
| F10 | Verified checkpoints tied to journal identity, schema, term, sequence | MISSING → NEW | store/checkpoint_recovery.go `CheckpointEngine.Build`; manifest carries `JournalID` (first-record digest), `SchemaHash`, `Term`, `AppliedSeq`, `AppliedHash`, per-part SHA-256 + `ContentHash` |
| F11 | All checkpoint parts (+ artifact refs) uploaded before manifest commits | MISSING → NEW | Parts fsynced first, manifest committed last via atomic rename (`writeParts`, `commitManifest`, `atomicWrite`); artifact refs verified before commit; `TestInterruptedCheckpointWriteIsNotCommitted` |
| F12 | Recover from verified checkpoint + journal suffix | MISSING → NEW | `Recover`/`RecoverToStore` materialize the verified image (with `fabric_projection` at `AppliedSeq`) and OpenJournal replays the suffix; `TestRecoverCheckpointPlusJournalSuffixMatchesFullReplay` |
| F13 | Delete old log segments only after fresh recovery succeeds; retention/export guards | PARTIAL (store-local analog) | `PruneEvents` + tape guard exist; NEW `Trim` keeps newest verified generations, never deletes the last usable, cleans interrupted dirs. NATS stream-segment deletion is a transitionlog-level feature, not implemented (transitionlog/README) |
| F14 | Corrupt latest checkpoint → valid retained fallback or fail closed; never skip committed work | MISSING → NEW | `Recover` candidate loop (newest-first, fall back on corrupt); `TestCorruptNewestCheckpointFallsBackToRetainedCheckpoint`, `TestCorruptOnlyCheckpointFailsClosedWithoutTarget` |
| F15 | Staged-manifest genesis imports: partial uploads not committed (uploads are staged; the genesis record stays one self-contained batch — same size/memory envelope as the direct path, so staging buys provenance + atomicity, not scale) | MISSING → NEW | `StageImport`/`FinalizeImport` (parts + `pending.json`); `TestStagedImportPartialUploadIsNeverCommitted`, `TestStagedImportCompleteUploadCommitsUsableLedger` |
| F16 | Explicit protected-schema migration tooling | PARTIAL → closed (residuals wave) | Refusal of noncanonical schema exists; residuals wave added the recorded revision ledger + advance op (`store/schema_revision.go`) and journal.go preflight — see the "Residuals wave" section |
| F17 | Artifact retention/GC covering live jobs, checkpoints, retained history, in-flight uploads | PARTIAL | `PruneEvents` keeps live jobs (retention_test.go); NEW `Trim` covers checkpoints + interrupted uploads; remote-CAS GC out of scope |
| F18 | Tape asynchronous; unavailable exporter cannot cause pruning | EXISTS | export_checkpoint.go `EnableTapeRetention`/`TapeCursor`; retention guard honored by `PruneEvents`; export_checkpoint_test.go |

### Test-bullet coverage (grand-plan §5 Phase 2 "Test")

| Window | Coverage |
|---|---|
| Crash before append | NEW `TestFaultCrashBeforeAppendLeavesNoCommittedTrace` (+ existing journal_test.go:112) |
| After append / before ack | NEW `TestFaultLostAckResolvesByStableCommandIdentityNoDuplicateWork` (+ existing) |
| Before local SQLite commit | NEW `TestFaultCrashAfterAppendBeforeLocalCommitRecoversRecord`; checkpoint-suffix flavor inside `TestRecoverCheckpointPlusJournalSuffixMatchesFullReplay` (deterministic model: a second writer advances the journal past the crashed projection's applied seq) |
| Lose acknowledgments | NEW as above (exactly one append; no duplicate rows after replay) |
| Kill leader / lose quorum | EXISTS only in NATS integration suites (transitionlog/nats_test.go, bus/nats) — not re-run here (no network) |
| Restart a stale writer | NEW `TestFaultStaleWriterRestartFencedAfterTakeover` (old term refused on old and fresh DBs → `ErrFenced`) |
| Recover onto a fresh database | NEW `TestFaultRecoveryOntoFreshDatabaseComparesRowsAndArtifactHashes` + checkpoint path in the centerpiece |
| Wrong journal | NEW `TestRecoverWrongJournalFailsClosed` (projection-origin checks exist) |
| Schema mismatch | NEW `TestCheckpointSchemaFingerprintMatchesCanonical`; materialize refuses non-matching `SchemaHash` |
| Missing / corrupt artifacts | NEW `TestFaultMissingArtifactFailsClosedAtCheckpointBuildAndRecovery` (+ existing replay test) |
| Partial checkpoint / import | NEW `TestInterruptedCheckpointWriteIsNotCommitted`, `TestStagedImportPartialUploadIsNeverCommitted` |
| Disk full | NEW `TestFaultUnwritableRecoveryTargetFailsClosed` (write-failure proxies: missing parent dir, file-as-parent `ENOTDIR`) — real ENOSPC not simulated |
| Interrupted compaction | NEW `TestInterruptedCheckpointWriteIsNotCommitted` (parts w/o manifest; torn manifest) |
| Compare rows + deps + artifact hashes, not counts | NEW `StateDigest` + `assertSameState` + `artifactRefs` (task rows, event journals, secrets, dependencies, workers, tape cursor, referenced artifact addresses, full-row digest) |

## Design decisions

1. **Checkpoint format.** A checkpoint is the complete row image of the seven
   journal tables in the *same canonical encoding as journal transitions*
   (`journalChange`/typed `journalValue`), rows ordered by primary key within each
   table, split into bounded part files (`part-NNNNNN.json`). The manifest binds
   parts with per-part SHA-256 and an overall content hash, and binds the image to
   the journal: `JournalID` = digest of the first (authority-barrier) record,
   `SchemaHash` = projection schema fingerprint, `AppliedSeq`+`AppliedHash`+`Term`
   = the applied receipt. Deterministic row ordering makes content hashes stable
   across hosts, so a fresh host can verify bytes it did not write.
2. **Commit ordering.** Parts are written and fsynced first; `manifest.json` is
   written last through a same-directory temp file + fsync + atomic rename + dir
   fsync. A subdirectory without a valid manifest is an interrupted (never
   committed) checkpoint and is invisible to recovery; `Trim` garbage-collects it.
3. **Recovery = verified checkpoint + journal suffix.** `Recover` chooses the
   newest retained checkpoint that verifies (parts + content hash, then journal
   identity/head/applied receipt), and `materializeFromDir` builds a fresh canonical
   projection on a *fresh, non-existent* target path (an existing database is never
   overwritten — `ErrCheckpointTargetExists`), installing `fabric_projection` at the
   checkpoint's `AppliedSeq`. The existing authoritative `OpenJournal` path then
   validates schema/origin/applied record and replays the suffix through the head —
   no existing file was changed to make this work.
4. **Fallback rule.** Candidates are tried newest-first. A corrupt newest
   checkpoint (missing/tampered part, torn manifest, schema/journal mismatch,
   applied seq beyond journal head) falls back to the next valid retained
   checkpoint and the suffix is replayed, so committed work is never skipped. If no
   checkpoint verifies, recovery fails closed (`ErrNoCheckpoint`,
   `ErrCheckpointCorrupt`, …) and leaves no target file. A referenced *artifact*
   going missing fails closed immediately (older checkpoints replay the same rows
   and cannot help). `Trim` never deletes the last usable checkpoint, preserving a
   fallback after a fresh recovery succeeds.
5. **Staged genesis import.** `StageImport` snapshots any store (local or journal)
   into the same part format plus a `pending.json`; nothing is committed by staging.
   `FinalizeImport` verifies every part before materializing a plain ledger image at
   a fresh target — partial uploads (missing part, digest mismatch) never commit.
6. **Fault-window modeling.** "Crash after append before local SQLite commit" is
   modeled deterministically by advancing the same journal past a projection's
   applied sequence with a second writer (the durable state a crash leaves: journal
   ahead of projection); reopen/recover replays the missing records and the writer
   resumes at the new head. Store-level failure injection reuses the existing
   `failingJournal` seam (`fail`/`loseAck`) plus engine-level part corruption.

## Files added (this wave only)

- `store/checkpoint_recovery.go` — `CheckpointEngine` (Build / List / Recover /
  RecoverToStore / Trim), manifests, staged import (StageImport / FinalizeImport),
  `Store.StateDigest`, sentinel errors, atomic/fsynced file helpers.
- `store/checkpoint_recovery_test.go` — 13 tests: manifest-to-journal tie, schema
  fingerprint parity, checkpoint + suffix recovery vs full replay, corrupt-latest
  fallback, corrupt-only fail-closed, interrupted writes, wrong journal, ahead of
  journal, existing-target refusal, Trim retention, partial + complete staged import.
- `store/fault_injection_test.go` — 7 tests: crash before append, crash between
  append and local commit, lost-ack no-duplicate-work, stale-writer restart,
  fresh-database recovery (rows + artifact hashes), missing artifact fail-closed,
  unwritable target fail-closed.

20 new test functions total; existing store tests untouched and green.

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs in this directory.

| Command | Exit | Evidence |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 | store-full-test.{stdout,stderr,exit} |
| `GOTOOLCHAIN=auto go vet ./store/` | 0 | store-vet.{stdout,stderr,exit} |
| `GOTOOLCHAIN=auto go test -count=1 -v -run 'Test(Build\|Checkpoint\|Corrupt\|Interrupted\|Recover\|Trim\|Staged\|Fault)' ./store/` | 0 | new-tests-verbose.{stdout,stderr,exit} — 20/20 PASS |
| `GOTOOLCHAIN=auto go test -race -count=1 -run 'Checkpoint\|Fault\|Recover' ./store/` | 0 | store-race-subset.{stdout,stderr,exit} — 15.0 s |

Race subset finished well inside the budget (15 s); it was run and passed.

## Required existing-file changes (integrator decides — this wave made none)

1. **fabricd startup wiring** (`cmd/fabricd/main.go`, config/flags): where the
   journal branch calls `store.OpenJournal(ctx, cfg.db, …)`, first try a configured
   `CheckpointEngine.RecoverToStore` onto the db path and fall back to `OpenJournal`
   on `ErrNoCheckpoint`; plus operator controls to build checkpoints (quiesced) and
   `Trim` generations after a successful recovery. The store layer needs no edit to
   adopt a materialized checkpoint DB.
2. **Oversized genesis that must fit NATS payloads** (`store/journal.go`
   genesis/commit path): today genesis is one atomic batch read from the ledger and
   appended whole (`genesisRows` → single `Append`). Making staged imports the
   genesis source (record referencing staged parts / chunked image) requires changes
   in `journal.go` and is deliberately out of this wave's read-only scope.
3. **Journal-prefix truncation** (`transitionlog/nats.go`): `Head`/`Read` currently
   fail on any history gap (`FirstSeq != 1`); deleting old log segments after a
   verified fresh recovery is a protocol change owned by transitionlog, not store.

## Limitations

- Checkpoint engine is a *local* per-host layer (parts/manifest on one disk);
  independent-host durability proof remains Phase 10 per the grand plan.
- The `Trim` "delete only after fresh recovery succeeds" rule is enforced on the
  checkpoint generation set; NATS stream-segment deletion does not exist anywhere.
- Missing/corrupt *remote* artifacts are detected only when a verifier callback is
  wired (store `JournalConfig.VerifyArtifacts` / engine `CheckpointOptions.
  VerifyArtifacts`); replay and checkpoint verification both fail closed on it.
- Kill-leader/quorum tests exist only in the NATS suites (not re-run: no network);
  disk-full is exercised via write-failure proxies, not a real ENOSPC.
- Artifact re-verification of retained checkpoints decodes against the canonical
  schema and refuses loudly if a checkpoint's `SchemaHash` ever diverges from
  canonical (migration-tool gap F16).
- Full `-race ./store/...` was not run (only the mandated subset); subset passed.

---

## Follow-up wave (integrator-authorized existing-file edits)

Scope: two authorized edits — `store/journal.go` (staged genesis source) and
`transitionlog/nats.go` (prefix-trim-tolerant reads) — plus two new test files.
No other existing file was touched; all earlier evidence remains valid.

### 1. store/journal.go — staged genesis sourced from verified parts (opt-in)

`JournalConfig.StagedGenesis *StagedGenesisSource` names an operator-staged
import (`CheckpointEngine.StageImport`). In the genesis branch of
`EnableJournal`, a configured stage replaces `genesisRows` (reading the live
ledger rows at open time) with `loadStagedGenesis`: the pending manifest plus
every part file are verified (missing part / digest mismatch / corrupt part /
missing pending manifest → fail closed with `ErrImportIncomplete` /
`ErrCheckpointCorrupt` *before any journal append*), then decoded into the same
canonical row image. When `StagedGenesis` is nil the existing direct-import
behavior is byte-for-byte unchanged. Provenance and atomicity are what staging
buys — a verified snapshot of the quiesced ledger and partial-upload fail-closed
— not memory or record size: the genesis *record* stays a single, self-contained
transition identical in size envelope to the direct path (the NATS-payload
bound is unchanged and documented), and the staged flow holds the same row image
in memory that the direct flow does.

### 2. transitionlog/nats.go — gap-tolerant Head/Read after a verified prefix trim

`Head`/`Read` previously required `FirstSeq == 1` and failed any stream with a
gap. New `span()` accepts a journal whose *prefix* was trimmed after a verified
checkpoint (`FirstSeq > 1`) while still rejecting any internal hole or deletion
(`Msgs == LastSeq-FirstSeq+1`, `NumDeleted == 0` → `ErrCorrupt` otherwise).
Retained messages keep their original absolute sequences, so `Receipt.Sequence`
stays authoritative; `Read` returns only retained entries starting at
`max(from, FirstSeq)`, and the store replay layer still fails closed when a
projection predates the trim point. `stream.Info`/`stream.GetMsg` now go through
`info`/`getMsg` seams on `NATS` (mirroring the existing `publish` seam) so tests
model trimmed and concurrently trimmed streams without a live cluster.

### New tests (6, all deterministic, temp-dir only)

- `store/genesis_staged_test.go` — `TestStagedGenesisOversizedImportCompletes`
  (multi-part stage → genesis on an empty journal; digest equals the staged
  ledger; fresh full replay from the self-contained record also matches — the
  name reflects the multi-part stage, not a reduced record/memory envelope);
  `TestStagedGenesisPartialOrCorruptNeverCommits` (missing part →
  `ErrImportIncomplete`, corrupt part → `ErrCheckpointCorrupt`, journal head
  untouched in both); `TestStagedGenesisFinalizedImageIsRecoverableByEngine`
  (FinalizeImport plain ledger → existing-path genesis import → engine Build +
  `RecoverToStore` on a fresh DB with identical digest).
- `transitionlog/prefix_trim_test.go` — `TestNATSPrefixTrimmedReadReturnsOnlyRetainedWithCorrectMapping`
  (reads after trim equal the same pre-trim range; reads from before the
  retained window return only retained entries with absolute sequence
  mapping); `TestNATSReadRejectsHolesInsideRetainedSpan` (hole before and after
  a trim → `ErrCorrupt`); `TestNATSPrefixTrimConcurrentReadAndTrimSafety`
  (8 readers + a mutex-guarded trimmer: every successful read is contiguous
  and gapless, final state consistent; race-clean).

### Follow-up commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs below.

| Command | Exit |
|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 (followup-store-full-test.*) |
| `GOTOOLCHAIN=auto go test -count=1 ./transitionlog/...` | 0 (followup-transitionlog-test.*) |
| `GOTOOLCHAIN=auto go test -count=1 ./bus/nats/...` | 0 (followup-bus-nats-test.*) |
| `GOTOOLCHAIN=auto go vet ./store/ ./transitionlog/` | 0 (followup-vet.*) |
| `go test -count=1 -v -run 'TestStagedGenesis\|TestNATSPrefixTrim\|TestNATSReadRejectsHoles' ./store/ ./transitionlog/` | 0 (followup-new-tests.*; 6/6 PASS) |
| `go test -race -count=1 -run 'TestNATSPrefixTrimConcurrentReadAndTrimSafety' ./transitionlog/` | 0 (followup-race-trim.*) |

### Design notes for the fabricd wiring change (stays with the integrator)

- fabricd would construct `store.StagedGenesisSource{Dir: <engine dir>, StageID:
  <stage>}` (Dir equals the `CheckpointEngine` root passed to
  `NewCheckpointEngine`) and set it on `JournalConfig` only for an explicit
  staged `-journal-import`; an operator/exported accessor for the engine
  directory is the only convenience still missing.
- Real prefix trimming cannot be produced through the protected stream's own
  API (`DenyPurge`/`DenyDelete` are enforced, by design); an operator-side
  storage-level trim (or an explicit future trim mode) yields `FirstSeq > 1`
  with preserved absolute sequences, which `Head`/`Read` now tolerate. True
  post-recovery segment deletion therefore still needs: (a) a protocol/flag
  decision on how a trim is authorized, and (b) a store-level follow-up so
  `EnableJournal` accepts a projection whose origin barrier was itself trimmed
  (today it deliberately fails closed when the projection predates the retained
  window or entry 1 is gone — correct default, not yet a reopen path).

---

## Residuals wave (integrator-authorized; store/ only)

### 1. Recorded protected-schema migration (F16 — was PARTIAL)

New `store/schema_revision.go`: a journal-protected schema revision ledger.
`schema_meta` is one of the journal tables, so the record replays and survives
recovery with the journal — no new SQL table was created.

- `CurrentSchemaRevision = 1` is the canonical schema generation this build
  ships; `store/migrate.go` now stamps every database it produces with
  `schema.revision` (DO NOTHING, idempotent), so the stamp rides the genesis
  image (plain or staged) into the journal and rides local-ledger snapshots
  into staged imports and checkpoints.
- `Store.SchemaRevision()` / `Store.SchemaAdvanceHistory()` read the record;
  `Store.RecordSchemaAdvance(from, to)` records, in one journaled transaction,
  a strict advance to `CurrentSchemaRevision` from the revision currently
  recorded, appending a `{from,to,at_ms}` history entry. Refusals (unprotected
  store, mismatched from, noncanonical/future target, downgrade/no-op) return
  `ErrSchemaAdvanceRefused` before any effect.
- Preflight (store/journal.go): opening a *protected* projection recorded under
  a newer revision is refused (`ErrSchemaRevisionAhead`) before replay
  (downgrade-open refusal); a genesis image (ledger rows *or* staged parts)
  stamped with a future revision is refused before the genesis record is
  appended. A pre-revision projection (no recorded revision, canonical stored
  schema) is adopted onto revision 1 automatically at its first protected open
  by one journaled 0→1 record (`adoptLegacyRevision` — FNDW3-02), so in-place
  and fresh-replay hosts converge; `RecordSchemaAdvance(from,to)` serves later
  N→N+1 advances and records nothing on refusal. The existing batch-`Schema` fingerprint
  preflight (rows stamped with a different schema than the projection) is
  unchanged and is now pinned by a test.

Tests (store/schema_revision_test.go, 6): genesis stamps revision 1 and replays
(reopen, fresh full replay, staged genesis); canonical 0→1 adoption records one
journal transition and replays with revision + history on another host; refused
advances leave journal head, revision and history untouched (incl. local-store
refusal); future-revision projection refused on open; future-revision ledger
refused at genesis before any append or projection marker; rows stamped with a
foreign schema fingerprint refused before apply.

### 2. Credentials gap assessment (grand-plan §3 "credentials")

**Verdict: no code gap found in `store/secrets.go`/`run_secrets`; one untested
invariant identified and now pinned by a test.** Evidence:

- **Encryption at rest:** the store is crypto-free by design — it persists only
  opaque `nonce||ct` ciphertext blobs under `wrap_key_id` (store/secrets.go,
  secrets_test.go round-trip). Plaintext encryption/decryption lives in
  `adapters/agentd/vault_store.go` (coordinator-vault facade), which fails
  closed when its wrap key is unavailable and is the only non-test consumer of
  the store API. Fabric never holds key material: `wrap_key_id` is an
  identifier, not a key.
- **Scope of run_secrets journaling:** `run_secrets` is one of the seven
  journal tables (store/journal.go `journalTables`), so Save/Revoke are
  journaled row-image transitions; live-secret survival across fresh-db
  recovery and checkpoint recovery is already asserted (journal_test.go
  reconstruct test; checkpoint/fault recovery fixtures compare `LoadSecrets`
  via `assertSameState`). Revocation survival was **untested** → new
  `store/credentials_test.go` `TestRunSecretRevocationSurvivesJournalAndCheckpointRecovery`
  (revoked row replays as revoked through full replay AND checkpoint
  recovery; revoked key refused by absence; never resurrected).
- **Who can read/write:** store methods are in-process only — the journal
  boundary plus coordinator authority gate who can mutate a protected
  projection, and workers never receive journal/secret access (bus/nats wiring
  comment). No plaintext or key material exists at the store to leak, and
  ciphertext never crosses into `task_events` (secrets_test.go asserts
  SaveSecret writes no event rows; new test asserts ciphertext absent from all
  event payloads, which is also the tape/export surface).
- **Notes (no code change):** run_secrets rows (ciphertext only) ride
  checkpoints/staged imports like any journal table and are content-hashed
  there; the SQLite ledger file itself is created with driver-default
  permissions — deployments should rely on restrictive umask or file
  permissions for at-rest protection of ciphertext (and of the ledger in
  general). Local (unprotected) mode is the documented dev/single-host
  boundary, not a credentials path.

### 3. Trim authorization protocol (documentation — no behavior change)

Real post-recovery prefix trimming still requires an operator authorization
decision; nothing in this or earlier waves performs a trim:

- `DenyPurge`/`DenyDelete` are enforced on the protected journal stream by
  design (transitionlog stream config), so no journal API can trim the prefix;
  a trim is a storage-level/maintenance action by an operator who has decided
  the prefix is superseded by a verified checkpoint.
- Such a storage-level trim yields `FirstSeq > 1` with retained messages
  keeping their original absolute sequences; transitionlog `Head`/`Read` now
  tolerate exactly that contiguous trimmed state and still reject internal
  holes (previous wave).
- The store intentionally fails closed today when a projection predates the
  retained window (replay sees the first retained receipt ≠ its expected next
  sequence) or when entry 1 (the authority barrier) is itself trimmed
  (EnableJournal refuses a missing barrier and, from the residuals wave, a
  recorded schema revision ahead of the build). A future wave must decide: (a)
  who may authorize a trim and how it is recorded, (b) whether EnableJournal
  may adopt a projection whose origin barrier was trimmed (identity then comes
  from the projection/checkpoint record, not from log entry 1), and (c) how
  schema-revision state is carried across that adoption. Those are protocol
  decisions, not implementation gaps in this store.

### Residuals commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs below.

| Command | Exit |
|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 (residuals-store-full-test.*) |
| `GOTOOLCHAIN=auto go vet ./store/` | 0 (residuals-store-vet.*) |
| `GOTOOLCHAIN=auto go test -count=1 -v -run 'TestGenesisStamps\|TestRecordSchemaAdvance\|TestOpenRefusesProjection\|TestGenesisRefusesLedger\|TestReplayRefusesRows\|TestRunSecretRevocation' ./store/` | 0 (residuals-new-tests.*; 7/7 PASS) |

---

## Repairs (Wave-3.5) — store-side findings from the Wave-2 adversarial review

Closed against `docs/evidence/phase2-review/findings-wave2-2026-09-05.md`.
Store/ + the two transitionlog files needed by FNDW2-02 only. Deliberately not
implemented here: FNDW2-01 / FNDW2-05 (cmd/fabricd e2e helper + serve()-wiring —
integrator-owned), FNDW2-07 (NATS-suite "kill leader / lose quorum" already
labeled, not re-run), FNDW2-08 (live-JetStream purge verification is not
producible on the protected stream; fake-span modeling remains, see
transitionlog/prefix_trim_test.go).

- **FNDW2-03 (MAJOR) — Trim journal-awareness + corrupt-set semantics**
  (`store/checkpoint_recovery.go`): new `inventory()` classifies every
  `checkpoint-*` dir into committed (manifest parses), unreadable (manifest
  exists but does not parse — bit rot), or interrupted (no manifest — never
  committed). `Trim(ctx, log, keep)` is now journal-aware: "usable" requires
  content validity AND journal validity when `log` is provided, so Trim can
  never delete the journal-valid fallback to keep a newer, content-valid but
  journal-conflicting checkpoint. `Recover` reserves `ErrNoCheckpoint` for a
  genuinely empty/never-built root (no committed or unreadable manifests):
  retained-but-unreadable or all-corrupt sets fail closed with
  `ErrCheckpointCorrupt` (never `ErrNoCheckpoint`), so a caller can no longer
  silently fall through to a full replay when retained checkpoints exist but
  are broken. Trim refuses to GC a bit-rotted manifest that is the sole
  retained evidence and sweeps interrupted dirs only when a usable checkpoint
  remains (or when the root holds nothing but interrupted uploads).
  Tests: `TestTrimKeepsJournalValidFallbackOverNewerContentValid`,
  `TestBitRottedManifestIsNotAnInterruptedUpload`,
  `TestBitRottedManifestAsSoleRetainedEvidenceKeptForInspection`,
  `TestRecoverEmptyOrNeverCommittedRootFallsThrough`,
  `TestAllCorruptRetainedSetFailsClosed`.

- **FNDW2-04 (MAJOR) — staged genesis schema gate** (`store/journal.go`
  `loadStagedGenesis`): before any append the staged manifest's `SchemaHash`
  must be non-empty and equal to this build's `canonicalJournalSchema()`,
  mirroring `journalOpenPreflight` (direct import) and `materializeFromDir`
  (FinalizeImport). Foreign schema → `ErrCheckpointConflict`; absent stamp →
  `ErrImportIncomplete`; a future `schema.revision` inside the image was
  already refused by the genesis preflight (`ErrSchemaRevisionAhead`) — all
  before the genesis record appends (journal head untouched). Test:
  `TestStagedGenesisRefusesNonCanonicalSchemaBeforeAppend`.

- **FNDW2-02 (MAJOR) — honest trimmed-journal read semantics**
  (`transitionlog/log.go` + `nats.go`): new `transitionlog.ErrJournalTrimmed`
  sentinel. `NATS.Read` no longer silently clamps an exact read that starts
  before the retained prefix: `from == 0` ("from the beginning") returns the
  retained span, any exact `from < FirstSeq` returns `ErrJournalTrimmed` with a
  clear message. Store opens therefore surface the sentinel at the
  origin-barrier read and fail closed — no silent skip, and adopting a
  trimmed-origin projection via a verified checkpoint remains a future decision
  (below). Tests: `TestNATSPrefixTrimmedReadReturnsOnlyRetainedWithCorrectMapping`
  updated (exact pre-prefix reads → sentinel; `from 0` → retained),
  `TestEnableJournalOnTrimmedJournalFailsClosed` (store boundary).

- **FNDW2-09 (MINOR) — engine concurrency controls**
  (`store/checkpoint_recovery.go`): engine mutex serializes Build / Recover /
  Trim / StageImport / FinalizeImport on one root; materialize temp paths are
  unique per operation (random token, not content-hash-derived); install uses
  `noReplaceRename` (hard-link + unlink — atomic no-replace) so an existing
  target is never overwritten even under a race. Test:
  `TestEngineConcurrentBuildTrimRecoverIsSafe` (parallel Build/Trim/Recover on
  one root — every successful recovery matches the reference digest; two
  racing recoveries to one target yield exactly one winner).

- **FNDW2-06 / FNDW2-10 (MINOR) — evidence wording**: "oversized staged
  genesis" claims reworded across this README, `store/journal.go` docs, and
  `store/genesis_staged_test.go` — staging buys provenance and upload
  atomicity, not a reduced memory/record envelope; the single-record
  NATS-payload bound is a stated limit. Top-of-file revision pointer added
  (reviewed commit `3525592`, parent `f4b054c`; the 93/93 Phase-1 fixture claim
  belongs to `f4b054c`); stale file:line refs in the gap table anchored on
  function names. The "adopting a trimmed-origin projection via a verified
  checkpoint is a future decision" note (residuals §3) now additionally points
  at `ErrJournalTrimmed`.

### Repairs commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs below.

| Command | Exit |
|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 (repairs-store-full-test.*) |
| `GOTOOLCHAIN=auto go vet ./store/` | 0 (repairs-vet.*) |
| `go test -count=1 -v -run 'TestTrimKeepsJournalValid\|TestBitRotted\|TestRecoverEmpty\|TestAllCorrupt\|TestStagedGenesisRefusesNonCanonical\|TestEnableJournalOnTrimmed\|TestEngineConcurrent' ./store/` | 0 (repairs-new-tests.*; 8/8 PASS) |
| sanity: `go test -count=1 ./transitionlog/...` and `./bus/nats/...` | 0 (repairs-transitionlog-test.*, repairs-bus-nats-test.*) |
| race: `go test -race -run 'TestEngineConcurrentBuildTrimRecoverIsSafe\|TestEnableJournalOnTrimmed\|TestTrimKeepsJournalValid\|TestStagedGenesisRefusesNonCanonical' ./store/` | 0 (repairs-race-store.*) |
| race: `go test -race -run 'TestNATSPrefixTrim\|TestNATSReadRejectsHoles' ./transitionlog/` | 0 (repairs-race-tl.*) |

---

## FNDW3 repairs (store-side findings from the Wave-3 review)

Closed against `docs/evidence/phase3-review/findings-wave3-2026-09-05.md`.
Store/ only; no git ops. FNDW3-01/FNDW3-06 are worker/coordinator-level
(SCHEMA_MISMATCH attribution, unowned-child outcome) and remain with the
integrator; FNDW3-07/08/09/10 are notes already documented.

- **FNDW3-02 (MAJOR) — schema.revision divergence for pre-revision journals →
  legacy adopt-on-open.** `store/journal.go` `EnableJournal` now adopts a
  pre-revision protected projection (no recorded revision row, stored schema
  equal to the current canonical fingerprint) onto revision 1 at its first
  open with ONE journaled 0→1 record (`adoptLegacyRevision`). The record's
  content is fully determined by (journal origin, head sequence) and its
  history entry uses `at_ms: 0`, so a crash-retry under the same head is a
  byte-identical duplicate the journal's command deduplication resolves to the
  original receipt — adoption happens exactly once per journal. Recording the
  adoption in the journal (never only in the local DB) is what makes in-place
  and fresh-replay hosts converge on identical schema_meta content, so the
  StateDigest/checkpoint oracles hold for legacy journals too. Fail-closed
  semantics are unchanged: the revision-ahead guard still refuses a projection
  recorded under a newer revision (no silent downgrade); a projection whose
  stored schema is not canonical is left unadopted rather than stamped. The
  manual `RecordSchemaAdvance(0,1)` path is superseded for reachable legacy
  stores (open adopts first); `RecordSchemaAdvance` remains the N→N+1 path and
  now reads the recorded revision and history inside the journaled transaction.
  Tests: `TestLegacyProjectionAutoAdoptsOnOpenAndReplays`,
  `TestLegacyJournalWithoutRevisionStampAdoptsAndConvergesAcrossHosts` (a
  journal whose genesis record genuinely carries no revision stamp — created
  via staged genesis from a read-only snapshot of a pre-revision ledger — is
  opened in place, checkpointed, recovered onto a fresh host and full-replayed:
  identical revision, identical adoption history, identical StateDigest).

- **FNDW3-03 (MINOR) — RecordSchemaAdvance check-then-act.** All state reads
  (recorded revision, history) now happen inside the journal-serialized
  transaction `begin()` opens, so the from-check and the write are one atomic
  decision. Test: `TestRecordSchemaAdvanceConcurrentExactlyOneWins` — 8
  concurrent advances against a recorded-revision-0 projection: exactly one
  records (head +1, history has exactly one 0→1 entry), the losers refuse with
  `ErrSchemaAdvanceRefused`.

- **FNDW3-04 (MINOR) — engine lock covers the read surface.** `List`/`
  committed` now hold `e.mu`, so no concurrent List can observe a directory
  mid-Build or mid-Trim. Test: `TestEngineListConcurrentWithBuildAndTrim`
  (parallel Build/Trim/List churn; every List snapshot consistent, root stays
  recoverable; race-clean).

- **FNDW3-05 (MINOR) — Trim requires the journal.** `Trim` now returns an error
  for a nil log (content-only retention would silently reintroduce the
  FNDW2-03 hazard); every caller passes its journal. Test:
  `TestTrimRequiresJournal` (nil-log Trim refused, removes nothing).

### FNDW3 commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs below.

| Command | Exit |
|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 (fndw3-store-full-test.*) |
| `GOTOOLCHAIN=auto go test -count=1 ./transitionlog/...` | 0 (fndw3-transitionlog-test.*) |
| `GOTOOLCHAIN=auto go vet ./store/ ./transitionlog/` | 0 (fndw3-vet.*) |
| `go test -count=1 -v -run 'TestLegacy\|TestRecordSchemaAdvanceConcurrent\|TestEngineListConcurrent\|TestTrimRequiresJournal' ./store/` | 0 (fndw3-new-tests.*) |
| race: `go test -race -run 'TestLegacy\|TestRecordSchemaAdvanceConcurrent\|TestEngineListConcurrent\|TestEngineConcurrent\|TestTrimRequiresJournal' ./store/` | 0 (fndw3-race-store.*) |

---

## repairs-fndw4 (FNDW4-01 — pre-revision-2 protected projections refused)

Closed against `docs/evidence/phase4-review/findings-wave4-2026-09-05.md`
FNDW4-01. Files owned this wave: `store/journal.go`, `store/schema_revision.go`,
`store/fndw4_test.go` (new). `store/tasks.go` / `store/dependencies.go` /
`schema.sql` were not touched (other store agent's partition this wave).

- **FNDW4-01 (MAJOR) — pre-column protected projection would open then fail
  per-call.** Rev-2 code writes `tasks.cancellation_policy` and
  `task_dependencies.ownership` / `cancel_policy` unconditionally, but
  `migrate()` ALTERs never run on protected databases. A genuine rev-1
  (pre-column) projection is self-consistent (its stored schema hash equals
  its live rev-1 fingerprint), so it passed the stored-vs-live check and would
  open, replay, and then fail on every Submit/BindDependency/cascade.
  **Interim fix (full joint-migration tooling is a separate packet):** at
  protected open, before the revision ledger guard, replay, adoption or any
  write, `EnableJournal` checks the live table shapes for the three revision-2
  columns (`journalShapeHasRevision2Columns` over the already-introspected
  `j.tables`). A protected projection without them is refused with the new
  sentinel `store.ErrSchemaMigrationRequired` — whose message names the
  not-yet-shipped joint schema-migration tool — never opened read-write, never
  partially migrated. Same-shape legacy (columns present, no recorded revision)
  still reaches the FNDW3-02 adopt-on-open path unchanged (now adopting onto
  revision 2), and current rev-2 opens are untouched. The stored-vs-live
  fingerprint mismatch refusal remains for partially mutated databases.

- **Tests (`store/fndw4_test.go`):**
  `TestFNDW4PreColumnProjectionRefusedBeforeReplayOrWrite` builds a genuine
  old-shape projection in the test (canonical `schema.sql` executed, then the
  three revision-2 columns and the cancel-policy index dropped via SQL — the
  schema file itself is never mutated) with `schema.revision` = 1 and with no
  recorded revision, plus a `fabric_projection` at applied sequence 1 against a
  real Memory journal; protected open is refused with
  `ErrSchemaMigrationRequired`, the message names the joint migration tool, and
  the journal head, projection marker, recorded revision and task rows are all
  proven unchanged (nothing replayed, no partial writes).
  `TestFNDW4SameShapeLegacyStillAdopts` is the FNDW3-02 regression under
  revision 2: a same-shape, no-recorded-revision projection adopts with one
  journaled 0→2 record and rev-2 writes then succeed.

### repairs-fndw4 commands and exit codes

Run from `/home/omen/Documents/Project/fabric`; logs below.

| Command | Exit |
|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./store/...` | 0 (fndw4-store-full-test.*) |
| `GOTOOLCHAIN=auto go vet ./store/` | 0 (fndw4-vet.*) |
| `go test -count=1 -v -run 'TestFNDW4' ./store/` | 0 (fndw4-new-tests.*; 2/2 PASS, 3 subtests) |
| race: `go test -race -count=1 -run 'TestFNDW4' ./store/` | 0 (fndw4-race.*) |
