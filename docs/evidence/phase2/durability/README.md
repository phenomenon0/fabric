# Phase 2 durability — verified checkpoints, fresh-database recovery, staged import

Wave scope: grand-plan §5 Phase 2 ("Finish operational durability"), store-package
local checkpoint/recovery layer. New files only (this wave owns no existing file);
existing-file changes that are genuinely required are listed at the bottom for the
integrator. Replication remains NATS-backed (`transitionlog`, `bus/nats`) — this wave
is the *local* checkpoint/recovery layer plus fault-window coverage.

Date: 2026-09-04 (Phase 2 wave). Go: `go 1.25.13` floor; every command run with
`GOTOOLCHAIN=auto`. Module: `github.com/phenomenon0/fabric` at
`/home/omen/Documents/Project/fabric`. No git commits; no network services; all tests
are deterministic, temp-dir only, no sleeps.

## Gap table (grand-plan §5 Phase 2 → status)

Legend: EXISTS = present in repo before this wave; PARTIAL = exists but incomplete;
MISSING → NEW = absent, implemented by this wave (new store files, no edits).

| # | Requirement (grand-plan §5 Phase 2) | Pre-wave status | Where (file:func / test) |
|---|---|---|---|
| F1 | Journal-before-acknowledgment path | EXISTS | store/journal.go:444 `commitJournal`, store/transaction.go:47; store/journal_test.go:112 |
| F2 | Writer fencing / stale writers | EXISTS (extended) | transitionlog/log.go:122 `checkAppend`, store/journal.go:210; NEW `TestFaultStaleWriterRestartFencedAfterTakeover` (restart case added) |
| F3 | Replay of committed transitions | EXISTS | store/journal.go:512 `replayJournal` |
| F4 | Artifact verification before commit and during replay | PARTIAL → extended | store/journal.go:567 `verifyChangeArtifacts`; NEW checkpoint-row re-verification at Build/Recover (`verifyCheckpointRefs`); remote CAS remains external |
| F5 | Protected startup; untracked ledgers refused | EXISTS | store/journal.go:88 `journalOpenPreflight` |
| F6 | Protect every operational table incl. dependencies, receipts, export cursors | EXISTS | store/journal.go:64 `journalTables` (7 tables incl. `run_secrets`, `task_dependencies`, `schema_meta`); export_checkpoint.go; NEW `StateDigest` + rich-state recovery compare |
| F7 | Audit mutation paths for bypasses | EXISTS (audit done, no bypass) | Every operational write routes through `s.begin()`/`s.exec` → `transaction.Commit` → `commitJournal`; migrations only run on unprotected opens (store.go:154) |
| F8 | Uncertain appends resolved by stable command identity; writes stop when unknown | EXISTS (task-level tests added) | store/journal.go:481–499 + poisoned writer; NEW `TestFaultLostAckResolvesByStableCommandIdentityNoDuplicateWork`, `TestFaultCrashBeforeAppendLeavesNoCommittedTrace` |
| F9 | Node-job manifests / leases / session receipts in durable recovery | PARTIAL (store layer) | task lease/epoch fields, `task_events`, dependencies, MANIFEST run events are journaled rows and replay (rich fixture); full Phase-5 manifest/lease domain is outside the store package |
| F10 | Verified checkpoints tied to journal identity, schema, term, sequence | MISSING → NEW | store/checkpoint_recovery.go `CheckpointEngine.Build`; manifest carries `JournalID` (first-record digest), `SchemaHash`, `Term`, `AppliedSeq`, `AppliedHash`, per-part SHA-256 + `ContentHash` |
| F11 | All checkpoint parts (+ artifact refs) uploaded before manifest commits | MISSING → NEW | Parts fsynced first, manifest committed last via atomic rename (`writeParts`, `commitManifest`, `atomicWrite`); artifact refs verified before commit; `TestInterruptedCheckpointWriteIsNotCommitted` |
| F12 | Recover from verified checkpoint + journal suffix | MISSING → NEW | `Recover`/`RecoverToStore` materialize the verified image (with `fabric_projection` at `AppliedSeq`) and OpenJournal replays the suffix; `TestRecoverCheckpointPlusJournalSuffixMatchesFullReplay` |
| F13 | Delete old log segments only after fresh recovery succeeds; retention/export guards | PARTIAL (store-local analog) | `PruneEvents` + tape guard exist; NEW `Trim` keeps newest verified generations, never deletes the last usable, cleans interrupted dirs. NATS stream-segment deletion is a transitionlog-level feature, not implemented (transitionlog/README) |
| F14 | Corrupt latest checkpoint → valid retained fallback or fail closed; never skip committed work | MISSING → NEW | `Recover` candidate loop (newest-first, fall back on corrupt); `TestCorruptNewestCheckpointFallsBackToRetainedCheckpoint`, `TestCorruptOnlyCheckpointFailsClosedWithoutTarget` |
| F15 | Staged-manifest oversized genesis imports: partial uploads not committed | MISSING → NEW | `StageImport`/`FinalizeImport` (parts + `pending.json`); `TestStagedImportPartialUploadIsNeverCommitted`, `TestStagedImportCompleteUploadCommitsUsableLedger` |
| F16 | Explicit protected-schema migration tooling | PARTIAL | Refusal of noncanonical schema exists (store/journal.go:203, journal_schema_test.go); an explicit migration *record* that advances schema + journal jointly does not exist (would touch migrate.go) |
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

### 1. store/journal.go — oversized genesis sourced from staged parts (opt-in)

`JournalConfig.StagedGenesis *StagedGenesisSource` names an operator-staged
import (`CheckpointEngine.StageImport`). In the genesis branch of
`EnableJournal`, a configured stage replaces `genesisRows` (the live-DB, one
in-memory batch read) with `loadStagedGenesis`: the pending manifest plus every
part file are verified (missing part / digest mismatch / corrupt part /
missing pending manifest → fail closed with `ErrImportIncomplete` /
`ErrCheckpointCorrupt` *before any journal append*), then decoded into the same
canonical row image. When `StagedGenesis` is nil the existing small-import
behavior is byte-for-byte unchanged. The genesis *record* stays a single,
self-contained transition (required so replacement-host replay works from the
journal alone; the NATS-payload bound is unchanged and documented).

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
  ledger; fresh full replay from the self-contained record also matches);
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
