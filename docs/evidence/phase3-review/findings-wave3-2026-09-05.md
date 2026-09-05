# Wave-3 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-3, per the repo rule that a different agent reviews each change, before the Phase-2/Phase-3 gates are claimed. Read-only; single deliverable file.
- **Commits reviewed:** `25af725` (store: schema revision + journal-aware trim + wave-2 repairs), `ac83eec` (phase-3 continuation/cancellation hardening), `a8a81dc` (e2e fallback repair); HEAD `a8a81dc` = `a8a81dc5a28d0f46312ab3cc8f6deca346472a4d`. Working tree clean at review time (earlier concurrent store edits observed mid-wave-2 are folded into 25af725).
- **Date:** 2026-09-05.
- **Reviewed against:** grand-plan §5 Phase 3 Fix/work/Test lists; Phase-2 F13/F14/F16 lists; store/journal.go + transitionlog semantics; the authors' evidence READMEs (`docs/evidence/phase3/continuation/README.md`, updated `docs/evidence/phase2/durability/README.md`, `docs/evidence/phase2/e2e/README.md`).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee is not true as stated / a semantic is misleading in a way that affects operators or evidence; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW3-01 — MAJOR — `dependencyParkRefused` reuses `SCHEMA_MISMATCH`, an existing wire code with different, evidence-affecting semantics
- **Location:** `worker/worker.go` `dependencyParkRefused` (added in ac83eec); existing semantics: `proto/fabric/v0/task.pb.go:215` ("coordinator branches on a code rather than…"), `sched/admit.go:140,318` (`SCHEMA_MISMATCH`, `Retryable: false` — a worker/capability **filtered out at admission**), `internal/fp/fp.go` §8 (SCHEMA_MISMATCH = capability-contract mismatch, excluded from provider-failure statistics), `store/migrate.go:164,190` (capability contract upgrade). Test pins the code: `worker/worker_test.go:TestDelegateWaitWithoutContinuationContractIsRefused` asserts `Code(err) == "SCHEMA_MISMATCH"`.
- **Description:** The refusal is a *runtime dependency-state* outcome (a delegated child is still pending and the handler has no continuation contract), not a request-vs-capability schema mismatch. Every existing consumer of the code means "this capability/handler cannot satisfy this request contract" and is used to (a) branch coordinator decisions and (b) attribute placement evidence. A parked-parent refusal coded SCHEMA_MISMATCH can therefore be recorded as a capability-contract mismatch (filtered worker / filtered capability) rather than as the dependency-wait exclusion grand-plan Phase 7 requires, and an operator-facing `Complete`/task error says "schema mismatch" when the real cause is "no continuation contract to park on".
- **Suggested resolution:** Use a distinct code (e.g., `DEPENDENCY_UNSUPPORTED` / `CONTINUATION_REQUIRED`, non-retryable) or have the placement-evidence owner confirm that a *runtime* SCHEMA_MISMATCH completion is attributed exactly like a dependency wait (excluded from provider-failure statistics, recorded as workflow-blocked, never as a capability mismatch of the child's provider).

### FNDW3-02 — MAJOR — schema.revision seeding diverges between in-place and fresh-host projections for pre-revision journals, breaking the StateDigest oracle the wave itself relies on
- **Location:** `store/migrate.go` stamp (`INSERT … schema.revision … DO NOTHING`, runs only when `store.openStore` sees `protected == 0`, store/store.go:150-163); `store/journal.go` `EnableJournal` revision guard (reads the row only when `fabric_projection` exists); `store/schema_revision.go`; recovery/`materializeFromDir` (opens unprotected temp → migrate stamps); tests `TestGenesisStampsSchemaRevisionAndReplays` / adoption tests all genesis under rev-1 code.
- **Description:** Every *fresh* database (first genesis, full replay on a replacement host, checkpoint materialize) receives the `schema.revision=1` row from `migrate()` **outside the journal**. A *pre-revision protected projection upgraded in place* never gets the row (`migrate` is skipped when `fabric_projection` exists) until the operator explicitly runs `RecordSchemaAdvance(0,1)`. `schema_meta` is a journal table and `Store.StateDigest`/checkpoint images cover it, so for any legacy journal the in-place host and a fresh-replay host hold different schema_meta content (row present vs absent) — recovery-equality evidence (StateDigest comparisons) and checkpoint content diverge even though behavior is equivalent. No test covers a legacy (pre-revision) journal; all current tests stamp genesis under rev-1 code on both hosts and therefore cannot see the divergence. Additionally, the claim that the revision record is "journal-protected" is true only for advances — the initial stamp is migration-seeded on every fresh DB, so row presence never proves a journal record exists.
- **Suggested resolution:** Pin the legacy case with a test: genesis under a journal whose image has no revision row → (a) in-place reopen and (b) fresh-host full replay; assert schema_meta/StateDigest converge only after `RecordSchemaAdvance(0,1)` and document that adoption is mandatory before cross-host digest comparisons and checkpoint reuse for pre-revision journals. Optionally seed the stamp through the genesis record only (not via migrate on fresh replay of an existing journal), so replay state is journal-derived.

### FNDW3-03 — MINOR — `RecordSchemaAdvance` check-then-act is not serialized with its write
- **Location:** `store/schema_revision.go:107-145`: precondition reads (`s.SchemaRevision()` on the `s.r` pool, `schemaAdvanceHistoryIn(tx)` inside the tx) vs the write (`tx.Exec` upsert) — the `from == current` check happens outside the journal transaction that `begin()` serializes on `s.journal.mu`.
- **Description:** Two concurrent `RecordSchemaAdvance(0,1)` calls can both pass the `from` check before either commits, then both append their history entry → `schema.advances` records two entries for one actual advance (the revision value stays 1). Operator-invoked once in practice, but the function promises "preconditions checked before anything is written" and the check is not atomic with the write.
- **Suggested resolution:** Read the current revision and history inside the journaled transaction (after `begin()`), so the `from` match and the append are one serialized decision; add a two-goroutine race test.

### FNDW3-04 — MINOR — Engine mutex does not cover `List`/`committed`
- **Location:** `store/checkpoint_recovery.go`: `mu` added to Build/Recover/Trim/StageImport/FinalizeImport (25af725); `List()` (594-604) and `committed()` (563-…) call `inventory()` without holding `e.mu`.
- **Description:** FNDW2-09 asked for engine concurrency controls; the destructive/creating entry points are covered, but a concurrent `List` during `Trim` can race `os.RemoveAll` (a manifest read may fail mid-list and the entry is silently skipped, or the list returns a stale dir). Benign in practice but the engine now advertises "safe under concurrent use" without covering its read surface.
- **Suggested resolution:** Lock `List`/`committed` too (or document the read-only exception); add the read surface to the race test.

### FNDW3-05 — MINOR — `Trim(log == nil)` keeps a content-only path that reproduces the FNDW2-03 hazard, and it is untested
- **Location:** `store/checkpoint_recovery.go` `Trim` (`contentAndJournalValid` returns true when `log == nil`); all current callers/tests pass a log; no test exercises the nil-log branch.
- **Description:** The journal-aware repair only applies when callers pass the log. A future operator/tool that calls `Trim` without journal context (the doc even invites it: "log == nil for content-only retention") silently reverts to the exact behavior FNDW2-03 flagged — deleting the checkpoint `Recover` would use while keeping a newer content-valid, journal-conflicting one. Because every real caller has a journal, the content-only branch adds hazard without a demonstrated need.
- **Suggested resolution:** Require a non-nil log (remove the content-only branch) or, if it must stay, add a test that pins the mixed-generation hazard for `log == nil` and document the caller obligation at the call site.

### FNDW3-06 — MINOR — Refusal outcome tension: non-retryable SCHEMA_MISMATCH vs the "resumed attempt re-asks" story; the durable child is left with no defined owner
- **Location:** `worker/worker.go` (comment: "The child row is already durable; a resumed attempt under the same semantic key re-asks for that same child"); phase-3 README ("SCHEMA_MISMATCH, non-retryable"); worker tests assert attempt-loss (no `Complete`) at the worker only.
- **Description:** If the coordinator treats a non-retryable SCHEMA_MISMATCH completion as task-terminal, no resumed attempt exists and the already-durable child runs to completion orphaned (effects recorded, nothing adopts them; the deferred ownership/cascade work is out of wave scope, honestly disclosed). If it is treated as attempt loss with retry, the retry loop re-refuses deterministically (a hot fail-retry until the child completes, unless the scheduler bounds it). The worker-side change is correct per the contract, but which of these the coordinator does is unpinned by any test, and the orphaned-child outcome is the common path for non-continuation parents blocked at capacity 1.
- **Suggested resolution:** Add a coordinator-level integration test for a non-continuation parent whose child is pending: assert the task/attempt outcome (terminal vs retried-with-backoff), that the child is not cancelled, and that its terminal event reaches exactly the live bindings — before the Phase-3 exit claim uses this refusal as the deadlock fix.

### FNDW3-07 — NOTE — Workspace gate is a compile-tag proxy, not a runtime probe; linux registration never verifies the fd-relative gate can actually operate
- **Location:** `adapters/agentd/workspace_safe_linux.go:workspaceGateAvailable` (returns nil unconditionally); `workspace_safe_other.go` (error on `!linux`); `agentd.go:Register` calls it before `fabric.Provide`; build tags verified complementary.
- **Description:** The !linux fail-closed placement is correct and the `WorkspaceRoot` requirement is genuinely fail-closed before any advert (verified: only `cmd/fabric-worker` registers agentd, and its CLI already requires `-agentd.workspace`). The linux "gate" asserts only the build platform, not that the workspace root's filesystem supports the fd-relative operations `openSecureWorkspace` performs at run time — a linux node can still advertise agent.run and fail per-attempt if the gate cannot operate. Acceptable as a first step; register the residual as an operator note until a runtime probe exists.

### FNDW3-08 — NOTE — e2e 6c/6e repair is sound: the fallback branch is now genuinely exercised
- **Location:** `cmd/fabricd/recovery_e2e_test.go` (a8a81dc): `corruptNewestCheckpoint(t, ckDir)` now runs before the boundary reopen; a second engine instance probes `engine.Recover` directly and asserts `probeUsed.AppliedSeq == fallback.AppliedSeq`; the dead `corruptNewestCheckpoint` helper is now live; 6e all-corrupt refusal asserts `ErrCheckpointCorrupt` and no target on a fresh path (default branch in `OpenProtectedStore`, no full-replay fallthrough).
- **Description:** Verified by reading: the probe exercises the exact candidate loop the seam delegates to (probe on the same directory, then the seam open through `OpenProtectedStore` with correct digest + tail assertions), the probe target is cleaned up, and the newest-vs-fallback ordering precondition (`newer.AppliedSeq > fallback.AppliedSeq`) is asserted before corruption. Sound. (Note: two `CheckpointEngine` instances share the directory but are used sequentially, so the per-engine mutex gap is not exercised here.)

### FNDW3-09 — NOTE — ErrJournalTrimmed repair verified: no silent clamp remains and store open fails closed with a clear error
- **Location:** `transitionlog/nats.go` `Read` (from == 0 → retained FirstSeq; from < first → `ErrJournalTrimmed`); `transitionlog/log.go` sentinel; `store/repairs_test.go:TestEnableJournalOnTrimmedJournalFailsClosed`; `prefix_trim_test.go` updated expectations.
- **Description:** The wave-2 silent-clamp behavior is gone. Read-from-0 ("beginning") semantics are unchanged for untrimmed journals (FirstSeq == 1). Store opens on a trimmed journal now fail closed surfacing `ErrJournalTrimmed` with a retained-prefix message rather than a confusing "no authority barrier", and the replay/identity paths are protected. The still-missing piece (an EnableJournal reopen path for a recovered projection whose origin barrier was trimmed) remains documented as future work — not claimed here. Real-JetStream purge semantics (`NumDeleted`/absolute sequences after a head purge) remain unverified against a live server (fakeSpan only) — carried over from FNDW2-08.

### FNDW3-10 — NOTE — Evidence logs and diff claims verified
- **Location:** `docs/evidence/phase2/durability/` (repairs-*, residuals-*), `docs/evidence/phase3/continuation/`, `docs/evidence/phase2/e2e/*-wave35.log`.
- **Description:** repairs-new-tests = 8/8 PASS (ok 0.232s); residuals-new-tests = 7/7 PASS (schema revision + revocation); store full 2.011s, transitionlog 4.217s, race-store 4.628s, race-tl 1.042s, bus-nats exit 0, vet exit 0; phase-3 worker 0.593s / sched 21.482s / agentd 110.495s / cmd/fabric-worker exit 0, race exit 0, vet exit 0; e2e wave-35 verbose 28/28 (10.781s, exit 0) and race TestE2E (13.596s, exit 0) — all match the commit messages and README claims. New-test counts match (8 repair + 8 phase-3 + 7 residual). "No other files touched" statements per packet match each commit's diff (store packet touched only store/transitionlog/evidence; phase-3 packet only worker/sched/adapters/cmd-fabric-worker/evidence; e2e packet only cmd/fabricd + evidence).

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER found. In the exercised configurations: every corruption/conflict/ahead/missing-artifact/wrong-journal path fails closed without a target; `ErrJournalTrimmed` replaced the silent clamp so a trimmed prefix can never be skipped silently; Trim is journal-aware when given a log; e2e 6c/6e genuinely exercise the fallback branch and all-corrupt boundary refusal; the workspace/register guards fail closed before any advert; revision-ahead opens and genesis are refused before effects. Residual risks are the divergence in FNDW3-02 (in-place vs fresh schema_meta content for legacy journals — evidence-oracle breakage, not behavioral loss), the unowned-child outcome in FNDW3-06, and the SCHEMA_MISMATCH classification in FNDW3-01 (evidence/operator misattribution).

## TOP-10 pre-claim items

1. **FNDW3-01 (MAJOR)** — SCHEMA_MISMATCH is reused for runtime dependency-park refusal; existing code semantics and the placement-evidence filter (fp/admit) will misattribute it — pick a distinct code or get evidence-owner sign-off.
2. **FNDW3-02 (MAJOR)** — schema.revision stamp is migration-seeded on fresh DBs but absent on in-place legacy projections until an explicit advance; StateDigest/checkpoint content diverges between hosts for pre-revision journals, and no legacy-journal test exists.
3. **FNDW3-03 (MINOR)** — RecordSchemaAdvance from-check is not atomic with its write; concurrent advances double-record history.
4. **FNDW3-04 (MINOR)** — Engine mutex misses List/committed; "safe under concurrent use" claim incomplete.
5. **FNDW3-05 (MINOR)** — Trim(log==nil) content-only branch keeps the FNDW2-03 hazard and is untested — require a log or pin the branch.
6. **FNDW3-06 (MINOR)** — Non-retryable SCHEMA_MISMATCH refusal vs "resumed attempt re-asks" tension; coordinator-side outcome and orphaned-child handling unpinned.
7. **FNDW3-07 (NOTE)** — linux workspace "gate" is a compile-tag proxy, not a runtime probe; agent.run can still be advertised where the fd-relative gate cannot operate.
8. **FNDW3-08 (NOTE)** — e2e 6c/6e repair verified sound (probe assertion genuinely fires the fallback branch).
9. **FNDW3-09 (NOTE)** — ErrJournalTrimmed repair verified: no silent clamp; trimmed-log opens fail closed with a clear error.
10. **FNDW3-10 (NOTE)** — Evidence logs, exit codes, test counts, and per-packet file ownership all match the commits.

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./store/` → ok, 2.039s, exit 0 (includes repair/residual/schema-revision tests).
- `… go test -count=1 ./transitionlog/` → ok, 4.219s, exit 0 (ErrJournalTrimmed + prefix-trim tests).
- `… go test -count=1 ./worker/` → ok, 0.592s, exit 0 (refusal + park-failure tests).
- Evidence logs match claims (see FNDW3-10) — all exit files 0.
- Code positives by inspection: schema gate in `loadStagedGenesis` compares against `canonicalJournalSchema` before any append (FNDW2-04 fix verified, incl. empty-hash and future-revision refusals); Recover distinguishes empty/interrupted-only roots (ErrNoCheckpoint) from unreadable/corrupt sets (ErrCheckpointCorrupt); Trim keeps journal-valid fallback over newer content-valid, keeps sole bit-rotted evidence for inspection, sweeps only garbage; materialize uses random-token temp paths and `noReplaceRename` (os.Link, EEXIST → ErrCheckpointTargetExists — no silent overwrite, same-dir so no cross-fs issue); e2e 6c now corrupts before recovery and probes the chosen manifest; register guards run before `fabric.Provide` with complementary build tags.

## Could not verify

- Coordinator-level treatment of the SCHEMA_MISMATCH refusal (retry vs terminal) — no fabricd/sched integration test of the new worker path exists; worker-level tests only.
- Live-JetStream purge semantics behind `ErrJournalTrimmed`/span contiguity (fake-span models only).
- Darwin/other-platform behavior of the !linux gate (compile coverage only, disclosed).
- The long agentd/sched suites (110s / 21s runs) were not re-run; verified via their evidence logs.
- Whether any pre-revision (legacy) journal exists in deployed state that would trip the FNDW3-02 divergence in practice.
