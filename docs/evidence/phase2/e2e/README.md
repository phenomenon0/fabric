# Phase 2 — fabricd-boundary recovery end-to-end evidence

Date: 2026-09-05 (packet 1) and follow-up integrator packet wiring
verified-checkpoint recovery into the fabricd boundary (2026-09-05), plus the
Wave-3.5 repair packet fixing review finding FNDW2-01 (2026-09-05). Scope: the
durable-agent recovery path at the `cmd/fabricd` boundary, local only.

Revision pointer (FNDW2-10): the 28/28 suite, race and checkpoint-scenario
claims below were first recorded on the dirty tree at `f4b054c` (packet run
time) and are attached to the commit that wrapped the wave, **`3525592`
("feat(phase2): verified checkpoints, staged genesis, prefix-trim reads,
fabricd recovery e2e")** — that commit carries `cmd/fabricd/app.go`,
`cmd/fabricd/recovery_e2e_test.go`, the `main.go` delegation and this evidence
dir. The Wave-3.5 repair packet below re-ran and re-recorded the same claims
after fixing the 6c dead-code finding; current worktree `HEAD` is `7532061`
with unrelated concurrent-agent dirt under `store/`, `worker/`,
`adapters/agentd/`. "No commits" statements in the body refer to packet-run
time and are superseded by `3525592` for the final tree.

## What this proves and at which seam

`cmd/fabricd` is the coordinator binary: one process, one SQLite projection,
one replicated transition journal on a NATS quorum. Phase 2's exit gate
(grand-plan §5 Phase 2, "Crash before append, after append/before
acknowledgment, and before local SQLite commit… Compare recovered rows,
dependencies and artifact hashes") is driven here end to end at that boundary.

Two seams are used, and they are labeled because they are different:

1. **Live coordinator (scenario 1).** The real `serve()` (production startup
   path) runs in the test process against a temporary data dir and a real
   three-replica NATS cluster with file storage and `SyncAlways`. A real
   capability worker joins the coordinator's bus; the test submits through
   fabricd's authenticated HTTP control surface (`POST /call`, the same
   boundary an operator client uses), waits for the acknowledged completion,
   stops the coordinator, restarts it against the same dir and journal, and
   re-issues the identical idempotent call. This is the true process-restart
   story minus an actual `SIGKILL`.
2. **Protected-store seam (scenarios 2–5).** The crash windows Phase 2 lists
   sit *inside* store's synchronous commit path (journal append → receipt
   check → projection save → SQLite commit). A running fabricd cannot be
   crashed at exactly that instruction in-process, so these tests drive the
   same wiring `serve()` runs — bus → transition log → term barrier →
   `store.OpenJournal` — through `cmd/fabricd/app.go`'s `OpenProtectedStore`
   (a faithful reproduction of `serve()`'s `-journal` branch) and inject
   faults at the `transitionlog.Log` append/acknowledgment boundary with the
   `JournalFault` decorator. The fault semantics are the process-crash
   semantics: a record that committed to the log while the SQLite
   transaction never committed is exactly what a kill between the two leaves
   behind, and restart replays it. No store or production code was modified
   to enable this; only test-side decorators at an existing interface.
3. **Checkpoint-aware boot path (scenario 6, follow-up + repair packets).**
   The store agent's `CheckpointEngine` (store/checkpoint_recovery.go —
   read-only here) is wired into `OpenProtectedStore`: when a checkpoint root
   is configured and the projection file is absent, boot first attempts
   `CheckpointEngine.RecoverToStore` (newest retained checkpoint that verifies
   against its parts *and* this journal, materialized onto the fresh target),
   and only then lets the existing `OpenJournal` path replay the journal
   suffix. `ErrNoCheckpoint` (empty root) falls back to today's full replay
   unchanged; a corrupt newest checkpoint falls back to the next valid
   retained one; a corrupt/conflicting set fails closed; an existing database
   is never a recovery target (plain reopen, preflight authoritative).
   Building a checkpoint remains an operator-invoked step: this seam only
   consumes what an operator built (engine API: `Build` against the live
   journal-backed store and the same transition log, e.g. before a planned
   shutdown).

   **Plain scope statement (FNDW2-05): checkpoint recovery is wired at the
   `OpenProtectedStore` boot seam used by the recovery tests — NOT into
   `serve()`. The production daemon has no checkpoint flag yet: `serve()` in
   `cmd/fabricd/main.go` still calls `store.OpenJournal` directly and nothing
   builds checkpoints on its behalf.** The Phase-2 gate claim made by this
   evidence is therefore **"checkpoint recovery proven at the store layer +
   the fabricd boot seam that mirrors serve()'s `-journal` wiring"** — not
   "the shipped binary recovers from checkpoints". Threading a
   `-checkpoint-dir` (and an optional build-on-shutdown hook) into `serve()`
   is pending integrator wiring, exactly as the Wave-2 review recorded.

## Files changed (this packet's ownership)

| File | Change |
|---|---|
| `cmd/fabricd/app.go` (new) | Exported `Run` (the entrypoint `main` delegates to, unchanged behavior); `OpenProtectedStore` (serve's protected-mode wiring as a harness seam; follow-up packet adds an optional `checkpointDir` that attempts `CheckpointEngine.RecoverToStore` on a fresh target before the unchanged `OpenJournal` path); `JournalFault` (one-shot fault hooks: fail-before-append, lost-ack, poisoned receipt). |
| `cmd/fabricd/main.go` (delegation only) | `run()` now returns `Run(ctx, stop, cfg, slog.Default())` from app.go instead of calling `serve` directly; flags/config/serve untouched. |
| `cmd/fabricd/recovery_e2e_test.go` (new) | Five scenario tests plus helpers. Wave-3.5 repair (FNDW2-01): scenario 6c now actually bit-flips the newest retained checkpoint on disk before reopening and asserts the engine falls back to the older manifest; the all-corrupt negative is scenario 6e (deletes every part file — an idempotent corruption — and asserts boundary refusal with no target created). |
| `docs/evidence/phase2/e2e/` (this dir) | Evidence logs (attached to `3525592`): `fabricd-suite-verbose.log`, `fabricd-suite-repeat.log`, `fabricd-race-e2e.log`, `fabricd-store.log`, `fabricd-vet.log`, `revision.txt`, `changed-files.txt`. Wave-3.5 repair re-runs: `fabricd-suite-verbose-wave35.log`, `fabricd-race-e2e-wave35.log`, `fabricd-vet-wave35.log`. |

All other files are untouched (read-only for this packet). The store/ agent's
concurrent work — `store/checkpoint_recovery.go` + tests, staged-genesis
support in `store/journal.go` (`JournalConfig.StagedGenesis`), and
trimmed-prefix journal support in `transitionlog/nats.go` — is read-only here.
This packet wires the `CheckpointEngine` into the fabricd boot seam; the
staged-genesis and trimmed-prefix journal features are the store agent's
operator tooling and are **not** threaded into fabricd (documented, not
claimed).

## Scenario table

| # | Scenario (grand-plan Phase 2 wording) | How injected | Outcome | Result |
|---|---|---|---|---|
| 1 | Acknowledged work survives restart; rows/IDs/sequence/artifact hashes equal | Real `serve()` on temp dir + NATS quorum; HTTP `/call` with a live bus worker (durable agent); graceful stop, restart, idempotent re-issue | Same durable TaskID returned, handler ran exactly once across the restart, task row and event journal byte-identical before/after, journal identity unchanged, applied sequence monotonic, `Durability() = journal, live` | PASS — `TestE2EAcknowledgedDurableAgentWorkSurvivesFabricdRestart` |
| 2a | Crash after append / before acknowledgment — no lost or duplicated work | `JournalFault.ArmDropAck`: record commits to the NATS journal, `Append` reports `ErrAmbiguous` | Store resolves the identical CommandID; operation acknowledged; exactly one journal record (marker count = 1); sequence advanced once | PASS — `TestE2EProtectedFaultWindows…` |
| 2b | Crash between append and local SQLite commit | `JournalFault.ArmPoisonReceipt`: record commits remotely, receipt cannot match, store refuses the write and fails closed (`WriteStopped`, last-write error) | Nothing acknowledged pre-restart; restart at term+1 replays the committed record onto SQLite exactly once; re-submitting the same idempotency key returns `existing=true` with the same id; `AppliedSequence == journal head` | PASS — same test |
| 2c | Restart must not duplicate acknowledged work; reconcile by stable command identity | Acknowledged op, stop, restart at term+1, identical idempotent re-issue | Same id, journal marker count still 1, applied sequence never regresses, `AppliedSequence == head` after replay | PASS — same test |
| 2c′ | Checkpoint publication window | Honest adaptation: the projection position (`fabric_projection.applied_seq`) advances atomically inside the same `BEGIN IMMEDIATE` as the journaled transaction (store/journal.go `saveProjection`), so the crash window around "append durable but projection not advanced" is exactly 2b, and "checkpoint published but ack lost" is exactly 2c. Verified checkpoint *objects* are now built by the store agent and consumed at this boundary (scenario 6) | Covered by 2b/2c + 6 below; documented | PASS (adapted) |
| 3 | Recovery onto a FRESH database (delete SQLite, keep journal/artifacts) | Remove `fabric.db` (+ `-wal`/`-shm`), keep journal + object store; reopen | Replay reconstructs identical task rows and events (full-row JSON equality), the custom queue row, applied == journal head; content-addressed artifact re-verifies and its bytes are hash-identical | PASS — `TestE2ERecoverOntoFreshProjectionPreservingRowsAndArtifactHashes` |
| 4 | Wrong journal / schema mismatch / missing or corrupt artifact → fail closed, no silent loss | (a) Bind projection to an unrelated cell journal → refused "belongs to a different journal". (b) Corrupt stored `schema_hash` via direct SQL → refused "projection schema differs". (c) Submit referencing an artifact never uploaded → commit refused, nothing appended. (d) Delete a committed object, wipe projection, replay → recovery fails closed with a clear artifact error; restore the object → recovery resumes and rows equal the pre-loss snapshot | All four refusals returned clear errors before any state change; no partial loss; recovery resumable | PASS — `TestE2EFailClosedOnWrongJournalSchemaMismatchAndLostArtifacts` |
| 5 | Stale writer restart (older term/epoch) → rejected or fenced | Open a fresh projection over a journal whose head term is 3 with a term-1 writer claim | Refused with `transitionlog.ErrFenced` before any write; current-term projection still opens and matches the head; journal barriers exactly [1 2 3], no term regression anywhere | PASS — `TestE2EProtectedFaultWindows…` (stale-writer section) |
| 6a | Verified checkpoint + journal suffix recovery at the fabricd boundary (grand-plan: "Recover from a verified checkpoint plus journal suffix") | Live journal-backed store (real cluster); `engine.Build` at applied seq S; more committed work after S (a real suffix); close and delete the projection; reopen through `OpenProtectedStore` with the checkpoint root | Recovered store digest equals the live state (StateDigest), `AppliedSequence == journal head` (checkpoint S + suffix), journal identity preserved (checkpoint `JournalID` == projection origin before and after), suffix task present, recovered projection stable across a plain reopen | PASS — `TestE2ECheckpointRecoveryAtTheFabricdBoundary` |
| 6b | No retained checkpoint → fall back unchanged | Same boot with an empty checkpoint root vs. no root at all | Both recoveries produce the identical StateDigest and reach the head; empty root reports no checkpoints | PASS — same test |
| 6c | Corrupt newest checkpoint with valid retained fallback (FNDW2-01 repair: corruption is actually injected on disk) | Bit-flip the newest retained checkpoint's first part file; assert the engine's `Recover` (the call the seam delegates to) returns the **older** checkpoint's manifest; reopen through the checkpoint root | Engine fallback probe returns the older checkpoint's `AppliedSeq`; seam recovery succeeds, digest equals live state, `AppliedSequence == journal head` (fallback + full suffix), tail task present | PASS — `TestE2ECheckpointRecoveryAtTheFabricdBoundary` (repaired) |
| 6e | Every retained checkpoint corrupt at the boundary → fail closed (no target, no full-replay fallback) | Delete part files of all retained checkpoints; attempt recovery onto a fresh target through the checkpoint root | Refused with `store.ErrCheckpointCorrupt` (the corrupt set is not conflated with "no checkpoint", so no silent full-replay fallback); no recovery target file created | PASS — same test |
| — | Process-level `kill -9` crash at an arbitrary instruction | Impossible deterministically in-process without infrastructure changes; crash windows are modeled at the append/ack seam (above). The "dead owner's lease is waited out" behavior is separately pinned by the existing `TestClaimLeadershipWaitsOutADeadOwnersLease` | — | SKIP — documented reason |
| — | Independent-host loss (Phase 10) | Requires multiple physical hosts/disks; explicitly out of scope of this local packet | — | SKIP — documented reason |

## Commands and exit codes

All commands run from `/home/omen/Documents/Project/fabric` with
`GOTOOLCHAIN=auto` (toolchain go1.25.13, the module floor).

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -v ./cmd/fabricd/...` | exit 0 — 28/28 PASS incl. all pre-existing fabricd tests | `fabricd-suite-verbose.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s ./cmd/fabricd/...` (repeat, determinism) | exit 0 | `fabricd-suite-repeat.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestE2E' ./cmd/fabricd/` | exit 0 — no races | `fabricd-race-e2e.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s ./store/...` | exit 0 — store suite stays green (store/ not edited here) | `fabricd-store.log` |

Per grand-plan §7 the whole-repo suite was deliberately **not** run: store/ and
other packages are owned by concurrent agents working in the same tree. The
store package itself is run above because this packet's seam consumes it.

## Wave-3.5 repair verification (FNDW2-01 fix, re-run 2026-09-05)

After restoring the missing `corruptNewestCheckpoint` call (scenario 6c) and
the 6e all-corrupt negative, re-run on the repair working tree (HEAD
`7532061`, cmd/fabricd tree unchanged from `3525592` apart from the repair):

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -v ./cmd/fabricd/...` | exit 0 — 28/28 PASS (incl. repaired `TestE2ECheckpointRecoveryAtTheFabricdBoundary`) | `fabricd-suite-verbose-wave35.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestE2E' ./cmd/fabricd/` | exit 0 — no races | `fabricd-race-e2e-wave35.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet-wave35.log` |

The repair changed no production code (`cmd/fabricd/app.go` and `main.go`
untouched by Wave 3.5); it repaired the test so scenario 6c exercises the
fallback branch it claimed, and renamed the all-corrupt negative to 6e.

## Limitations — what this "e2e" does and does not prove

- **Local single host, single process.** The NATS quorum is three servers
  inside the test process on one machine and one disk class. This proves the
  protocol behavior of journaling, fencing, replay and fail-closed recovery; it
  does **not** prove independent-host or host-and-disk-loss durability, which
  grand-plan §5/§10 keeps for the staged deployment (Phase 10 exit: "isolated
  tests prove protocol behavior; independent-host durability remains Phase 10").
- **Crash windows are seams, not SIGKILLs.** The "process died between append
  and acknowledgment/commit" windows are opened with a decorator at the
  `transitionlog.Log` interface (a real quorum commit followed by a lost or
  poisoned acknowledgment), which produces the identical durable state a crash
  leaves (journal record committed, SQLite transaction not) and exercises the
  identical restart/replay path. A literal kill at an arbitrary instruction is
  not reproducible deterministically in-process.
- **The worker half of the durable agent is in-process.** The capability
  worker is `fabric.Open` in the same test binary; the coordinator restarts
  while that worker stays connected, mirroring a coordinator-only restart.
  agentd-level continuation/checkpoint semantics are out of this packet's
  scope (other packets/phases own them).
- **Applied rows are verified at append and at replay, not re-verified on a
  plain restart.** Scenario 4(d) deliberately shows this: once a record has
  been applied to the projection, restarting does not re-hash its artifact —
  verification guards the commit and the replay boundaries, and only a fresh
  projection (or a replayed suffix) re-verifies. That is the store's design and
  is why scenario 4(d) wipes the projection to prove the replay guard.
- **Timing.** Tests use temporary directories, a fixed clock origin for
  submitted rows, and no wall-clock assertions beyond readiness waits; a
  restarted coordinator may legitimately wait out a predecessor lease record
  (up to the 30 s cell TTL) when a graceful release races a renewal, which the
  test tolerates the same way production `claimLeadership` does.
- **Checkpoint recovery is seam-proven, not daemon-proven (FNDW2-05).**
  Neither recovery nor building is reachable from the shipped `serve()`:
  `OpenProtectedStore`'s checkpoint path is invoked only by these tests, and
  there is no operator flag. The gate claim for checkpoint recovery is "store
  layer + fabricd boot seam (mirror of serve()'s `-journal` wiring)", not
  "the fabricd binary recovers from checkpoints". Building stays an
  operator-invoked engine call
  (`store.NewCheckpointEngine(dir, …).Build(ctx, store, transitionLog)`)
  against the live journal-backed store and the cell's transition log until
  integrator wiring threads a `-checkpoint-dir` into `serve()`. Checkpoints
  and manifests are purely local files under the engine dir.
- **Trimmed-prefix journals and staged genesis are not wired at fabricd.**
  The store/transitionlog agents added journal-prefix-trim semantics (a
  trimmed journal opens fail closed rather than skip history) and staged
  oversized genesis imports (`JournalConfig.StagedGenesis`); both are
  operator tooling owned by the store packet and are not exercised through
  this boundary. Scenario 6 runs on full-history journals, which is the
  supported fabricd configuration until an operator-facing trim/compaction
  path exists.
