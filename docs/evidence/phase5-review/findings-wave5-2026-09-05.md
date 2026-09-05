# Wave-5 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-5, per the repo rule that a different agent reviews each change, before the Phase-3/Phase-4/Phase-5 gates are claimed. Read-only; single deliverable file.
- **Commits reviewed:** `44e941a` (journey-7A placement pin + migration e2e + sched/worker/root/broker FNDW4 parts) and `d4e1ac4` (store FNDW4-01/-02/-03/-05 + evidence); HEAD `d4e1ac4` = `d4e1ac4a2f68f5d0b0f4f4e21112f6ac4dc2db59` (amend of `3f08635`).
- **Date:** 2026-09-05.
- **Reviewed against:** grand-plan Phase 3/4/5 gates; frozen CT14 (remote-capacity-locality rejection) and journey-7A source-node locality; store/journal.go replay + revision semantics; FNDW4 findings (01-06); the authors' evidence READMEs (`docs/evidence/journey7-placement/`, `docs/evidence/phase3/migration-e2e/`, `docs/evidence/phase4/fndw4/`, updated durability/residuals READMEs).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable silent-corner in a shipped API; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW5-01 — MAJOR — The `required-node:` pin prefix is not reserved: a plain Scope preference can silently become (or silently stop being) a hard fence
- **Location:** `fabric.go:933` (writer: `scope = "required-node:" + spec.RequiredNode`); `sched/place.go:563-568` and `worker/worker.go:2127-2132` (`CutPrefix`; `node == ""` → **not** pinned); `validateTaskSpec` (root) validates RequiredNode syntax and RequiredNode-vs-Scope exclusivity but never checks a *Scope-only* value against the reserved prefix.
- **Description:** Two silent corners in a hard-locality API whose own doc says it "fails closed": (a) `fabric.Scope("required-node:node-x")` (a preference typo) is stored verbatim, then place/worker parse it as a hard pin — the job waits forever on a node the user only meant as a preference; (b) `fabric.Scope("required-node:")` (empty node) carries the prefix but both parsers return `not pinned` — the value *looks* like a fence and is silently treated as an ordinary (inert) preference, i.e. the CT14 fence silently disappears for that submission. Neither path errors, contradicting the wave's own fail-closed framing ("Node+Scope combo and bad tokens fail closed" — a reserved-prefix Scope is neither).
- **Suggested resolution:** In `validateTaskSpec`, refuse any non-empty `Scope` that starts with the reserved prefix (or has the empty-node shape) with `ErrSchemaMismatch`; the prefix must be a reserved namespace that only the `RequiredNode` path may write.

### FNDW5-02 — MINOR — The pin encoding prefix is duplicated as raw literals in three files plus tests, with no shared constant
- **Location:** `fabric.go:933` (writer literal), `sched/place.go:564` and `worker/worker.go:2128` (parser constants), plus literal `"required-node:A"`/`"required-node:node-x"` strings in root/sched/worker tests. Contrast: the same wave centralized the dependency-block format into `store.DependencyBlockPrefix` precisely to prevent this class of drift.
- **Description:** Writer and parsers are each pinned by *separate* literal tests, and the root e2e (`TestNodePinnedJobRunsOnTheRequiredNodeAndNeverRemoteCapacity`) couples writer→placer→worker for the accept direction, so today a drift would be caught only if a human updates the wrong subset of literals inconsistently. But the format is a cross-package wire contract guarding a safety fence (CT14); a single exported constant (store is already imported by root, sched and worker) plus a writer==parser symmetry test would make a rename safe and auditable.
- **Suggested resolution:** Export one `RequiredNodeScopePrefix` constant (store or a small shared package) and have `fabric.go`, `place.go`, `worker.go` and the tests reference it; add a literal test asserting writer encoding round-trips through both parsers via the shared constant.

### FNDW5-03 — NOTE — Worker wrong-node refusal uses `SCHEMA_MISMATCH` + retryable; semantics and attempt accounting in the stale-coordinator window are unpinned
- **Location:** `worker/worker.go` assign-time refusal (`refuse(ack, "SCHEMA_MISMATCH", true, "job requires node …")`), pinned by `worker/worker_test.go` ("refuses. Retryably: nothing is wrong with the task…").
- **Description:** Placement guarantees wrong-node assigns never occur in steady state, so this is defense against a stale/replayed (pre-pin) coordinator or a raced grant — but the class chosen is `SCHEMA_MISMATCH`, which fp/placement-evidence consumers read as capability-contract mismatch (the FNDW3-01 principle), and `retryable=true` means a wrong-node refusal is an attempt-level retry, not a hold. In a mixed-version window (old coordinator dispatching a pinned job to wrong nodes while the required node is offline), the job could burn attempts/fail instead of waiting on its pin, which the placer itself would never do. No coordinator-level test exercises a wrong-node AssignAck refusal.
- **Suggested resolution:** Confirm with the coordinator/evidence owner how a retryable `SCHEMA_MISMATCH` refusal is attributed and whether it can consume attempts; if wrong-node is meant as "retry elsewhere", consider a dedicated non-misattributed code (e.g., `NODE_MISMATCH`) or document that this window is fail-fast defense only; add a coordinator test for a stale wrong-node grant.

### FNDW5-04 — MINOR — One wall-clock second creeps into the pin e2e, against the "no wall-clock assertions" rule
- **Location:** `nodepin_test.go` (`context.WithTimeout(…, time.Second)` on the pinned-to-absent-node Await, commented as "a full second of waiting with no result is the job being held").
- **Description:** The load-bearing assertions are state-based (task not succeeded/running/leased, `LeaseNode` empty) — a slow CI machine cannot falsely pass or fail those; the 1 s wait is belt-and-braces. Still, it is the only real-time wait in the new tests and its comment invites the interpretation that the timeout itself is the proof.
- **Suggested resolution:** Drive the wait off the coordinator's clock (migtest-style Advance or a store-watch on state) or shrink to a readiness-bound wait; at minimum reword the comment to make the state assertions the proof.

### FNDW5-05 — MINOR — Stale "0 -> 1" adoption comments; layered evidence claims superseded by the combined commits
- **Location:** `store/journal.go:220` (`adoptLegacyRevision appends the journaled 0 -> 1 …`) and `:350` ("0 -> 1 transition at this open") — the code records `0 -> CurrentSchemaRevision` (= 2); `docs/evidence/phase3/migration-e2e/README.md` states revision `c7c9f52`, "working tree, no commits made by this packet", and "fabric.go was not modified" — both true at packet time but superseded by 44e941a (which does modify `fabric.go` and commits the packet).
- **Description:** Doc/comment drift of the same kind the wave fixed elsewhere; the layered README needs a revision pointer so a gate reader does not misread "no existing file was edited" as applying to the final tree.
- **Suggested resolution:** Update the two comments to "0 -> current"; add a revision/commit pointer line to the migration-e2e README.

### FNDW5-06 — NOTE — Migration e2e soundness: real coordinator/workers/NATS, modeled workspace; disclosed SKIPs are honest; one unused harness field
- **Location:** `migtest/migtest.go` (real `sched.New` + `worker.New` over one embedded NATS server; shared fake clock; `RestartCoordinator` asserts epoch advance; `AdvancePastLeases` loops on store state); `cmd/fabricd/migration_e2e_test.go` (MIG-1/2/3); `migtest.Fx.objDir` field declared, never assigned.
- **Description:** MIG-1/2/3 genuinely drive the real coordinator REAP/place/delegate/onComplete/wake lanes, distinct worker identities and a real server; the workspace mirror/ledger is a faithful model handler (the real agentd facade across two workers is a disclosed SKIP; agentd exactly-once on one node is proven elsewhere). Effect accounting distinguishes handler entries (A@1, B@2) from effects (1) — trustworthy. RestartCoordinator correctly models a takeover (dead-lease lapse on the fake clock, epoch strictly greater). Runs are fast (3 tests in 0.427 s) and race-green. Minor: `objDir` is dead weight; layered-README caveat is FNDW5-05.
- **Suggested resolution:** Remove the unused `objDir` field or use it; nothing else required.

### FNDW5-07 — NOTE — CancelIfUnreferenced atomicity and cascade integration verified (FNDW4-02 closed)
- **Location:** `store/tasks.go` `cancelWhere`/`CancelIfUnreferenced`; `store/dependencies.go` cascade now calls `CancelIfUnreferenced`; `store/owned_cancel_test.go:384` (`TestCancelIfUnreferencedRefusesWhenLiveParentBindsMidCascade`).
- **Description:** The live-parent `NOT EXISTS` is appended to the cancel UPDATE inside the same `BEGIN IMMEDIATE` (dsn `_txlock=immediate`) as the state write; because the transaction holds the reserved lock from begin, no competing `BindDependency` can commit between the predicate's read and the cancel — a racing bind either lands first (cancel refused, child survives) or is blocked until the child is already cancelled. Plain `store.Cancel` semantics are unchanged (moved=false → `ErrNotFound` for already-terminal/unknown). The test models the race sequentially (bind durably, then cancel) rather than hammering a concurrent goroutine; given the serialization argument that is a faithful deterministic model, but a true concurrent `-race` variant (bind goroutine racing the cascade) would pin the guarantee against future refactors.
- **Suggested resolution:** Add a goroutine-based race variant of the mid-cascade bind test.

### FNDW5-08 — NOTE — Pre-column rev-1 refusal verified (FNDW4-01 closed as fail-fast, tooling still separate)
- **Location:** `store/journal.go` (`journalShapeHasRevision2Columns` gate placed after the storedSchema check, before the revision guard/adoption/replay/any write); `ErrSchemaMigrationRequired` names the missing joint-migration tool; tests cover recorded-revision-1 and no-recorded-revision pre-column DBs plus same-shape legacy adoption (0→2).
- **Description:** A genuinely pre-rev-2 protected projection now fails closed at open with an actionable error instead of opening and failing per-write/per-cycle; same-shape legacy (columns present, no revision row) still reaches adopt-on-open. Placement is before any mutation (openStore performs no writes on protected DBs). This is the correct interim for FNDW4-01 until the joint migration tool ships (still absent; refusal message names it). No regression found for current-shape DBs (full suite green).
- **Suggested resolution:** None for this commit; the joint tool remains the standing F16 item the sentinel points at.

### FNDW5-09 — NOTE — Ctx-variant wrappers, shared-ownership recording, and block-reason centralization verified
- **Location:** `resourcebroker/broker.go`/`gate.go` (legacy methods delegate to `…Context(context.Background(), …)`; validation stays before queueing in the ctx variant; parity + FIFO-under-cancel tests `gate_ctx_test.go`); `sched/coordinator.go` `childSharedWithLiveParent` + `delegateBinding(…, shared)` at both bind sites (lookup-first and create paths); cascade belt clause for `shared` children; `store/dependencies.go` `DependencyBlockPrefix`/`Reason`/`Parse` used by all writers (SuspendDependency, worker Block) and readers (Await, onBlock, WakeReadyDependencies) — no raw `"dependency:"` literals remain outside the constant (grep-verified).
- **Description:** FNDW4-03/-04/-05 are implemented as claimed. The second-parent `shared` marking has no end-to-end producer yet (deferred shared-child producer), so the coordinator-side marking is exercised only by tests/`childSharedWithLiveParent` — consistent with the standing deferral. The ownership column remains belt; the live-parent predicate is the source of truth.
- **Suggested resolution:** None required; the shared-child producer deferral should stay explicit in the Phase-3 gate claim.

### FNDW5-10 — NOTE — Evidence logs, exit codes and test counts match the diffs; no proto/fp drift this wave
- **Location:** `docs/evidence/journey7-placement/` (j7-tests/race/vet exit 0; 8 new pin tests across root/sched/worker + 3 gate-ctx tests), `docs/evidence/phase4/fndw4/` (fndw4-tests/race/vet EXIT=0), `docs/evidence/phase3/migration-e2e/` (MIG 3/3 PASS in 0.427s; race 2.478s; fabricd suite 10.853s, exit 0), durability/residuals fndw4 logs (store 2.37s, sched 21.6s, root 24.1s, worker 0.6s — exit 0; pre-column refusal 2 subtests + same-shape adoption PASS).
- **Description:** `proto/fabric/v0/` and `internal/fp` are untouched by both commits (no Capability/capProto change; the pin rides the existing scope/Envelope fields), so no fingerprint rotation was required — verified by diff stat. Quick re-runs below confirm the evidence.
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER found. Cancels, cascade, placement, migration and adoption paths all fail closed or are journal-atomic as claimed; the CT07 bind-vs-cancel race is closed by the same-transaction predicate; pre-rev-2 protected projections are refused before any write; the pin filter plus the assign-time refusal keep CT14 from being violated in steady state. Residual risks are the two silent Scope corners (FNDW5-01 — a fence can be silently imposed or silently dropped by a preference value), the stale-coordinator wrong-node refusal window (FNDW5-03), and the still-absent joint schema-migration tool (FNDW5-08's pointer).

## TOP-10 pre-claim items

1. **FNDW5-01 (MAJOR)** — The `required-node:` prefix is not reserved: a Scope-only value can silently become a hard pin (indefinite wait) or silently demote the pin to an inert preference (`Scope("required-node:")`) — reject reserved-prefix Scope values in validateTaskSpec.
2. **FNDW5-02 (MINOR)** — Pin encoding prefix duplicated as literals in fabric.go/place.go/worker.go + tests; centralize into one shared constant with a writer==parser symmetry test (as was done for DependencyBlockPrefix).
3. **FNDW5-03 (NOTE)** — Worker wrong-node refusal is SCHEMA_MISMATCH+retryable; attribution/attempt accounting in the mixed-version stale-coordinator window unpinned.
4. **FNDW5-04 (MINOR)** — One wall-clock second in the root pin e2e (belt-and-braces; state asserts are load-bearing).
5. **FNDW5-05 (MINOR)** — Stale "0 -> 1" adoption comments (code does 0 -> current=2); layered migration-e2e README superseded by the combined commit.
6. **FNDW5-06 (NOTE)** — MIG-1/2/3 sound (real coordinator/workers/NATS; modeled workspace disclosed; fast + race green); unused `objDir` field.
7. **FNDW5-07 (NOTE)** — CancelIfUnreferenced journal-atomicity verified; sequential test models the race faithfully; a goroutine `-race` variant would pin it.
8. **FNDW5-08 (NOTE)** — Pre-column rev-1 refusal verified (fail-fast before replay/adoption/writes; same-shape 0→2 adoption preserved); joint migration tool still outstanding.
9. **FNDW5-09 (NOTE)** — Ctx-variant parity, shared-ownership recording at both bind sites, and block-reason centralization verified (no raw `dependency:` literals left).
10. **FNDW5-10 (NOTE)** — No proto/fp drift this wave; evidence logs, exit codes and test counts match the diffs.

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./store/ ./resourcebroker/ ./sched/` → ok, exit 0 (store 2.231s, resourcebroker 0.065s, sched 21.490s).
- `… go test -count=1 -timeout=300s -run 'TestE2EMig|TestNodePin' ./cmd/fabricd/` → ok, 0.408s, exit 0 (MIG-1/2/3 + any pin-named fabricd tests).
- Evidence cross-checked against the diffs (see FNDW5-10): all `.exit`/EXIT markers 0; MIG verbose 3/3 PASS; pre-column refusal (2 subtests) + same-shape adoption PASS; gate-ctx parity/FIFO tests present.
- Code positives by inspection: pin filter runs before capability/room/preference terms in `rank()`; the +20 scope preference is inert for pinned tasks; delegated child turns inherit the pin (`coordinator.go:1004` `Scope: parent.Scope`); worker refusal sets `Free` and reserves nothing; `requiredNodeOfScope` mirrors are identical; the root e2e couples writer→placer→worker for the accept direction; rev-1-recorded and no-revision pre-column DBs both refused before replay.

## Could not verify

- Coordinator-level handling of a wrong-node AssignAck refusal (retry loop / attempt budget) — no such test exists (FNDW5-03).
- A genuinely concurrent (goroutine) bind-vs-cancel race under `-race` (sequential model only; FNDW5-07).
- Real-agentd-facade migration across two workers (disclosed SKIP; modeled workspace only).
- Long root (24s) / agentd / full `./...` suites — verified via evidence logs only; the full-suite wave5 log shows all packages ok with exit 0 (not re-run here).
