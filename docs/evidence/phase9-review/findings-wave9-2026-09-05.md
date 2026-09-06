# Wave-9 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-9, per the repo rule that a different agent reviews each change. Read-only; single deliverable file.
- **Commits reviewed:** `a3d7773` (store schema rev 3: journaled grants+leases), `828b57a` (root effectgrant/effectrequest + fabric-worker composition + fabricd StoreAuthority store-backed), `7e595d1` (amend incl. FNDW8-01/-02 wiring + lease-object binding + index fixes), `caab118` (camera/stream fixtures, checker only); HEAD `7e595d1`.
- **Date:** 2026-09-06 (review run; findings file named per the wave convention 2026-09-05 — the wave was authored early on 2026-09-06 CDT).
- **Reviewed against:** FNDW8 findings (01-05); grand-plan Phase 5 F10 scope; store/journal.go replay/fingerprint semantics; halgw claim/authority consumer contract; the evidence READMEs (`docs/evidence/phase5/{store-authority,issuance,composition}/`).
- **Concurrent in-flight edits (not reviewed, flagged):** uncommitted `adapters/halgw/session.go`(+test), `sched/onnode.go`(+test), `cmd/fabricd/gateway_phase6_e2e_test.go`, `docs/evidence/phase6/`, `M sched/coordinator.go` — none of the reviewed commits' files are touched by them (verified per-commit diffs).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable bypass; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW9-01 — MAJOR — The store-backed authority does not implement `LeaseBound`; the FNDW8-03 cross-object lease fix is inert for the one authority that actually holds real leases
- **Location:** `adapters/halgw/authority.go` (LeaseBound interface + VerifyEffect binding check at 537-553, skipped when `auth` does not implement LeaseBound); `cmd/fabricd/gateway_store.go` `StoreAuthority` implements Grant/RegistryStore/ObservedGeneration/RevocationEpoch/Lease but **no `LeaseEntity`** (grep-verified); the store's own lease rows carry `entity_id` (store/authority.go:115); 7e595d1's commit message claims "cross-object lease claims impossible even with a real lease authority".
- **Description:** VerifyEffect verifies the lease's object only when the authority implements `LeaseBound`. `StoreAuthority` — the store-backed authority of the F10 composition, the only authority that can issue and hold real journaled leases — does not, so a claim presenting any live lease (correct term/epoch, which the composition's own issuance records) can satisfy a lease-scoped fence for a different granted object: the binding check is skipped exactly where it matters. The dev authority legitimately lacks LeaseBound (it holds no leases), but the store-backed one has the entity on every row and simply does not expose it. The amend's claim overstates the fix.
- **Suggested resolution:** Implement `func (a *StoreAuthority) LeaseEntity(_ context.Context, leaseID string) (string, error)` reading the lease row's `entity_id` (through a small store helper, e.g. resolve-lease-with-entity), so VerifyEffect's `ReasonLeaseObjectMismatch`/`ReasonLeaseObjectUnverifiable` path is live under store-backed mode; add an SB test presenting a live lease for object B against a lease-scoped grant for object A and asserting `LEASE_LOST`.

### FNDW9-02 — MINOR — Stale flag/doc text contradicts the shipped modes
- **Location:** `cmd/fabricd/main.go:140` (`-gateway-authority` flag help: "store-backed is refused until durable grant rows exist in the store (F10)") and `cmd/fabric-worker/gateway.go:88-91` ("store-backed … refused on the worker … pending wave-9c").
- **Description:** fabricd now supports store-backed (828b57a) yet its own flag help still says store-backed is refused; the fabric-worker help references a "wave-9c" adapter that is the *fabricd* store-backed authority (workers cannot reach the coordinator store — correct refusal, stale reason text). Operators reading `-h` get the pre-wave-9 story.
- **Suggested resolution:** Update the fabricd flag help to "dev (grant directory) | store-backed (journaled store grants/leases)"; reword the worker refusal to "store-backed requires the coordinator's journaled store; run the gateway composition on the coordinator".

### FNDW9-03 — MINOR — Issuer-kind pinning in StoreAuthority is a structural assumption, not a stored fact
- **Location:** `cmd/fabricd/gateway_store.go:98` (mapping pins `IssuerKind: "coordinator-key"` because the row has no issuer-kind column); `store/authority.go` `IssueGrant`/`validateGrant` accept any non-empty `IssuerID`; the root wrapper `effectgrant.go:56-74` hardcodes `GrantIssuerCoordinator` but `store.IssueGrant` itself is public.
- **Description:** The mapping presents every store grant as coordinator-issued regardless of the row's `issuer_id`. Today that is sound because only the coordinator issuance surface writes rows (workers cannot reach the store) — but any future non-coordinator writer (an admin tool, a second issuer integration) would silently be presented as `coordinator-key` to `VerifyEffect`. The row should carry the issuer credential kind (or issuance must be gated by an authority-checked path), so the mapping is not an assumption.
- **Suggested resolution:** Add an `issuer_kind` column to `grants` (default `coordinator-key`, validated by issuance) and map it through; or gate `store.IssueGrant` behind a coordinator-only caller proof and record the structural assumption in the store API doc.

### FNDW9-04 — MINOR — Shape gate moved to the top of EnableJournal protects rev-1/rev-2 shapes earlier, but runs before the schema-revision guard, changing which error a mixed-shape DB reports
- **Location:** `store/journal.go` (journalShapeIsCurrentSchema now runs before `journalTables` introspection; rev-2 columns + rev-3 tables checked via sqlite_master/table_info) and the revision guard moved later.
- **Description:** The rev-2/rev-3 refusal still protects rev-1-shape DBs (they fail the rev-2-column checks) and now also refuses rev-2-era DBs (missing grants/leases tables) before any introspection/replay/write — no FNDW4-01 regression; protection is strictly earlier and broader. Two observations: (a) a *rev-2-era DB that was mid-upgrade* (columns present, tables absent) now reports `ErrSchemaMigrationRequired` rather than the revision guard's message — correct fail-fast, but the error no longer distinguishes "missing rev-3 tables" from "missing rev-2 columns"; (b) the check queries the writer pool (`s.w`) inside EnableJournal before the projection/fingerprint checks — no writes occur before it, so this is safe. Include the shape-gate predicates in a test that opens a hand-built rev-2-shape DB and asserts `ErrSchemaMigrationRequired` before any journal append.
- **Suggested resolution:** Optional message enrichment (name which of the rev-2 columns / rev-3 tables is absent); add the rev-2-shape open test.

### FNDW9-05 — MINOR — Root issuance is package-level functions over a bare store handle, not a Fabric method or an authorized surface
- **Location:** `effectgrant.go` (`func IssueGrant(st *store.Store, …)`, `RevokeGrant`, `Grant`), `effectrequest.go` (claim emission).
- **Description:** The coordinator-credential fix works (the root wrapper hardcodes `GrantIssuerCoordinator`), and carrier field-name constants exactly match the halgw `claimFromFields` decoder vocabulary (grep-verified: grant_id/principal_id/entity_id/capability_id/observed_generation/action_id/request_digest/expires_at_ms/data_class/destination_id/lease_id/authority_term/resource_epoch — no drift, no proto field silently assumed). But the entry points take a raw `*store.Store` and are reachable by any code holding one; there is no coordinator-epoch/identity gate on *who* may mint. Within the composition this is coordinator-surface by construction; a call-site audit note is warranted until issuance moves onto an authorized Fabric/coordinator API.
- **Suggested resolution:** Route issuance through a coordinator-owned surface (e.g., a method on the coordinator or a fabricd-only helper) rather than exported package functions over a store handle; at minimum document that callers must be the coordinator.

### FNDW9-06 — NOTE — Grant/lease journaling, lifecycle and local refusal verified
- **Location:** `store/authority.go`, `store/migrate.go` (grants/leases CREATE TABLE … STRICT), `store/journal.go` (`journalTables` = 9 incl. grants/leases).
- **Description:** Verified by inspection: grants and leases are registered journal tables, so capture triggers, checkpoints (row-image), replay and StateDigest include them; the shapes match the halgw.ScopedGrant consumer contract field-for-field (including ParentScope); IssueGrant re-confirms parent (revoked/issuer) and pinned lease (state/term/epoch/expiry) inside the serialized tx, and the narrowing subset is safe because parent grants are immutable except revocation (caught in-tx); RevokeGrant bumps the durable epoch and refuses double revoke; RenewLease increments the authority term and never revives released/revoked/expired leases; ReleaseLease/RevokeLease are distinct terminal states; ResolveLease's `held` = active && now < expiry; every write API refuses local stores with `ErrAuthorityLocal` (grep-verified on all seven mutations); read APIs (ResolveGrant/ResolveLease) work on any migrated store, which is fine because authority writes are journal-only.
- **Suggested resolution:** None.

### FNDW9-07 — NOTE — ComposeGateway single-gate and store-backed wiring verified
- **Location:** `cmd/fabricd/gateway.go` (Validate: any option without `-gateway-authority` is refused listing the set options — FNDW8-01 fixed; dev requires grants+ledger; store-backed rejects grants-dir and requires ledger; ComposeGateway now takes the store); `cmd/fabricd/main.go` (store opens before ComposeGateway; NewStoreAuthority refuses a non-journal store with a precise reason); `cmd/fabric-worker/gateway.go` (mirror single gate; dev over grants dir; store-backed refused on the worker because workers cannot reach the coordinator store).
- **Description:** FNDW8-01/-02 wiring is in place: GrantsDir-only no longer boots into a raw mkdir error; `DevAuthority` now declares its projection (ProjectionBacked) so `RequireSingleProjection` applies in dev mode, and `StoreAuthority` implements ProjectionBacked + `RequireSingleProjection` is invoked where the adapter is composed (both binaries reference the same registry store). Zero-value config composes nothing. Effect-carrier emission matches the decoder; no proto field was added.
- **Suggested resolution:** None (but see FNDW9-01 for the missing LeaseBound half of the authority contract).

### FNDW9-08 — NOTE — caab118 fixture wave is checker-only and self-consistent with the phase-1 freeze tooling
- **Location:** `docs/fixtures/phase1-freeze/` (stream-sessions.json +781, receipts.json, ct-mapping.md, run-summary.txt), `scripts/phase1_freeze_fixture_check.py` (+136); commit message + evidence claim "checker 107/107 exit 0".
- **Description:** The change is fixtures + the freeze checker (+ reason-code mappings CT24/CT25/CT05/F05/F07) — no production code. The stream-session vocabulary additions and the 6 new reason codes are consistent with the checker's rule set by inspection (field names follow the receipts/streams fixture conventions; no collision with existing rules found in the diff). The checker was not re-run here (evidence shows exit 0); 93 → 107 fixtures matches the evidence counts.
- **Suggested resolution:** None.

### FNDW9-09 — NOTE — Registry FNDW8-04/-05 repairs verified
- **Location:** `registry/store.go` (reindexObjectLocked now updates only the changed row's old/new address entries; reindexAllLocked rebuilds deterministically by ascending lastObservedAt/object with last-wins) + `registry/bench_test.go` (`BenchmarkRosterSync` ~linear 0.54/1.18/3.30 ms @1k/2k/4k).
- **Description:** The O(n)-per-apply scan is gone (FNDW8-04) and the Open rebuild is deterministic (FNDW8-05); the bench evidence in `fndw8-bench.stdout` matches the claim. Registry test count is now 23 (matches "registry 23").
- **Suggested resolution:** None.

### FNDW9-10 — NOTE — Evidence logs and re-runs confirm the suite claims
- **Location:** evidence logs (`docs/evidence/phase5/store-authority/*`, `issuance/*`, `composition/*`).
- **Description:** store-authority new tests (7) + race exit 0 + full store 2.672s; issuance suites (root 28.0s, worker 0.015s, sched 21.5s) exit 0; composition fabricd suite and races exit 0 per the logs. Independent re-runs below all exit 0.
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER found. Grant/lease rows are journaled and ride checkpoints/StateDigest; revocation is durable; lease expiry/no-revival semantics hold; local stores refuse authority writes; the shape gate now fails rev-1/rev-2 shapes before any introspection/replay/write; carrier field names match the decoder; issuance is coordinator-credential-pinned at the root wrapper. The one material gap is FNDW9-01: the store-backed authority does not expose its leases' objects, so the FNDW8-03 cross-object lease binding is not enforced where real leases exist — a reachable over-scope (not silent loss) once the full carrier path is live.

## TOP-10 pre-claim items

1. **FNDW9-01 (MAJOR)** — `StoreAuthority` does not implement `LeaseBound`/`LeaseEntity`; the FNDW8-03 cross-object lease refusal is skipped for the only authority that holds real leases (add `LeaseEntity` from the lease row's entity_id + an SB cross-object test).
2. **FNDW9-02 (MINOR)** — Stale flag/doc text: fabricd `-gateway-authority` help still says store-backed is refused; worker help names a nonexistent "wave-9c".
3. **FNDW9-03 (MINOR)** — StoreAuthority pins `IssuerKind: coordinator-key` without a stored issuer-kind column; fine today (coordinator-surface only), fragile for any future writer.
4. **FNDW9-04 (MINOR)** — Shape gate moved before the revision guard changes the error class for mid-upgrade (rev-2-columns-but-no-rev-3-tables) DBs; add the rev-2-shape open test and optionally name the missing element.
5. **FNDW9-05 (MINOR)** — Root issuance is exported functions over a bare store handle; no authorized-surface gate on who mints (coordinator-only by construction).
6. **FNDW9-06 (NOTE)** — Grant/lease journaling, lifecycle, and ErrAuthorityLocal refusals verified (IssueGrant in-tx parent/lease rechecks; no revival; durable revocation; 9 journal tables).
7. **FNDW9-07 (NOTE)** — ComposeGateway single-gate + store-backed wiring verified (FNDW8-01/-02); carrier names match the decoder; no proto field added.
8. **FNDW9-08 (NOTE)** — caab118 is checker-only fixtures (107/107, exit 0 per evidence); vocabulary consistent by inspection.
9. **FNDW9-09 (NOTE)** — Registry FNDW8-04/-05 repairs verified (amortized O(1) reindex; deterministic rebuild; bench evidence matches).
10. **FNDW9-10 (NOTE)** — Evidence logs and independent re-runs confirm the suite claims.

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./store/ ./adapters/halgw/ .` → ok, exit 0 (store 2.768s, halgw 0.175s, root 28.980s).
- `… go test -count=1 -timeout=500s ./cmd/fabricd/ ./cmd/fabric-worker/` → ok, exit 0 (fabricd 20.372s incl. the composition/store-backed e2e; fabric-worker 0.014s).
- Evidence cross-checked: store-authority new tests exit 0 + race exit 0; issuance suites exit 0; composition suite/race logs exit 0; registry bench evidence reproduces the ~linear feed claim; no non-owned file in any reviewed commit (concurrent in-flight files are uncommitted and untouched by the four commits).

## Could not verify

- The 107/107 freeze-checker run (evidence only; not among the permitted quick-package runs).
- Cross-object lease claims under store-backed mode (no such test exists — FNDW9-01's subject).
- The full `./...` suite — evidence logs only (my run covered store/halgw/root/fabricd/fabric-worker packages).
- Concurrent in-flight edits (`adapters/halgw/session.go`, `sched/onnode.go`, `sched/coordinator.go`, `gateway_phase6_e2e_test.go`) — out of scope, not reviewed.
