# Wave-6 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-6, per the repo rule that a different agent reviews each change, before the Phase-5 gate is claimed. Read-only; single deliverable file.
- **Commits reviewed:** `da33fab` (halgw gateway authority/ledger/surface/mediation), `3cd4f8b` (registry package), `004dda7` (FNDW5 repairs); HEAD `004dda7` = `004dda7e24031f36fc728e3cc33303ba5de199b3`.
- **Date:** 2026-09-05.
- **Reviewed against:** grand-plan §5 Phase 5 gateway/registry scope; contracts §4/§7 (grants, receipts); CT02/CT04/CT05/CT08/CT12/CT20/CT21/CT25/CT26/CT28; FNDW5 findings (01-05); the L4 legacy-quiescence measurement; the authors' evidence READMEs (`docs/evidence/phase5/gateway/`, `docs/evidence/phase5/identity/`).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable verification gap; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW6-01 — MINOR — `grantOpsFor` puts `lease.steal` (and every unknown verb) under `control`; the "never steal" guarantee lives only in `mediate`, not in `VerifyEffect`
- **Location:** `adapters/halgw/authority.go:219-230` (`lease.steal` → `["control"]`; default → `["control"]`), `adapters/halgw/mediation.go:73-81` (explicit early refusal of `lease.steal`).
- **Description:** A control grant would authorize `lease.steal` at the `VerifyEffect` level; the never-steal property is enforced by `mediate`'s pre-check alone (G2/G5). Today there is one seam by construction, so it is unreachable, but the property is not enforced in the layer that validates grants — any future direct `VerifyEffect` caller (or reordering inside `mediate`) silently enables it. The default-to-`control` mapping for any reviewed-but-unlisted verb is also broader than the composition's likely grants (a `render`-only grant cannot blank a surface if blanking maps to control) — conservative, but the table should enumerate every effect verb explicitly or refuse unlisted verbs instead of defaulting to the broadest op.
- **Suggested resolution:** Remove `lease.steal` from the op table and refuse it inside `VerifyEffect` as well as `mediate`; make `grantOpsFor` return an explicit denial for verbs not in the table instead of defaulting to `control`.

### FNDW6-02 — MINOR — Lease fencing is optional and all claim fields are caller-supplied, so the fence can be skipped by omission
- **Location:** `adapters/halgw/authority.go:379-392` (`if c.LeaseID != ""` — fencing only when the claim names a lease); `mediation.go:claimFromFields` (every claim field — `lease_id`, `authority_term`, `resource_epoch`, `principal_id`, `generation` — is read from the request body).
- **Description:** The CT12 lease fence runs only when the caller includes `lease_id` + matching term/epoch in the request. Nothing declares which operations *require* a lease, and nothing prevents a caller from omitting the lease fields and receiving an unfenced grant-authorized send. Similarly the subject check compares two caller-supplied strings (claim `principal_id` vs grant `subject`); there is no authenticated binding of the actual requester at this layer (the composition's effect-request grant carrier is a disclosed follow-on). Within the wave's own scope this is defense-in-depth behind the fabric call path, but as an *enforcer-side contract* the seam should either require lease claims for lease-scoped effects or state the missing-lease case explicitly.
- **Suggested resolution:** Declare per-method lease scope (or a grant attribute) so `VerifyEffect` refuses lease-scoped sends without a fence claim; when the carrier lands, source the identity/lease fields from the mediated context, not the body.

### FNDW6-03 — MINOR — Registry snapshot writes are unbounded while reads refuse > 4 MiB: a store can persist a snapshot it can never load again
- **Location:** `registry/snapshot.go:21` (`maxSnapshotBytes = 4<<20`, enforced only in `loadSnapshot` at 48-50), `writeSnapshot` (no size bound), `store.go:93-96` (Apply persists then swaps).
- **Description:** The 4 MiB guard protects Open against a corrupt/attacker-controlled file (refusal, not truncation — no silent loss), but nothing stops a live store from writing a snapshot larger than 4 MiB. Once the state grows past the bound, every restart fails `ErrSnapshotTooLarge` with no recovery path in the package — the registry is bricked despite the in-memory state being healthy. The hunt's "truncation behavior" resolves to: no truncation, but an unbounded-write/bounded-read asymmetry.
- **Suggested resolution:** Make `writeSnapshot` refuse (or the writer compact/prune) beyond `maxSnapshotBytes` with a clear error before the rename, so the package can never produce a file its own `Open` refuses; add a test growing state past the bound.

### FNDW6-04 — MINOR — `surfaceGuard` admission trusts a bare `observed(endpoint) bool`; G4 provenance/TTL rules are not enforced inside `Admit`
- **Location:** `adapters/halgw/surface.go:165-182` (`Admit` calls `g.observed(endpoint)` and admits on `true`), G4 (`ValidateObservation`/`ValidStopEvidence` at 206-241) exists as separate functions; `halgw.go` config `ObservedStopped func(endpoint) bool`.
- **Description:** The guard layer never validates the observation it is handed: a composition that wires `ObservedStopped` to an unvalidated device self-report (or a transport ack) would admit quarantined surfaces in violation of G4 — there is no enforced coupling between `Admit` and `ValidStopEvidence`. The G3 "observed-stopped admission" is only as strong as the hook's honesty, and nothing forces the hook to reject TTL-only or transport-ack evidence.
- **Suggested resolution:** Change the hook contract to carry evidence (`ObservedStopped func(endpoint) (StopEvidence, bool)`) and have `Admit` run `ValidStopEvidence` before clearing quarantine, so G4 is enforced at the guard, not by convention.

### FNDW6-05 — MINOR — Durable ledger and registry snapshot renames are not followed by a directory fsync
- **Location:** `adapters/halgw/ledger.go:234-257` (`writeFileAtomic`: file fsync + rename, no `syncDir`); `registry/snapshot.go:88-119` (`writeSnapshot`: same pattern).
- **Description:** Both "durable" writers fsync the temp file and rename, but never fsync the containing directory. After a power loss the rename itself may not be durable: for the send ledger this can lose a just-`Begin`-recorded intent (the send happened after Begin returned; a crash+power-loss can leave no row, so a later retry of the same action id can re-send — defeating the exactly-once intent-before-send purpose). For the registry the loss is rebuildable from observations. The store package's own `atomicWrite` already does `syncDir`; these two should match it.
- **Suggested resolution:** fsync the directory after each rename in `writeFileAtomic` and `writeSnapshot` (and add a crash-rename test if feasible).

### FNDW6-06 — MINOR — Duplicate action IDs are not answered from the ledger when the surface is quarantined
- **Location:** `adapters/halgw/mediation.go:90-99` (surface guard runs before `ledger.Begin`'s duplicate detection at 101-131).
- **Description:** For a surface-affecting method on a quarantined endpoint, a *duplicate* same-ID request is refused with a quarantine denial instead of returning the recorded status from the ledger — inconsistent with the documented "duplicate same-ID returns recorded status" contract (CT08). Fail-closed, but a caller polling a quarantined action sees errors rather than the already-known outcome until observation clears.
- **Suggested resolution:** Check `ledger.Begin` duplicate/expiry before the surface guard (the ledger is authoritative for whether this action was already sent), or return the recorded status for duplicates even under quarantine.

### FNDW6-07 — NOTE — Issuer kind and parent-scope checks trust the resolved document rather than external proof
- **Location:** `adapters/halgw/authority.go:306-312` (only a *non-empty* `IssuerKind` other than `"coordinator-key"` is refused — an empty issuer kind passes); `verifyParentNarrowing` (399-421) trusts the `ParentScope` summary embedded in the child grant rather than resolving the actual parent grant via `auth.Grant`.
- **Description:** A grant document with an empty `issuer_kind` cannot attest its issuer but is accepted; parent narrowing is only as trustworthy as the recorded summary (fine while the authority records issuer-minted docs, but nothing cross-checks against the parent's live fields). The F10 issuer mechanics are a disclosed follow-on; both are defense-in-depth notes rather than reachable gaps today.
- **Suggested resolution:** Refuse empty `IssuerKind` (fail closed on unverifiable issuer); optionally resolve `ParentGrantID` through the authority when checking narrowing.

### FNDW6-08 — NOTE — Registry freshness edges: equal-timestamp overwrite and snapshot-internal dedupe are only approximately deterministic
- **Location:** `registry/store.go:135` (stale check is strictly `<` — an observation with `ObservedAtMS == lastObservedAt` is accepted and overwrites); `registry/sync.go` `newer()` (equal times fall back to a lexical `Generation` comparison).
- **Description:** A same-millisecond re-observation (e.g., a reordered duplicate) can overwrite newer-in-arrival state and can re-arm availability after a withdrawal at equal timestamps; Sync dedupes within one snapshot, but across concurrent writers (the 2-writer race) equal-timestamp order is arrival-dependent, and `newer()`'s lexical generation tiebreak is arbitrary for non-lexical tokens. Clock regression is handled (strictly-older refused); these are the remaining corners.
- **Suggested resolution:** Document that equal-timestamp observations are last-arrival-wins and add an explicit same-timestamp withdrawal-vs-re-arm ordering rule (or a monotonically increasing per-source sequence), and pin the behavior in the 2-writer test.

### FNDW6-09 — NOTE — Ledger grows without bound and every mutation rewrites the whole file
- **Location:** `adapters/halgw/ledger.go` (`actions` map never pruned; `rewriteLocked` serializes the entire map on every Begin/Settle).
- **Description:** Long-running gateway operation accumulates one row per action id with no compaction/retention; each write is O(n) JSON serialization of the whole ledger. For a fleet gateway with high action volume this is unbounded disk growth plus quadratic rewrite cost.
- **Suggested resolution:** Add a retention/compaction rule (e.g., drop settled rows older than a bounded horizon or cap total rows with operator-visible trimming) in a follow-up; at minimum document the growth expectation.

### FNDW6-10 — NOTE — FNDW5 repairs and evidence verified; no proto/fp drift this wave
- **Location:** `004dda7` (fabric.go reserved-prefix rejection, `nodeSet` marker rejecting `Node("")`, `worker.RequiredNodeScopePrefix` shared by writer and both parsers, deterministic pin e2e via handler counter + unleased-row asserts); evidence logs (gateway/identity suites + races exit 0; registry 18 tests).
- **Description:** FNDW5-01/-02/-04 are implemented as claimed: `validateTaskSpec` rejects any Scope with the reserved prefix before any other check; `fabric.Node("")` is refused via `nodeSet`; writer (`fabric.go`) and both parsers (`sched/place.go`, `worker/worker.go`) reference the single exported prefix; the 1 s wall-clock wait is gone (deterministic sync via the pinned-to-present job plus counter assertions). No file under `proto/` or `internal/fp` changed in any of the three commits (verified by diff), so no fingerprint rotation was required. Evidence logs and exit codes match the diffs; quick re-runs below confirm.
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER found. The gateway seam fails closed without an authority or ledger; ledger marker/identity pinning and prepared→uncertain reconciliation are sound; the registry Apply is atomic under the write lock with whole-set replacement; Verify rechecks generation atomically under the read lock (a withdrawal or generation change between Resolve and Verify is refused). Residual risks are availability/verification-gap classes rather than silent loss: the optional lease fence and caller-supplied claims (FNDW6-02), the never-steal property living outside `VerifyEffect` (FNDW6-01), unbounded snapshot writes vs the read bound (FNDW6-03), the missing dir-fsync after ledger renames (FNDW6-05), and guard admission trusting an unvalidated observation boolean (FNDW6-04).

## TOP-10 pre-claim items

1. **FNDW6-01 (MINOR)** — `lease.steal` (and unknown verbs) default to the `control` grant op; the never-steal property is enforced only in `mediate`, not in `VerifyEffect`.
2. **FNDW6-02 (MINOR)** — Lease fencing is optional and claim fields are caller-supplied; a lease-scoped effect can be sent without any fence claim, and no operation declares lease scope.
3. **FNDW6-03 (MINOR)** — Registry snapshot writes are unbounded while reads refuse > 4 MiB; a store can persist a snapshot its own `Open` will never load.
4. **FNDW6-04 (MINOR)** — `surfaceGuard.Admit` trusts a bare observed boolean; G4 provenance/TTL rules are not enforced at the guard.
5. **FNDW6-05 (MINOR)** — Ledger and registry renames lack a directory fsync; a power loss can drop a just-Begun send-intent (re-send risk for the exactly-once ledger).
6. **FNDW6-06 (MINOR)** — Duplicate same-ID requests on a quarantined surface get a quarantine denial instead of the recorded ledger status.
7. **FNDW6-07 (NOTE)** — Empty `IssuerKind` passes; parent narrowing trusts the embedded summary rather than the resolved parent grant.
8. **FNDW6-08 (NOTE)** — Registry equal-timestamp overwrite and lexical-generation tiebreaks are only approximately deterministic.
9. **FNDW6-09 (NOTE)** — Send ledger grows without bound and rewrites the whole file per mutation.
10. **FNDW6-10 (NOTE)** — FNDW5-01/-02/-04 repairs verified; no proto/fp drift this wave; evidence matches.

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./registry/ ./adapters/halgw/` → ok, exit 0 (registry 0.003s, halgw 0.104s).
- Evidence cross-checked: gateway suite/race/vet exit 0 (halgw 0.103s / race 2.060s); identity suite/race/vet/gofmt exit 0 (18 tests); no proto or fp files changed in any of the three commits.
- Code positives by inspection: `Apply` is the only registry mutation path; durable Apply persists a cloned state before the in-memory swap (failure leaves memory unchanged); whole-capability-set replacement under the write lock; `Verify` (generation) and `Resolve` (availability) atomic under the read lock; ledger marker-before-body with body-loss refusal and prepared→uncertain reopen reconciliation; single mediated seam in `halgw.go:handler` for every non-query lane; approval object is never read; G2/G5 never-steal refusal at `mediate`; G1 recheck and G3 floor (≥ 5000 ms from the quarantine receipt) implemented; FNDW5 reserved-prefix and `Node("")` rejections sit before any other task validation.

## Could not verify

- The composition's actual `GrantAuthority`/`ObservedStopped`/`LedgerIdentity` wiring (this wave defines the enforcer contract and tests fakes; the F10 composition install is a disclosed follow-on).
- Real host/halgw interoperability of the new ledger/guard layers (ipad-lab is read-only reference; no live devices).
- The 2-writer/4-reader race claims beyond the evidence logs (registry race suite exit 0; not re-run with `-race` here).
- Long/full `./...` suites — verified via evidence logs only (full-suite wave6 log shows all packages ok, exit 0).
