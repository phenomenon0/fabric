# Wave-10 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-10, per the repo rule that a different agent reviews each change. Read-only; single deliverable file.
- **Commits reviewed:** `afaf6be` (session manager + on-node binding + binary e2e) and `7bf8cca` (FNDW9 repairs); HEAD `7bf8cca`.
- **Date:** 2026-09-06 (review; findings file named per the wave convention 2026-09-05).
- **Reviewed against:** grand-plan Phase 6 / journey-7A; the 107 freeze fixtures (stream-sessions.json, receipts.json); FNDW9 findings (01-05); store/authority.go lease state machine; coordinator Start lane semantics; the evidence READMEs (`docs/evidence/phase6/{sessions,onnode,e2e}/`).
- **Concurrent in-flight work (not reviewed, flagged):** uncommitted sched drain, resourcebroker stats, phase8/9 e2e + runner under cmd/fabricd/scripts, `docs/evidence/phase6/` beyond the reviewed files — none touches the reviewed commits' files (verified per-commit diffs).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable bypass; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW10-01 — MAJOR — The on-Start binding gate is a silent no-op after a coordinator restart; the "partial activation never happens" invariant is process-lifetime-only
- **Location:** `sched/coordinator.go:1223-1258` (`onStart` gate: `if sess, ok := c.sessionFor(msg.GetTaskId()); ok { verifyBindingsHeld … }` — when the session is absent from the in-memory `onnode` map the gate does nothing and the job starts); `sched/onnode.go` (`BindOnNodeSession` journals the manifest and registers the in-memory session; nothing rebuilds the registry from journaled `ONNODE.MANIFEST` rows at boot); evidence `docs/evidence/phase6/onnode/README.md:98-100` discloses the crash window ("a crash between bind and start replays terminal leases but not the in-memory session registry — the documented future store-manifest row closes that gap").
- **Description:** After any coordinator restart that occurs between `BindOnNodeSession` (durable leases issued, manifest journaled) and Start, the binding gate is gone: a worker's Start for a manifest-bound job proceeds without the "every required binding still held" re-verification, so a job can start with a binding lease that was released/revoked/expired in the interim — the exact partial-activation case the gate exists to refuse. The disclosure is honest, but the invariant claim ("partial activation never happens", fixture semantics) is true only while the binding coordinator process survives, which contradicts the crash-recovery posture of the rest of the system. The data needed to rebuild (journaled MANIFEST events with dedupe keys) already exists.
- **Suggested resolution:** Rebuild the onnode registry at coordinator boot/cycle from journaled `ONNODE.MANIFEST` events (the read-only AppendRunEvent seam already exists), or refuse Start for jobs whose journal contains a MANIFEST when no session row is registered; add a restart-between-bind-and-start e2e asserting the gate still fires.

### FNDW10-02 — MINOR — `BindOnNodeSession` tolerates `ErrLeaseConflict` without comparing the existing lease row's scope
- **Location:** `sched/onnode.go:183-223` (on `ErrLeaseConflict` it skips issuance and accepts whatever `ResolveLease` reports as held).
- **Description:** A manifest whose `binding.LeaseID` collides with an existing lease issued for a *different* entity/capability/holder would silently pass "binding verified held" — the conflict-tolerating path never re-validates that the existing row matches this binding's object and holder. With a deterministic lease-id scheme collisions are unlikely, but nothing in the API prevents two manifests from naming the same lease id for different objects.
- **Suggested resolution:** On `ErrLeaseConflict`, resolve the existing lease and refuse unless its entity/capability match the binding being bound (and the holder is this session's); add a collision test.

### FNDW10-03 — MINOR — `WatchdogStop` and consumer authorization rely on caller-declared identities without object binding
- **Location:** `adapters/halgw/session.go:620-637` (owner check compares the caller-supplied `ownerID` string to `watchdog.OwnerPrincipalID`); `authorizeConsumers` (460-487) checks only that some grant in each consumer's `GrantIDs` contains the purpose's required operation — grant `EntityID`/`Generation` are never matched against `spec.SourceEntityID`/`SourceGeneration`.
- **Description:** (a) Any caller that can name the watchdog owner string can stop recording — the "enforcer-owned" property is only as strong as caller honesty, consistent with the claims model elsewhere but unauthenticated here. (b) A persist/consume grant for object A would authorize a consumer bound to source B if the operation matches; the manager-level check is weaker than the VerifyEffect object/generation checks used at the send boundary.
- **Suggested resolution:** Where the authority is installed, resolve each consumer grant and verify entity/generation against the session's source before Open; require the watchdog stop path to come through the enforcer's mediated context (or document that the composition enforces it above this layer).

### FNDW10-04 — MINOR — No in-session expiry enforcement or session reclamation: sessions outlive `ExpiresAtMS` and the registry never shrinks
- **Location:** `adapters/halgw/session.go` (spec.ExpiresAtMS checked only in Open at 421-424; no per-Frame/periodic expiry check; the `m.sessions` map only ever has entries added — no Close/delete path; FinalizeRecording sets state Closed but keeps the row).
- **Description:** Frames and recording continue past the declared session expiry until an explicit stop/disconnect, and every opened session — active or invalid — remains in the map forever, so per-device memory grows without bound over time and the fixture "bounded session lifetime" semantics are enforced only at open.
- **Suggested resolution:** Enforce `ExpiresAtMS` on Frame/recording paths (or an expiry sweep), and add a Close/Remove path that deletes terminal sessions (keeping the last cleanup receipt).

### FNDW10-05 — MINOR — Narrow Frame-vs-stop race can queue one frame on a stopping session
- **Location:** `adapters/halgw/session.go:522-545` (Frame checks `state == Active` under `m.mu`, releases the lock, runs `verifySource`, then pushes into the per-consumer queue without re-checking state).
- **Description:** A concurrent `WatchdogStop` (state → Stopping) between the state check and the push leaves one frame queued on a stopping session. The buffer is bounded, so this is a single-frame edge; whether "stop bounds include queued data" should drop or drain that frame is policy.
- **Suggested resolution:** Re-check state (or hold `m.mu` across the push) so a stop observed before the push cannot admit a frame after it.

### FNDW10-06 — NOTE — Session-state machine and fixture semantics verified by inspection
- **Location:** `adapters/halgw/session.go` (`ValidateSession` 263-375, Open/StartRecording/WatchdogStop/FinalizeRecording/ConsumerFailed/Disconnect).
- **Description:** Pooled-lane sessions refused; buffering must be bounded (positive frames/bytes/age) with a declared overflow policy; consumer failure policy must release holds without claiming observation; inference consumers reject implied export rights and must run on the source host; command-expiry-as-stop-timer is refused at spec time; command expiry only gates when recording may start (never stops); recording requires a persist grant + storage binding + bounded limits + an enforcer-owned watchdog whose owner is not the requester; FinalizeRecording requires finalized-artifact evidence (ref + valid digest) before stop is observed; ConsumerFailed releases holds and records "released" with no observation claim; Disconnect preserves "unknown" (recording-interrupted reason when applicable); cleanup receipts flow to the optional recorder — with a nil recorder the receipts are dropped silently (in the composed binary the durable ledger recorder is installed via the e2e seam). Frame re-verifies the registry source generation per send and invalidates on staleness.
- **Suggested resolution:** None beyond FNDW10-03/04/05.

### FNDW10-07 — NOTE — On-node binding: leases durable, teardown exactly-once via held pre-check, replay reconstructs releases
- **Location:** `sched/onnode.go` (ValidateOnNodeManifest; bind-after-placement ordering enforced via the job lease check; per-binding lease issued through the store authority; Start gate re-verifies held bindings; PhaseVerify checks generation and expiry; TeardownOnNodeSession pre-checks `ResolveLease` held before `ReleaseLease`, so an already-released/expired lease is skipped — no double release; the journaled manifest/teardown rows reconstruct on a fresh DB with terminal released leases).
- **Description:** Verified by inspection: complete-binding-set rule; inference-implies-export refused; teardown is exactly-once because ReleaseLease only fires when the lease is still held (the store's own terminal-state errors never surface from a second pass); replay of the journal reconstructs released lease rows and the ONNODE rows. The residual is FNDW10-01 (in-memory registry not rebuilt at boot) and FNDW10-02 (conflict tolerance without scope comparison).
- **Suggested resolution:** None beyond FNDW10-01/02.

### FNDW10-08 — NOTE — FNDW9 repairs verified
- **Location:** `cmd/fabricd/gateway_store.go` (`LeaseEntity` → `store.ResolveLeaseEntity`; `StoreAuthority` now satisfies `halgw.LeaseBound`, with an SB cross-object test asserting `LEASE_LOST`/lease-object-mismatch and zero wire); `effectgrant.go` (issuance is coordinator-only: an `Issuer` bound to a coordinator Fabric, `authorized()` → `ErrNotCoordinator`; no exported mint over a bare store; reads stay open); shape-gate message enumerates the missing rev-2 columns / rev-3 tables with rev-1/rev-2-shape open tests; gateway-authority and worker help texts updated.
- **Description:** All five FNDW9 findings are repaired as claimed; fabricd suite moved from 45/45 to 46/46 with the cross-object test.
- **Suggested resolution:** None.

### FNDW10-09 — NOTE — Evidence claims, test counts and re-runs verified
- **Location:** evidence logs (`docs/evidence/phase6/{sessions,onnode,e2e}/*`, full-suite wave10).
- **Description:** halgw has 83 top-level tests incl. 18 session tests mapped to the fixtures (14 fixture ids + runtime scenarios; mapping table in the sessions README); sched has 6 onnode tests; fabricd 46/46 incl. the phase-6 e2e scenarios and the SB cross-object test; the one documented full-suite TempDir cleanup flake was rerun green. Independent re-runs below all exit 0.
- **Suggested resolution:** None.

### FNDW10-10 — NOTE — Quick package re-runs confirm the suite claims
- **Location:** re-runs below.
- **Description:** `./adapters/halgw/`, `./sched/`, root and `./cmd/fabricd/` all pass. Concurrent in-flight edits (sched drain, resourcebroker stats, phase8/9 e2e + runner) are uncommitted and do not touch the reviewed commits' files.
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER found. Grant/lease/journal paths remain fail-closed; the session state machine encodes the fixture semantics faithfully; teardown is exactly-once; cleanup outcomes stay honest (unknown preserved, no invented observation). The residual risks are invariant windows rather than silent loss: the on-Start binding gate disappears across a coordinator restart (FNDW10-01) and the lease-conflict tolerance does not compare object scope (FNDW10-02).

## TOP-10 pre-claim items

1. **FNDW10-01 (MAJOR)** — onStart binding gate is a silent no-op when the in-memory session registry is empty after a restart; the "partial activation never happens" invariant is process-lifetime-only (rebuild from journaled MANIFEST rows or refuse unregistered-manifest Starts).
2. **FNDW10-02 (MINOR)** — BindOnNodeSession tolerates ErrLeaseConflict without comparing the existing lease's entity/capability/holder.
3. **FNDW10-03 (MINOR)** — WatchdogStop owner and consumer-grant authorization rely on caller-declared identities; grant entity/generation not bound to the session source at Open.
4. **FNDW10-04 (MINOR)** — No in-session expiry enforcement or session reclamation; the session map grows without bound.
5. **FNDW10-05 (MINOR)** — Frame-vs-stop race can queue one frame on a stopping session.
6. **FNDW10-06 (NOTE)** — Session state machine and fixture semantics verified (buffering bounds, watchdog independence, expiry-as-start-only, evidence-before-stop-observed, unknown-preserving cleanup; nil-recorder receipts dropped silently).
7. **FNDW10-07 (NOTE)** — On-node binding/teardown verified (durable leases, held-pre-check exactly-once, replay reconstruction); residuals are 01/02.
8. **FNDW10-08 (NOTE)** — FNDW9-01..-05 repairs verified (StoreAuthority LeaseBound + cross-object test; coordinator-only issuance; precise shape-gate wording; help text).
9. **FNDW10-09 (NOTE)** — Evidence counts/logs verified (83 halgw incl. 18 session tests; 6 onnode; fabricd 46/46).
10. **FNDW10-10 (NOTE)** — Quick package re-runs confirm the suite claims.

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./adapters/halgw/ ./sched/ .` → ok, exit 0 (halgw 0.154s, sched 21.687s, root 28.149s).
- `… go test -count=1 -timeout=500s ./cmd/fabricd/` → ok, 23.592s, exit 0.
- Evidence cross-checked: sessions/onnode/e2e suite, race and vet logs exit 0; session test names map onto the fixture vocabulary (pooled-lane, expiry-as-stop-timer, watchdog independence, inference-implies-export, no-finalized-evidence, unplug-unknown); onnode tests cover validation, lease issuance, teardown exactly-once + replay; fabricd phase-6 e2e scenarios match the binary claims.

## Could not verify

- The on-Start-gate-after-restart gap end to end (no restart-between-bind-and-start e2e exists — FNDW10-01's subject).
- The full `./...` suite (evidence logs only; my run covered halgw/sched/root/fabricd).
- Concurrent in-flight edits (sched drain, resourcebroker stats, phase8/9 e2e + runner) — out of scope, not reviewed.
