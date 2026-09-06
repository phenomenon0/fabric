# Wave-8 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-8, per the repo rule that a different agent reviews each change, before the Phase-5 gate is claimed. Read-only; single deliverable file.
- **Commits reviewed:** `b114134` (FNDW6-01..-06 + FNDW7-02/-03/-06 gateway/registry repairs), `c3178d1` (F10 composition: `cmd/fabricd/gateway.go` + flags + e2e), `4627a6d` (docs: wave-7 findings); HEAD `4627a6d`.
- **Date:** 2026-09-05.
- **Reviewed against:** grand-plan §5 Phase 5 / F10; FNDW6-01..-06 and FNDW7-02/-03/-06 findings; halgw authority/ledger/mediation/surface semantics; registry store/snapshot/reads; the evidence READMEs (`docs/evidence/phase5/gateway/`, `docs/evidence/phase5/composition/`).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable bypass; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW8-01 — MINOR — A `-gateway-grants-dir`-only config is not inert: it boots into a raw `mkdir` failure instead of the documented inertness or a precise refusal
- **Location:** `cmd/fabricd/gateway.go` `GatewayConfig.Enabled()` (GrantsDir alone returns true), `Validate()` case `""` ("stray empty GrantsDir only is inert" → returns nil), `ComposeGateway` (proceeds to `os.MkdirAll(cfg.LedgerDir, 0o700)` with `LedgerDir == ""`).
- **Description:** With only `-gateway-grants-dir` set and no `-gateway-authority`, `Enabled()` is true, `Validate()` returns nil (claiming the combination is inert), and `ComposeGateway` then fails on `os.MkdirAll("")` with a raw "mkdir : no such file or directory" — neither inert nor a precise reason. The F10-8 boot-refusal test covers dev-without-grants/ledger, roster-without-authority, store-backed and unknown modes, but not the GrantsDir-only corner.
- **Suggested resolution:** In `ComposeGateway`, return `(nil, nil)` immediately when `cfg.AuthorityMode == ""` (matching the `Validate` doc), or make `Validate` refuse GrantsDir-without-authority with the precise "-gateway-authority dev requires…" message; add the corner to F10-8.

### FNDW8-02 — MINOR — `DevAuthority` does not implement `ProjectionBacked`, so the single-projection seam cannot check the composition's own wiring
- **Location:** `adapters/halgw/authority.go` (`ProjectionBacked`/`RequireSingleProjection`); `cmd/fabricd/gateway.go` `DevAuthority` (no `RegistryStore()` method).
- **Description:** `RequireSingleProjection` verifies an authority's declared registry store equals the adapter's gating store, but only for authorities implementing `ProjectionBacked`. `DevAuthority` does not, so in the F10 composition the check is skipped (document-closed) even though `ComposeGateway` builds both from one store today — a future wiring divergence in the worker-adapter install (the recorded required change) would not fail loudly. The FNDW7-02 repair is only checkable for test authorities.
- **Suggested resolution:** Add `func (a *DevAuthority) RegistryStore() *registry.Store { return a.reg }` and call `halgw.RequireSingleProjection(gw.Registry, gw.Authority)` in `ComposeGateway` (or in the adapter-install helper when it lands), so the composition proves the guarantee rather than relying on construction order.

### FNDW8-03 — MINOR — Lease-fence verification does not bind the lease to the granted object (latent cross-object forgery once a real lease authority exists)
- **Location:** `adapters/halgw/authority.go` VerifyEffect lease block (resolves `auth.Lease(ctx, c.LeaseID)` and compares term/epoch/held against the claim); `GrantAuthority.Lease` returns only `(term, epoch, held)` — no leased entity; the claim's `lease_id`/`term`/`epoch` come from the request body (`mediation.go claimFromFields`).
- **Description:** The fence is checked against authority-resolved lease state, so a caller cannot fabricate term/epoch for a *named* lease — but nothing verifies that the named lease covers the grant's object. A principal holding any live lease (whose id/term/epoch it knows) could present that lease to satisfy a lease-scoped fence for a *different* granted object. Unreachable today: the dev authority holds no lease state and refuses every lease claim, and all lease-scoped renderer verbs fail closed through it (F10-7, documented). It becomes a real gap when the F10 lease authority lands.
- **Suggested resolution:** Have `GrantAuthority.Lease` also return the leased entity (and optionally the holder) and compare it against `g.EntityID`/`c.EntityID` in VerifyEffect, so a lease-scoped send requires a lease on the object the grant covers.

### FNDW8-04 — MINOR — The registry by-address index made reads O(1) but made every Apply O(n): full-roster syncs are O(n²) in the number of addressed rows
- **Location:** `registry/store.go` `reindexObjectLocked` (iterates the entire `byAddr` map on every Apply to delete stale entries); `bench_test.go` measures only `ByAddress` (O(1)) vs the old ListScan.
- **Description:** Each Apply scans all indexed addresses to drop entries the changed row no longer serves; a roster sync of n objects (n applies) is therefore O(n²). For small fleets this is invisible; the FNDW7-06 fix moved the cost from the per-send path to the feed path without documenting the tradeoff, and the claimed ~3800x benchmark (verified: 146.5 ns vs 561,857 ns at 2000 objects) measures only lookups.
- **Suggested resolution:** Store each row's previously indexed address and update only the old and new entries per apply (O(1) amortized), keeping the per-send O(1) read; re-run the benchmark for the feed path.

### FNDW8-05 — NOTE — Index rebuild on Open is map-order nondeterministic for duplicate addresses (live applies are last-apply-wins, the rebuild is not)
- **Location:** `registry/store.go` `reindexAllLocked` (iterates `s.rows` in map order) vs `reindexObjectLocked` (deterministic apply order).
- **Description:** If a snapshot ever contains two rows claiming one address, `Open` binds the address to whichever row the map iteration happens to visit last — nondeterministic across runs — while live applies are documented last-apply-wins. The comment notes the live rule but not the rebuild divergence. (FNDW7-07's suggested invariant — refusing a second Available row at a claimed address in Apply/snapshot-load — would remove the ambiguity.)
- **Suggested resolution:** Refuse duplicate non-empty addresses at snapshot load and in Apply (one available object per address), or rebuild in a deterministic (sorted/last-apply-wins) order and document it.

### FNDW8-06 — NOTE — The composition's "store has no durable grant rows" audit claim is accurate by inspection
- **Location:** `cmd/fabricd/gateway.go:21-34`; `store/schema.sql` (tables: queues, schema_meta, workers, tasks, task_events, task_dependencies, run_secrets — no grant/revocation table); `store/journal.go` journalTables (same seven); approvals exist only as BLOCKED task events naming a task.
- **Description:** Verified: no durable grant/revocation rows exist anywhere in the store schema; `registry/doc.go` records "no issuer, no grant/lease rows, no revocation distribution (F10 OPEN)"; so `store-backed` refused-at-boot with the precise required-change list is accurate, and no wire/store schema was invented for dev mode. The composition README's real-vs-dev table matches the code.
- **Suggested resolution:** None.

### FNDW8-07 — NOTE — In the running daemon the composition is installed-and-validated, then discarded; the effect path lives only in the composition e2e
- **Location:** `cmd/fabricd/main.go:238-242` (`serve` calls ComposeGateway first, fails closed on error, then `_ = gw`); `gateway.go` (Gateway returned with Authority/Registry/Roster/LedgerDir); halgw adapter runs on fabric-worker (read-only file this wave; adapter wiring recorded as the required change).
- **Description:** fabricd never hands the composed pieces to a halgw adapter (it does not run one); the "authority chain becomes real in the running binary" phrasing should be read as *install and validate at boot* (grants/roster validated, ledger dir prepared, store-backed refused). The full effect path (grant verification → ledger → wire) is exercised only in `gateway_composition_e2e_test.go`, which composes a real worker + real adapter + DevAuthority + fake HTTP gateway in-process. The composition README discloses this precisely ("validated & materialized at boot"; adapter host = worker, required change recorded), so this is a claim-precision note, not an overclaim.
- **Suggested resolution:** None for this commit; the recorded fabric-worker adapter wiring is the remaining integration.

### FNDW8-08 — NOTE — FNDW6/FNDW7 repairs verified by inspection and re-run
- **Location:** `adapters/halgw/authority.go` (total `grantOpsTable` with per-verb rows; `lease.steal` refused at the top of VerifyEffect and absent from the table; unlisted verbs → `ReasonVerbUnmapped`; lease-scoped renderer verbs require a lease+term+epoch claim and the fence is resolved from the authority); `adapters/halgw/mediation.go` (ledger `Lookup` before the surface guard; duplicate answered with recorded status incl. under quarantine and digest conflicts refused; guard-refused NEW actions are not consumed); `adapters/halgw/surface.go` (admission requires `ValidStopEvidence` with provenance/method/`ObservedAt` freshness — stale/untimed/future/transport-ack/TTL-only never admit; `ErrObservationStale`); `adapters/halgw/ledger.go` + `registry/snapshot.go` (`syncDir` after rename via injectable seam, fails closed on sync error; snapshot write bound enforced before any temp/rename with in-memory state unchanged — tests assert the object stays unknown and a reopen sees an empty store); `adapters/halgw/registry.go` + `registry/reads.go` (`ByAddress` O(1); withdrawn rows resolvable, unknown vs withdrawn distinct).
- **Description:** All six FNDW6 and the three FNDW7 repairs are implemented as claimed, with tests (`TestEffectMethodsAreFullyMapped` keeps the verb table total; `fndw6_test.go` covers the write bound and sync-failure fail-closed; `mediation_test.go` covers duplicate-under-quarantine). VerifyEffect's only call site remains `mediate` (grep-verified), and `lease.steal` refusal now holds at the VerifyEffect entry, not only in mediation.
- **Suggested resolution:** None.

### FNDW8-09 — NOTE — Evidence claims and counts verified against the tree and re-runs
- **Location:** evidence logs (`docs/evidence/phase5/gateway/fndw6-*`, `fndw7-*`, `fndw7-bench.stdout`; `docs/evidence/phase5/composition/*`; `docs/evidence/phase2/full-suite/*wave8*`).
- **Description:** halgw now has 65 top-level test funcs (matches "64+"), registry 21 (matches "21"); the F10 composition suite is 37/37 with 6 new gateway tests plus race and vet exit 0 per the logs; the ~3800x ByAddress-vs-ListScan claim is reproduced by the evidence bench (146.5 ns vs 561,857 ns @ 2000 objects); full-suite wave8 log shows every package ok with exit 0. My re-runs confirm the suite results. No non-owned files appear in either commit's diff; the working tree is clean at review time.
- **Suggested resolution:** None.

### FNDW8-10 — NOTE — Quick package re-runs confirm the suite claims
- **Location:** re-runs below; evidence logs (`docs/evidence/phase5/gateway/fndw6-*`, `fndw7-*`, `docs/evidence/phase5/composition/*`, `docs/evidence/phase2/full-suite/*wave8*`).
- **Description:** Independent re-runs of `./adapters/halgw/`, `./registry/`, `./store/` and the cmd/fabricd gateway subset all exit 0; the composition e2e drives a real in-process worker + real halgw adapter + DevAuthority over a fake HTTP gateway (wire calls counted at the adapter's actual POSTs), not a harness shortcut. The working tree is clean at review time.
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER or MAJOR found. Every repair class holds under the disclosed F10-dev scope: verification cannot be bypassed through any path outside `mediate`; the verb table is total with no default-to-broadest fallback; the lease fence cannot be satisfied by fabricated term/epoch (resolved from the authority) — the residual cross-object binding gap (FNDW8-03) is unreachable until a real lease authority exists; snapshot writes can no longer brick the registry on restart; ledger renames are directory-fsynced with fail-closed seams; duplicate actions are answered from the ledger even under quarantine; the composition refuses unimplemented/incoherent modes before any side effect, and its "store has no grant rows" audit is factually correct.

## TOP-10 pre-claim items

1. **FNDW8-01 (MINOR)** — GrantsDir-only `-gateway` config is neither inert nor precisely refused: it boots into a raw `mkdir` error from `os.MkdirAll("")`.
2. **FNDW8-02 (MINOR)** — `DevAuthority` does not implement `ProjectionBacked`, so the FNDW7-02 single-projection seam cannot check the composition's own authority↔registry wiring.
3. **FNDW8-03 (MINOR)** — VerifyEffect's lease fence does not bind the lease to the granted object; cross-object lease claims become possible once a real lease authority lands (unreachable in dev).
4. **FNDW8-04 (MINOR)** — The by-address index makes reads O(1) but every Apply is O(n) (full-map scan to drop stale entries): full-roster syncs are O(n²); benchmark measures only the read side.
5. **FNDW8-05 (NOTE)** — Index rebuild on Open is map-order nondeterministic for duplicate addresses while live applies are last-apply-wins.
6. **FNDW8-06 (NOTE)** — The "store has no durable grant rows" audit claim is verified accurate by schema inspection; store-backed refusal is honest, no schema invented.
7. **FNDW8-07 (NOTE)** — The running daemon validates-and-discards the composition (`_ = gw`); the effect path is real only in the composition e2e until the fabric-worker adapter wiring (recorded required change) lands.
8. **FNDW8-08 (NOTE)** — FNDW6-01..-06 and FNDW7-02/-03/-06 repairs all verified (total verb table, lease-scoped requirement, StopEvidence validation, snapshot bound, syncDir seams, ledger-before-guard ordering).
9. **FNDW8-09 (NOTE)** — Evidence counts/logs/bench numbers verified against the tree and re-runs; no non-owned files in either commit.
10. **FNDW8-10 (NOTE)** — Quick package re-runs confirm the suite claims (see Claims verified).

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./adapters/halgw/ ./registry/ ./store/` → ok, exit 0 (halgw 0.137s, registry 0.058s, store 2.288s).
- `… go test -count=1 -timeout=400s -run 'TestGatewayF10|TestGateway' ./cmd/fabricd/` → ok, 0.023s, exit 0.
- Evidence cross-checked: fndw6/fndw7 suite+race+vet logs exit 0; composition fabricd-suite 37/37 with 6 new F10 tests, race exit 0, vet exit 0; bench stdout reproduces the ~3800x ratio; full-suite wave8 log all packages ok, exit 0.
- Code positives by inspection: `lease.steal` refusal now sits at the top of `VerifyEffect` and the verb has no table row; `TestEffectMethodsAreFullyMapped` keeps `grantOpsTable` total over `EffectMethods`; snapshot write bound enforced before temp/rename with memory unchanged (test asserts `Object` unknown and reopened store empty); `syncDir` seams in both writers fail closed; `Lookup`-before-guard answers duplicates (incl. digest conflicts) and does not consume guard-refused new action ids; surface admission validates `StopEvidence` (provenance/method/ObservedAt within window); `ComposeGateway` runs first in `serve()` and fails closed; `Enabled()` zero-value composes nothing; store schema contains no grant/revocation tables.

## Could not verify

- A genuine concurrent duplicate-address scenario for the index rebuild determinism (FNDW8-05) — no snapshot with duplicate addresses is tested.
- Cross-object lease claims against a real lease authority (none exists; dev authority refuses all lease state — FNDW8-03).
- The full 37/37 fabricd suite re-run (verified via evidence logs only; my run covered the gateway subset).
- Long/full `./...` suites — verified via evidence logs only.
