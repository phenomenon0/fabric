# Wave-7 adversarial review — findings

- **Scope:** Independent adversarial review of Wave-7, per the repo rule that a different agent reviews each change, before the Phase-5 gate is claimed. Read-only; single deliverable file.
- **Commits reviewed:** `724e939` (registry generation feed into halgw; advert generation carry into Assign + fp rotation) and `1d712da` (docs: wave-6 findings); HEAD `724e939` = `724e9397db5af84694c97388bb8ba87f2334761a`.
- **Date:** 2026-09-05.
- **Reviewed against:** grand-plan §5 Phase 5 ("Bind stable object IDs to current routes and observed boot/source generations… recheck generation at dispatch"); registry/doc.go; CT02/CT04/CT12/CT20/CT21; the gateway/registry evidence READMEs (`docs/evidence/phase5/gateway/`, `docs/evidence/journey7-placement/`, `docs/evidence/phase5/identity/`).
- **Severity:** BLOCKER = silent acknowledged-state loss or stale/unknown-writer commit; MAJOR = a gate claim or documented guarantee not true as stated / a reachable bypass; MINOR = correctness/record hygiene; NOTE = observation or positive verification.

---

## Findings

### FNDW7-01 — NOTE — Generation substitution verified: no caller-supplied generation reaches the grant checks through any path
- **Location:** `adapters/halgw/mediation.go:82-95` (registryVerifyClaim before VerifyEffect; substituted `claim.ObservedGeneration = regGen` only when non-empty); `adapters/halgw/registry.go:175-208` (`registryVerifyClaim` refuses a non-empty caller generation that mismatches the projection, fills an empty one); `VerifyEffect` is called only from `mediate` (grep-verified — no other call site).
- **Description:** With a registry bound, a caller-supplied stale generation is refused outright, an equal one is idempotent, and an empty one is filled from the projection — the value handed to `VerifyEffect` is never the caller's unless identical to the observed one. In probe-only mode (no registry) the caller-supplied value still flows into `VerifyEffect`, where it is compared against the `GrantAuthority`'s own `ObservedGeneration` (and the grant's pinned generation), so it cannot defeat the authority. No bypass found.
- **Suggested resolution:** None.

### FNDW7-02 — MINOR — Two-source generation skew: the substituted claim generation is compared against a different observation source inside VerifyEffect
- **Location:** `adapters/halgw/mediation.go:88-93` (claim generation := adapter registry projection); `adapters/halgw/authority.go:336-351` (VerifyEffect compares `g.Generation`/`claim.ObservedGeneration` against `auth.ObservedGeneration` — a *separate* source unless the composition backs the authority with the same registry store).
- **Description:** When the composition's `GrantAuthority` reads a different (or lagging) observation than the adapter's registry projection, the substituted generation can mismatch the authority's current generation and produce a spurious `ReasonStaleGeneration` refusal (fail closed, but wrong during propagation) — or, if the authority lags behind a *newer* registry generation, a send planned under the newer generation is refused until the authority catches up. The registry-feed README's "grant generation == observed generation" wiring shape assumes one shared projection; nothing in the code forces it.
- **Suggested resolution:** Document (and test) that the composition must back `GrantAuthority.ObservedGeneration` and the adapter's registry store with the same projection, or pass the registry store into the authority so both read one source; add a test where the two sources diverge and assert the refusal is clean and transient.

### FNDW7-03 — MINOR — The withdrawal/refusal guarantee has a source→projection latency window bounded only by the roster ticker
- **Location:** `adapters/halgw/registry.go` (`syncRoster` on the roster ticker); `halgw.go` handler (`registryGate` per send); `provide()` advertises `filterOffered` results.
- **Description:** Between the underlying object's withdrawal at the `registry.Source` and the adapter's next `syncRoster` tick, the projection still shows the object Available, so the advert still offers it and an effect send under the old generation is not refused by `registryGate`/`registryVerifyClaim` (both consult the projection, which is not yet updated). The commit's claims ("withdrawal … refused immediately", "reaches the advert on the next sync") are true only *after* the projection applies the withdrawal — the residual window is the pull-feed cadence. The window is unavoidable for a polled source and the per-send gate makes it as small as the tick, but the cadence and the window are not documented.
- **Suggested resolution:** State the ticker cadence and the worst-case withdrawal latency in the evidence; if the composition can push (or sync on demand before a send), close the window.

### FNDW7-04 — NOTE — The worker generation fence is untriggerable in the current single-process model; it is defensive/future-oriented
- **Location:** `worker/worker.go` (`attempt.generation` set from `Assign.worker_generation`; `RequireCurrentGeneration` compared against `w.cfg.BootID`/`genOverride`); `sched/place.go:413` (`WorkerGeneration: cd.w.BootID`); `worker/worker.go:479-481` (worker ID must equal `node.boot_id`).
- **Description:** Held attempts live in the worker process's memory and die with it; after a real reboot there are no attempts to fence, and a coordinator assign stamped with the old advert boot cannot reach the new process (the assign subject is the worker ID, which embeds the boot id). The fence therefore fires only via the `genOverride` test seam today — its production value is defense-in-depth and the invariant for future durable/resumable attempts (where a resumed attempt could otherwise act under a stale grant). Pre-generation assigns (`worker_generation == ""`) and Commands are deliberately unfenced and documented. The coordinator stamps the boot id of the advert row it granted against, which is aligned while the row is current.
- **Suggested resolution:** Keep as an invariant, but document in the evidence that the fence's production trigger is currently empty (single-process attempts) and that it becomes load-bearing when attempts outlive the process.

### FNDW7-05 — NOTE — fp rotation verified: only the Assign fingerprint rotated, in the same commit as the proto change
- **Location:** `internal/fp/fp_test.go` (Assign constant `a0baf10e…` → `5eb49f5f…` with an accurate rotation comment); `proto/fabric/v0/task.proto` (field 15 `worker_generation`; 14 = `run_token` free above it); `task.pb.go` regenerated via buf in the same commit.
- **Description:** The frozen list's only other entry (`Advert`) is untouched because `Capability`/`worker.proto` did not change; the frozen test recomputes digests from the regenerated descriptors and compares against the constants, so rotation correctness is self-verified (suite green). No other frozen message drifted. Field numbering is clean; proto comment states the empty-value/unfenced semantics consistently with the worker code.
- **Suggested resolution:** None.

### FNDW7-06 — MINOR — Per-send registry lookups are O(n) full-view scans on the adapter's hot path
- **Location:** `adapters/halgw/registry.go:80-92, 124-132, 135-145` (`offerDigest`, `filterOffered`, `rowForAddress` all iterate `a.reg.List` and copy full capability views under the registry read lock) and `registry/reads.go:11-21` (`List` builds a full view per row).
- **Description:** Every effect send calls `registryVerifyClaim` → `a.reg.Object` (O(1)) but the pre-checks (`registryGate`, offer digest refresh) and `filterOffered` scan the whole projection and materialize every row's views. For a fleet-scale registry on the per-send path this is avoidable quadratic-ish cost (n rows × view copies per send/tick).
- **Suggested resolution:** Add an address→row index (or a `Resolve`-style by-address read) to the registry so the gate/verification paths are O(1) per send, and keep `List` for advert/offers only.

### FNDW7-07 — NOTE — Offer digest is keyed by address only; two available rows sharing one address resolve last-sorted-wins
- **Location:** `adapters/halgw/registry.go:80-92` (`offerDigest`: `out[v.Address] = v.Generation`, iterating `List` in object order).
- **Description:** If a route address is ever rebound while two objects are simultaneously Available at that address (e.g., a withdrawal not yet applied while a fresh observation binds the same address), the digest keeps whichever object sorts last and `filterOffered` may advertise the endpoint under the wrong row. The registry's intended invariant is one available object per address; nothing asserts it.
- **Suggested resolution:** Assert/refuse a second Available row at an address already claimed by an Available object in `registry.Apply` (or document the invariant), so the digest cannot silently pick the wrong identity.

### FNDW7-08 — NOTE — Evidence claims and test counts are approximately consistent (small drift)
- **Location:** `docs/evidence/phase5/gateway/README.md` ("suite now 58 top-level tests"; wave-7 commit message "58 halgw total, 20 registry"); actual `func Test` counts in this tree: 59 in `adapters/halgw/*_test.go` (21+7+8+1+12+5+5) and 18 in `registry/*_test.go`.
- **Description:** The suite-level exit codes, logs and per-test descriptions in the READMEs match the diff and my re-runs; the headline counts are off by one (58 vs 59) and "20 registry" vs 18 top-level (possibly counting subtests or a pre-write snapshot). Claim-precision drift only; no behavioral overclaim found.
- **Suggested resolution:** Refresh the two count numbers against the committed tree when the gate claim is written.

### FNDW7-09 — NOTE — Ownership/contamination check clean; mediation ordering verified
- **Location:** `724e939` file set (halgw adapter+tests, `proto/fabric/v0/task.{proto,pb.go}`, `internal/fp/fp_test.go`, `sched/place.go` + `sched/advertgen_test.go`, `worker/worker.go` + `worker/advertgen_test.go`, `docs/evidence/*`); `1d712da` is docs-only (wave-6 findings).
- **Description:** No non-owned file changed in either commit (verified by diff filter). Mediation ordering is sound: `registryVerifyClaim` (identity/availability/route/generation) runs before `VerifyEffect`, which runs before the surface guard and the ledger `Begin`; `registryGate` runs for every lane after the raw-probe roster check; `provide()` advertises only `filterOffered` rows and withdraws all three lanes via the `Config.Withdraw` seam when the registry offers nothing. No `VerifyEffect` call site exists outside `mediate`.
- **Suggested resolution:** None.

### FNDW7-10 — NOTE — Quick package re-runs and evidence logs confirm the suite claims
- **Location:** evidence logs (`docs/evidence/phase5/gateway/registry-feed-*`, `docs/evidence/journey7-placement/advertgen-*`, `docs/evidence/phase2/full-suite/*wave7*`) and the re-runs below.
- **Description:** Independent re-runs of `./registry/`, `./adapters/halgw/`, `./worker/`, `./internal/fp/` and the sched advertgen subset all exit 0; the registry-feed and advertgen evidence logs show suite/race/vet exit 0 and the full-suite wave7 log shows every package ok. The feed tests drive the real `registry.Store` + `Sync` and the real adapter seam with a fake gateway; advertgen tests are deterministic (genOverride). (Review-time note: a concurrent edit to `adapters/halgw/authority.go` appeared in the working tree during this review — it postdates commit 724e939 and was not reviewed.)
- **Suggested resolution:** None.

---

## What could still lose acknowledged state / admit a stale writer (summary)

No BLOCKER or MAJOR found. Generation substitution cannot be bypassed through the mediated path, the registry gate refuses unknown/withdrawn endpoints per send, the worker fence records and rechecks the granted generation (defensive today, load-bearing for future durable attempts), and fp rotation is self-verified. Residual items are windows and costs, not silent loss: the source→projection withdrawal latency window (FNDW7-03), the two-source generation skew if the authority and the adapter registry are not one projection (FNDW7-02), and the fleet-scale cost of per-send scans (FNDW7-06).

## TOP-10 pre-claim items

1. **FNDW7-02 (MINOR)** — Claim generation is substituted from the adapter registry but `VerifyEffect` compares it against the `GrantAuthority`'s separate observation; the composition must back both with one projection or spurious/transient stale refusals occur.
2. **FNDW7-03 (MINOR)** — Withdrawal refusal is guaranteed only after the next roster sync; the source→projection latency window and ticker cadence are undocumented.
3. **FNDW7-06 (MINOR)** — Per-send registry gate/verification and advert filtering scan the whole projection with full-view copies (O(n) hot path).
4. **FNDW7-07 (NOTE)** — Offer digest keyed by address only; a second Available row at one address resolves last-sorted-wins — assert the one-available-object-per-address invariant.
5. **FNDW7-01 (NOTE)** — Generation substitution verified; no caller-supplied generation reaches the grant checks through any path.
6. **FNDW7-04 (NOTE)** — The worker generation fence has no production trigger in the single-process model (only genOverride); it is an invariant for future durable attempts.
7. **FNDW7-05 (NOTE)** — fp rotation correct: only Assign rotated in-commit; Advert untouched; frozen test self-verifies; proto field 15 clean.
8. **FNDW7-08 (NOTE)** — Evidence counts drift slightly (58 vs 59 halgw; 20 vs 18 registry); suite results and exit codes match.
9. **FNDW7-09 (NOTE)** — Ownership clean (no non-owned files in either commit); mediation ordering verified; no VerifyEffect call site outside mediate.
10. **FNDW7-10 (NOTE)** — Quick package re-runs and evidence logs confirm the suite claims (see Claims verified).

## Claims verified

- `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 ./registry/ ./adapters/halgw/ ./worker/ ./internal/fp/` → ok, exit 0 (registry 0.010s, halgw 0.137s, worker 0.594s, fp 0.007s).
- `… go test -count=1 -run 'AdvertGen|AssignCarries' ./sched/` → ok, 0.011s, exit 0.
- Evidence cross-checked: gateway registry-feed and journey7 advertgen suite/race/vet logs exit 0; full-suite wave7 log shows all packages ok with exit 0; feed tests use the real `registry.Store` + `registry.SliceSource` (real Sync) + real adapter with a fake gateway — no harness shortcut; advertgen tests are deterministic via the `genOverride` seam; README wiring-shape and test-description statements match the code.
- Code positives by inspection: registry-bound offers include only Available rows; handler refuses unknown/withdrawn endpoints for every lane after the raw-probe check; `Withdraw` seam fires when the registry offers nothing; `syncRoster` keeps the previous roster on `ErrStaleObservation` and exposes `lastRosterError`; the adapter never mints identity or generation from an address; attempt.generation is recorded at assign start from `Assign.worker_generation`; `RequireCurrentGeneration` sits at the single `DelegateBytes`→`DelegateBytesWithAttrs` choke point before any child request; pre-generation grants and Commands are documented as unfenced.

## Could not verify

- The real roster ticker cadence and the resulting worst-case withdrawal latency (FNDW7-03) — not stated in the evidence.
- Whether the composition wires `GrantAuthority` and the adapter's registry to one shared projection (contract + fakes only; F10 composition install remains a follow-on).
- Real worker boot-id rotation across restarts in deployment (the fence's production trigger is currently empty — FNDW7-04).
- The exact basis of the "58 halgw / 20 registry" counts (subtests vs top-level; FNDW7-08).
- Long/full `./...` suites — verified via evidence logs only.
