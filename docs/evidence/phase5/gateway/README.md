# Phase 5 — Connect authority, discovery and safe device actions (gateway side)

Date: work-packet wave at repo `github.com/phenomenon0/fabric` HEAD `d4e1ac4`.
Owner scope: `adapters/halgw/` (Go adapter + tests) and this evidence
directory. No git commit/push; no live devices, fleethub or halgw on real
hardware — every check runs against fake endpoints and in-memory/file seams.
Concurrent sibling agents owned `fabric.go`/`sched/`/`worker/` (their
modifications are visible in the tree and untouched here).

## Gap table — Phase-5 gateway bullets and G1–G5 vs repository state

| Phase-5 / guardrail requirement | Status | file:func |
|---|---|---|
| End-to-end scoped-grant enforcement at the send boundary: grant audience, operation, object, expiry, revocation, lease generation validated at send time; fail closed when authority cannot be verified | NEW (was MISSING in the Go adapter; host/halgw `set_authorizer` seam is read-only ipad-lab reference) | `authority.go:VerifyEffect`, `authority.go:GrantAuthority`, `mediation.go:adapter.mediate`, `halgw.go:handler` (seam); `mediation_test.go` |
| A caller-supplied `approval` object is never authority (verify earlier partial work) | NEW gate (verified: the adapter previously forwarded `approval` to the wire as an opaque field but nothing treated it as authority — now an approval-only/unknown-grant effect is refused before any POST) | `authority.go:VerifyEffect` (no-grant / approval-is-not-authority reason); `mediation_test.go:TestApprovalObjectIsNeverAuthority` |
| Stable action identity / digest / expiry; durable send ledger: duplicate same-ID returns recorded status; changed content conflicts; expired work never newly sent | NEW | `ledger.go:sendLedger.Begin/Settle`; `mediation.go:mediate` (duplicate → recorded reply, conflict → SCHEMA_MISMATCH, expired → denial); `ledger_test.go`, `mediation_test.go` |
| Gateway host/state loss quarantines unresolved effects; an empty new ledger never authorizes blind replay | NEW | `ledger.go` marker protocol (`ledger.json` + `.ready`), `open` refusal rules, `prepared → uncertain` reconciliation at open; `ledger_test.go:TestLedgerStateLossRefuses/TestLedgerPreparedRowsQuarantineAsUncertainOnRestart` |
| G1 epoch/generation recheck before renderer-expiry reuse at the mediating gateway | PARTIAL (authority generation check existed only as design text) → NEW predicate + wiring | `surface.go:CheckRendererExpiryReuse`; stale generation refused at send (`authority.go` ReasonStaleGeneration); `surface_test.go:TestG1RendererExpiryReuseRequiresGenerationRecheck`, `mediation_test.go` stale case |
| G2 steal only after verified staleness (holder unreachable AND lease expired AND no current grant), predicate for the legacy ensemble path | NEW predicate + tests (ensemble.py is ipad-lab, read-only); the adapter never sends `lease.steal` | `surface.go:StaleForSteal`; `mediation.go:mediate` never-steal refusal; `surface_test.go:TestG2StaleForStealRequiresVerifiedStaleness`, `mediation_test.go:TestLeaseStealIsNeverSentByTheGateway` |
| G3 quarantine window ≥ max(measured stop, 5000 ms) from receipt; admission only on observed stopped/released | NEW | `surface.go:surfaceGuard` (`MinQuarantineWindow`=5000 ms floor, `Quarantine`/`Admit`); adapter quarantines renderer surfaces on uncertain dispatch outcome and refuses surface sends until observed stop + window; `surface_test.go:TestG3QuarantineWindowAndObservedStopAdmission`, `mediation_test.go:TestG3UncertainSurfaceDispatchQuarantinesUntilObservedStop` |
| G4 real stop/blank/revocation + observation path; 60 s TTL never maps to a stop profile | PARTIAL → NEW contract + fake-verified path; live-window dependency stated | `surface.go:ValidateObservation`, `surface.go:ValidStopEvidence` (TTL-is-not-stop, transport-ack-claims-observation, observation-without-provenance reasons from receipts.json); `surface_test.go:TestG4ObservationEvidenceRules`. Real physical stop/blank needs the live window (F05) |
| G5 mediate every legacy actuation path | NEW (by construction) | `mediation.go:adapter.mediate` is the single seam; `halgw.go:handler` calls it for every non-query lane; `surface.go:surfaceAffecting` + `EffectMethods()`; `mediation_test.go:TestG5EveryEffectVerbIsMediated` |
| Persist intent before send; carry receipts through retries; crash at prepare/send/receipt boundaries | NEW | prepare/send/receipt crash positions covered in `ledger_test.go` + `mediation_test.go` (transport-loss → uncertain + quarantine; reply settle → sent; restart → uncertain reconciliation) |

Pre-existing (EXISTS, re-verified, not re-implemented): lane classification and
the §14 approval gate (`lanes.go`, `halgw.go`), boot_id fence, at-most-once
error taxonomy, roster/advert withdrawal seam, reviewed-method table.

## What was implemented (all inside adapters/halgw)

1. **`authority.go` (NEW)** — `ScopedGrant`, `GrantAuthority` (resolve grant by
   id + observed generation + enforced revocation epoch + fenced lease state),
   `EffectClaim`, and `VerifyEffect`: proof identity (action_id/digest shape/
   expiry) → grant claim → audience, subject, operation (via the
   method→grant-op table), object, generation, time, revocation, delegation
   narrowing, destination/data-class, lease term/epoch — each failing closed
   with a fixture-vocabulary reason (`grants.json` reason codes). `approval`
   objects are never consulted. Reason→§4.2 code mapping: authority/scope →
   UNAUTHORIZED; stale generation / withdrawn object / stale lease / not-held
   lease / quarantined surface → LEASE_LOST; malformed identity → SCHEMA_MISMATCH.
2. **`ledger.go` (NEW)** — durable send ledger mirroring host/halgw's marker
   protocol (`ledger.json` + `.ready`, atomic fsynced replacement): intent
   (`prepared`) is written before dispatch, outcomes settle to
   `sent/uncertain/rejected/expired`; duplicate same-ID+digest returns the
   recorded status; changed digest conflicts; expired work is never newly
   sent; marker-present-but-body-missing is state loss (effects refused);
   `prepared` rows left by a crash reconcile to `uncertain` on reopen (never
   blindly replayed); optional pinned installation identity refuses restored
   state from another host.
3. **`surface.go` (NEW)** — G1 reuse decision (`CheckRendererExpiryReuse`), G2
   steal predicate (`StaleForSteal`), G3 `surfaceGuard` (5000 ms floor from
   the receipt, observed-stopped admission), G4 observation/stop-evidence
   rules with receipts.json reason codes, and the G5 surface-affecting method
   list.
4. **`mediation.go` (NEW) + `halgw.go` (edited)** — one checked seam
   (`adapter.mediate`) called at exactly one point in the handler for every
   non-query lane: proofs+authority → surface guard → durable ledger → wire;
   after the wire, outcomes settle (uncertain ⇒ quarantine for renderer
   surfaces). New `Config` fields: `Authority`, `EnforcerID`, `Ledger`,
   `LedgerIdentity`, `QuarantineWindow`, `ObservedStopped`, `Now`.
5. Existing `halgw_test.go` effect sends now carry proofs + a grant claim
   (mediation is mandatory for effects) through the shared `register()` test
   double (permissive wildcard authority + temp ledger + fixed clock);
   transport/roster/lane semantics unchanged.
6. Tests: `authority_test.go`, `ledger_test.go`, `surface_test.go`,
   `mediation_test.go` — deterministic fake endpoints / in-memory authority /
   temp-ledger / fixed or scripted clocks; 53 top-level tests pass.

## Test commands and exit codes

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -count=1 -timeout=120s ./adapters/halgw/` | 0 (0.10s) |
| Vet | `GOTOOLCHAIN=auto go vet ./adapters/halgw/` | 0 |
| Race (scoped) | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -race -count=1 -timeout=300s ./adapters/halgw/` | 0 (≈2.1s wall; recorded, feasible) |
| Format | `gofmt -l adapters/halgw/` | clean |

Raw outputs: `phase5-tests.stdout`, `phase5-vet.stdout`, `phase5-race.stdout`
in this directory. `./...` was not run (concurrent agents own other packages).

## Files changed / added

- `adapters/halgw/authority.go`, `ledger.go`, `surface.go`, `mediation.go` (new)
- `adapters/halgw/halgw.go` (edited: Config fields, adapter state, handler seam)
- `adapters/halgw/halgw_test.go` (edited: register defaults, effect-proof helper,
  affected effect-send tests)
- `adapters/halgw/authority_test.go`, `ledger_test.go`, `surface_test.go`,
  `mediation_test.go` (new)
- `docs/evidence/phase5/gateway/` (this directory)

## Required changes outside owned packages

1. **Composition wiring (F10 mechanics)**: `fabricd`/worker composition must
   install a `halgw.GrantAuthority` implementation backed by the deployment's
   issuer records (revocations, observed generations, lease fences) and supply
   `Config.Ledger` + optional `LedgerIdentity`; without them effect sends fail
   closed by design.
2. **Request carrier (agentd / coordinator side)**: durable child task requests
   for device.command/device.admin must carry `action_id`, `request_digest`,
   `expires_at_ms`, `grant_id`, `principal_id`, `entity_id`, `capability_id`,
   `observed_generation` (and optional `lease_id`/`authority_term`/
   `resource_epoch`, `data_class`, `destination_id`) so the adapter can verify
   them at the send boundary. Today only `action_id`/`request_digest`/
   `expires_at_ms`/`approval` have producers.
3. **Registry route/generation binding**: mapping endpoint → entity/capability
   and feeding current observed generations to the authority is the registry
   wave (F10); with no observed generation the object-withdrawn/stale checks
   fail closed.
4. **Legacy ensemble**: route `ensemble.py` steal through `StaleForSteal` and
   disable auto-steal (ipad-lab read-only here — code change lives there).
5. **Real stop/observation (F05/G4)**: physical stop/blank + observed-stop
   receipts require the live window; only the contract and fake-verified path
   exist locally.

## Limitations

- Grant/issuer/revocation mechanics are fakes; production grants, revocations
  and observed generations come from the deployment authority (F10 open).
- Method→grant-operation mapping is coarse (`control` default; `render`,
  `persist` rows) — per-mechanism op assignment is endpoint policy for grant
  issuance.
- Whole-directory host loss is indistinguishable from a fresh install (same
  boundary host/halgw documents); the marker + pinned-identity options close
  the ledger-file-loss case, and operator reconciliation is required for
  whole-dir loss.
- Duplicate-protection is per action identity inside one ledger (fabric-side);
  cross-host dedupe still rides host/halgw's wire ledger.
- G1–G4 guardrails are the gateway half with fakes; ensemble/renderer
  integration and physical stop verification remain ipad-lab / live-window
  items (D11/CT27 residual).
- 53 deterministic tests + race pass; the remaining Phase-5 bullets
  (coordinator grant records, agentd tool factory, node-hosted job adapter)
  belong to sibling work packets.
