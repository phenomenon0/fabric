# Phase 7 — Evidence-informed placement, conservatively (broker/adapter-local)

Wave-11 work packet. Repo `github.com/phenomenon0/fabric` @ `7bf8cca`. Scope:
`resourcebroker/` (+ new subpackage `resourcebroker/evidence/`) and
`adapters/llamaswap/`; store and cmd/* read-only; no git ops.

## Gap table — grand-plan §5 Phase 7 bullets vs this packet

| Requirement | Status in tree | Delivered here |
|---|---|---|
| Persist actual selected provider + compatible contract (model/version/runtime config) | No stats surface existed | NEW `evidence.Store` bucket keyed by `(Provider, Contract{Capability, Model, Runtime})`; runtime config canonical (`ctx=…`); provider/model change ⇒ different comparable bucket (`evidence.go`). |
| Capture success/failure + latency + resource pressure | — | NEW `RecordInput{Kind, Latency, Pressure, Code}`; adapter records one outcome per backend generation with the broker device's used/capacity fraction (`llamaswap.go:recordOutcome/devicePressure`). |
| Exclude user-cancel/approval/dependency waits from provider-failure stats | — | NEW `OutcomeKind` taxonomy: only Success/Failure are "valid"; the three wait kinds are recorded for audit, counted separately, never enter EWMA or the sample floor (`evidence.go`, `TestWaitAndCancelKindsNeverPolluteFailureStats`, adapter `TestGenerateCancelledIsNotAProviderFailure`). |
| Aggregate metadata without leaking prompts/secrets/media | — | NEW structural guard: key/code fields restricted to a small identifier alphabet (`ErrInvalidKey`, no whitespace, bounded length); record API has no payload field; tests feed a secret prompt through the real handler and scan every retained string (`TestNoRawPayloadCanEnterTheStore`, `TestGenerateRecordsProviderOutcomesWithoutPayloadLeakage`). |
| Source cursor + scorer version so every recommendation reconstructs | — | NEW `Provenance{FromSeq,ToSeq,Observations,PolicyVersion}`; `Reconstruct(from,to)` replays raw retained events and reproduces the adjustment exactly (`TestRecommendationProvenanceReconstructs`); rows/explains carry `PolicyVersion` + store `Revision`. |
| Shadow mode: calculate but do not apply | — | NEW default inactive (`ShadowResult` exposes `BaselineOrder` vs `ProposedOrder` side by side; `AppliedOrder` stays baseline while inactive); Shadow is pure (`TestShadowNeverAppliesUntilActivation`, `TestShadowPlacementsIdenticalWhileStatsDiffer`). |
| Guardrails ≥20 samples, ≤24 h, EWMA, ±10 cap | — | NEW versioned `Policy` (v1: MinSamples 20, MaxAge 24h, Alpha 0.5, MaxAdjustment 10, RingCapacity 1024); sparse/stale/contradictory/no-evidence all fall back to the baseline unchanged (`scorer.go`; `TestSparseFloorAtTwentySamples`, `TestStalenessFallsBackToBaseline`, `TestPolicyDeltaIsBoundedAndMonotone`, `TestContradictoryEvidenceIsNeutral`). |
| Adjustment applied only AFTER compatibility/authority/liveness/resource filters | n/a (sched owns filters) | Documented contract: scorer receives only pre-filtered `Candidate`s and never re-admits a filtered-out key; tests assert filtered-out keys never appear in rows/orders; activation surfaces `AppliedOrder` as the only apply boundary. |
| Record why a candidate passed compatibility and how evidence changed its score | — | NEW `Explain`: baseline, adjustment, score, guardrail reason, sample counts, provenance, policy version/revision, active flag, human note (`TestExplainFieldsAreTruthful`). |
| Activation only after controlled comparison; immediate disable | — | NEW `RecordComparison` window hook; `Activate` refuses (`ErrNoComparisonWindow`) until ≥1 comparison recorded; `Deactivate` is instant (next read is baseline; `TestActivationRequiresComparisonAndDisableIsImmediate`). |
| Bounded/explainable/reversible, side-by-side shadow vs baseline | — | NEW engine tests; e2e/operator comparison hook = `RecordComparison` + `Status{Comparisons,…}`. |

## What was implemented

- **`resourcebroker/evidence/evidence.go`** — typed outcome ledger: `Store`,
  `Key/Contract`, `OutcomeKind`, per-bucket EWMA state over a bounded retained
  window plus all-time valid counters, provenance cursors, `Reconstruct`,
  payload-proof field validation.
- **`resourcebroker/evidence/scorer.go`** — versioned `Policy` (v1 numbers per
  the plan), guardrail evaluation (no_evidence/sparse/stale/contradictory →
  neutral baseline), delta formula clamped to ±10 over (failure EWMA, latency
  EWMA), `Recommend`/`Shadow`/`Explain`, activation + immediate disable +
  comparison hook, `Status`.
- **`adapters/llamaswap/llamaswap.go`** — optional `Config.Evidence`
  (nil keeps existing wiring/tests compatible); `generate` records exactly one
  outcome per backend call (success / failure / user_cancel on the handler
  context; `deadline` vs `error` short codes), measuring backend latency and
  post-service device pressure; admission failures (no backend call) are not
  recorded.
- Deterministic tests: 14 engine tests (`evidence_test.go`; fixed clocks, no
  sleeps) + 3 adapter tests (`llamaswap_evidence_test.go`, fake swap, real
  generate handler incl. blocked-provider cancel).

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Tests | `GOTOOLCHAIN=auto go test -count=1 ./resourcebroker/... ./adapters/llamaswap/... ./adapters/resourcebroker/...` | 0 (`phase7-tests.stdout`) |
| Vet | `GOTOOLCHAIN=auto go vet ./resourcebroker/... ./adapters/llamaswap/...` | 0 (`phase7-vet.stdout`) |
| Race | `GOTOOLCHAIN=auto go test -race -count=1 ./resourcebroker/... ./adapters/llamaswap/` | 0 (`phase7-race.stdout`) |
| Format | `gofmt -l resourcebroker/ adapters/llamaswap/` | clean |

`./...` not run (concurrent agents editing halgw/cmd). Race run was feasible
(~5–7 s) and executed. Full suite exit codes cross-checked with the evidencelogged above.

## Required changes elsewhere (not implemented here — out of scope/ownership)

1. **sched/place.go integration**: compute per-instance baselines, call
   `evidence.Shadow` on the post-filter candidate set, and — only after the
   reviewed controlled comparison and `Activate` — read `AppliedOrder`; keep
   `score()` untouched while inactive (shadow never applies).
2. **cmd/fabric-worker wiring**: construct the `evidence.Store`, attach it to
   the llamaswap adapter's `Config.Evidence`, and expose `Status`/`Explain`/
   disable via a control surface (host.resource proto fields are a
   natural candidate — currently broker-local Go API only).
3. **Durability**: this store is broker-local (in-memory, reconstructible from
   its cursors while the process lives). Cross-restart persistence would need a
   small append-only keyed event table in `store/` (read-only here): e.g.
   `INSERT INTO placement_evidence(provider, cap, model, runtime, kind, at_ms,
   latency_ms, pressure, code) …` with monotonic `seq`; the exact store API is
   listed here so a later wave can add it without redesigning the scorer.

## Limitations

- In-memory only; ring capacity bounds the EWMA window (all-time counters keep
  the 20-sample floor). Scores for providers a caller never feeds as filtered
  candidates are never computed (filters stay authoritative).
- Activation is armed at the engine; nothing in-tree consumes `AppliedOrder`,
  so production placement is unchanged until the sched integration lands.
- Latency samples come from the real clock at the adapter; scorer guardrail
  tests are clock-injected and deterministic.
