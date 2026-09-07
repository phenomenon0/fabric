# Phase 9 — acceptance-matrix completion (J2 shared compute, J5 adaptive placement)

Residual packet. Repo `/home/omen/Documents/Project/fabric` @ `e7b6fca` (working
tree; no git ops). Ownership: `scripts/phase9_acceptance.py` (extended, seeded
behavior not regressed), this evidence dir, and the matrix table in
`docs/evidence/phase9/runner/README.md`. `sched/`, `resourcebroker/`, `store/`
and `cmd/*` were READ-ONLY (concurrent agents) — read for vocabulary, never
modified.

Date: 2026-09-07. The seed pass (`docs/evidence/phase9/runner/`, @ `7bf8cca`)
left journeys J2 and J5 with no executable scenario and flagged them as the two
remaining CT gaps (`ct_obligations_pending`). This pass adds both journeys as
deterministic, pure-stdlib, in-process model scenarios inside the runner, so
the FULL runner now reports every journey J1..J7 executed on one reproducible
pass.

## Inventory of the seven-journey manifest (before → after this pass)

| Journey | Scenario rows (family) | Status before | Status after | Executed obligations |
|---|---|---|---|---|
| J1 durable agent survives restart | 7 fabricd e2e (`TestE2E…`/MIG families) | executed (seed) | executed | 4 |
| **J2 shared compute** | **6 model scenarios (`ModelJ2SharedCompute…`)** | **empty / flagged pending** | **executed** | **6** |

> Go-side acceptance for J2's semantics lives in the sched suites:
> `sched` on-node bindings (TestOnNode*/TestSeams*, cross-node bind +
> fenced leases + teardown-exactly-once), drain isolation
> (TestDrainWaitsForRunningWork*, TestDrainClosesOnNodeSession*), and
> offline/refusal paths (TestDrainOfflineNode*). The model rows encode the
> same vocabulary for the pure-stdlib runner.
| J3 physical intent vs observation | 15 fabricd e2e (GatewayF10/StoreBacked/Phase6) | executed (seed) | executed | 6 |
| J4 device disappears/rejoins | 4 fabricd e2e (Phase6/StoreBacked/Phase8 families) | executed (seed) | executed | 3 |
| **J5 evidence placement** | **8 model scenarios (`ModelJ5AdaptivePlacement…`)** | **empty / flagged pending** | **executed** | **6** |

> Go-side acceptance for J5: `sched/placement_evidence.go` tests
> (TestEvidenceShadowNeverApplies, TestEvidenceActivatedAppliesProposedOrder
> AfterWindow, sparse-19 guardrail, +/-10 bound) and the broker contention/
> durable suites (TestConcurrentDurableRecords…). The model rows mirror
> those semantics without importing sched.
| J6 maintenance during active work | 1 fabricd e2e (Phase8Restart) | executed (seed) | executed | 3 |
| J7 job on a node | 2 fabricd e2e (StoreBacked/Phase6) | executed (seed) | executed | 2 |

Manifest-level flags cleared: `ct_obligations_pending` held exactly two rows
(J2, J5 — “proven in sched suites, not a fabricd e2e”). After this pass every
journey matched, so `ct_obligations_pending` is `[]` and
`ct_obligations_executed` grew from 18 to 30 obligations. Scenario count on one
full pass: 38 (24 fabricd e2e tests + 14 model scenarios; 13 subtest passes
inside the e2e families are counted as today).

## What the J2 model scenarios assert (shared compute across two nodes)

Model vocabulary mirrors store lease rows and sched `onnode.go`/`place.go`
semantics — a job binds its I/O session on node **A** while its compute lease
lives on node **B**; every binding needs a live fenced lease on its own node;
activation requires the complete required binding set; draining/offline nodes
refuse new work (Phase-8 drain fence); slots are never oversubscribed or
unsafely evicted. No `sched` import; fixed clock, no network/hardware.

1. `ModelJ2SharedComputeCrossNodeBindingsResolve` — job starts with the I/O
   session bound on node-a and a fenced compute lease on node-b (cross-node
   shared compute); the compute lease explicitly declares its bound I/O.
2. `ModelJ2SharedComputePerNodeLeaseScopeFailClosed` — leases resolve per
   node/entity/capability: a node-a I/O lease can never satisfy the node-b
   compute binding; io-only or compute-only sets never activate (no implicit
   sensor access from compute permission); refused starts unwind holds.
3. `ModelJ2SharedComputeNoOversubscriptionNoUnsafeEviction` — a live compute
   slot refuses a second holder without evicting the first; voluntary release
   yields progress.
4. `ModelJ2SharedComputeDrainComputeNodeKeepsIoAlive` — draining node B
   refuses new compute binds while the live I/O session on node A stays alive;
   a new cross-node start is refused and its partial hold is unwound.
5. `ModelJ2SharedComputeDrainIoNodeKeepsComputeAlive` — the reverse: draining
   node A refuses new source binds while a live compute lease on node B stays
   alive (both directions of the contract).
6. `ModelJ2SharedComputeOfflineRejoinNeedsFreshObservation` — an offline
   compute node refuses binds and keeps I/O on A alive; rejoin mints a fresh
   observation and pre-outage lease tokens never verify; only a fresh bind
   resolves.

## What the J5 model scenarios assert (adaptive placement decision path)

Model vocabulary mirrors `resourcebroker/evidence` Policy v1 (MinSamples 20,
MaxAge 24 h, EWMA α = 0.5, adjustment clamped to ±10, latency scale 5 s) and
the `sched/placement_evidence.go` feed (`shadowFor`/`recordPlacement`/
`maybeActivate`). Candidate baselines [p1=90, p2=85]; evidence feeds 20
failures to the baseline winner and 20 successes to the runner-up so the
proposed order would flip to [p2, p1] once allowed.

1. `ModelJ5AdaptivePlacementShadowExposedButNeverAppliedWhileInactive` — full
   evidence exposes `ProposedOrder != BaselineOrder` while the inactive engine
   applies baseline (shadow never applies); one comparison window is recorded
   per real placement.
2. `ModelJ5AdaptivePlacementActivationRequiresComparisonWindow` — activation
   is refused until a real placement records a comparison window (no arming on
   an empty audit); the applied order stays baseline until then.
3. `ModelJ5AdaptivePlacementActivationAppliesProposedOrderForFedKey` — once
   active, the applied order becomes the engine's ProposedOrder — a 1:1 stable
   re-map of the same candidate set (hard filters authoritative) — and the
   evidence winner is placed.
4. `ModelJ5AdaptivePlacementSparseFloorKeepsBaselineBelowSampleFloor` — with
   < 20 valid samples the baseline placement is kept unchanged (guardrail
   floor; wait-kind outcomes never count toward the floor); the flip happens
   exactly at the 20th valid sample.
5. `ModelJ5AdaptivePlacementStaleEvidenceIsNeutral` — observations older than
   24 h are stale: baseline unchanged.
6. `ModelJ5AdaptivePlacementContradictoryEvidenceIsNeutral` — a near-50/50
   outcome mix and no-evidence buckets are neutral: baseline unchanged.
7. `ModelJ5AdaptivePlacementMixedOrIndistinguishableSetKeepsBaseline` — unfed
   candidates (no model attr) and indistinguishable same-key instances keep
   the baseline order; a mixed set falls back instead of partially re-ordering.
8. `ModelJ5AdaptivePlacementAdjustmentBoundedAndDisableRestoresBaseline` —
   adjustments stay within ±10 (observed at both bounds) and an immediate
   disable restores the baseline order on the next decision.

## Runner change (extend, no regression)

`scripts/phase9_acceptance.py` keeps its CLI, evidence discipline and refusal
to overwrite. In addition it now executes the 14 model scenarios in-process
after the CMD (pure stdlib, deterministic, timestamp-free output), appends
their PASS/FAIL section to `<label>.stdout`, adds `model.pass`/`model.fail`
counts, merges passed model scenario names into the journey/CT manifest
(J2/J5 prefixes `ModelJ2SharedCompute`, `ModelJ5AdaptivePlacement`), and exits
0 only when the CMD exits 0 AND every model scenario passes. The go-test-only
behavior for J1/J3/J4/J6/J7 is unchanged.

## Commands and exit codes

| Command | Result | Evidence |
|---|---|---|
| `python3 scripts/phase9_acceptance.py docs/evidence/phase9/matrix-completion seven-journey-complete . -- env GOTOOLCHAIN=auto go test -json -count=1 -timeout=600s ./cmd/fabricd/... -run 'Test(E2E\|GatewayF10\|GatewayStoreBacked\|Phase6\|Phase8Restart)'` | exit 0; test.pass 24, subtest.pass 13, model.pass 14, model.fail 0 | `seven-journey-complete.json/.stdout/.stderr/.manifest.json` |
| same with label `seven-journey-complete-rerun-1` | exit 0; identical counts | `seven-journey-complete-rerun-1.*` |
| same with label `seven-journey-complete-rerun-2` | exit 0; identical counts | `seven-journey-complete-rerun-2.*` |
| `python3 -m py_compile scripts/phase9_acceptance.py` | exit 0 | — |

## Determinism (rerun twice)

All three passes report the same exit code (0), the same scenario sets (38
scenarios; 24 + 14 identical names across runs), the same per-journey
`evidence_scenarios_run`, and the same executed-obligation set. The model
section of `<label>.stdout` is byte-identical across the three runs. The only
byte-level difference in stdout is `go test -json`'s own per-event wall-clock
`Time` and `Elapsed` fields (recorded durations 21.074 / 21.165 / 20.677 s),
which are inherent to the go tool, not to the runner or the scenarios.
