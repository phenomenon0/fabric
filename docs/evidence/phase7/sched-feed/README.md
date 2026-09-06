# Phase 7 sched feed — shadow comparison + gated activation

Residual packet at `github.com/phenomenon0/fabric` @ `38cfe6b` + in-tree
residuals. Ownership: `sched/place.go`, sched tests, this evidence dir.
`resourcebroker/evidence` and `store/` were READ-ONLY (their agents finished).
A concurrent agent edits `sched/onnode.go` (+ its Phase-8 drain changes in
`coordinator.go`/`place.go`): `onnode.go` was not touched, edits were kept
additive, and full `./sched` was not run — only the targeted packet command.

## Wiring shape (decision side)

The evidence engine was left untouched. sched consumes it through a new
coordinator-owned feed:

- **`sched/placement_evidence.go`** (new): `placementFeed` wraps the engine.
  - `placementKey(t, cd)` maps a post-filter candidate to the engine bucket
    key: provider = the physical node, contract = `task.Capability` +
    advert `model` + canonical `ctx=` runtime. Candidates without a model
    attr (non-model capabilities) are not feedable — the feed leaves their
    order untouched and records nothing for them.
  - `shadowFor(now, t, cands)`: computes the engine `Shadow` ranking over the
    post-filter candidates and returns the candidate order assign() will try.
    While the engine is **not active** — the production default — the order is
    the baseline order unchanged (shadow never applies). Only after the
    operator gate armed **and** the engine recorded a comparison window does
    `shadowFor` return the engine's proposed order — a 1:1 stable re-map of
    the same candidate set, never adding or removing a candidate, so hard
    compatibility/authority/liveness/resource filters stay authoritative.
  - `recordPlacement(...)`: called only after a successful lease. Records one
    engine `RecordComparison(baselineOrder, proposedOrder)` window per real
    placement plus a coordinator-side audit row (provider + contract chosen,
    baseline score, post-filter rank, candidate count, scorer version **0** =
    baseline-only — production never applies evidence before the gate).
  - `maybeActivate()`: attempts `engine.Activate(...)` once per cycle when the
    operator gate is set; the engine itself refuses until a comparison window
    was recorded (`ErrNoComparisonWindow`), so activation cannot arm on empty
    audit. No attempt when the gate is unset — production stays off.
  - `status()`/`explain()`: the coordinator-truthful surface — only rows this
    coordinator fed appear; an unfed key reports `no_evidence`.
- **`sched/coordinator.go`**: `Config.PlacementEvidence *evidence.Store`
  (optional; nil keeps pre-Phase-7 placement byte-identical) and
  `Config.PlacementEvidenceActivate bool` (the seam behind a
  `-placement-evidence-activate` flag; defaults false). `New` builds the feed
  when an engine is attached.
- **`sched/place.go`**: `place()` calls `maybeActivate()` each cycle;
  `assign()` calls `shadowFor` after `rank` (post-filter) and
  `recordPlacement` after the lease succeeds. `bound` (post-ACK time) stamps
  the audit row.
- Coordinator status surface: `Coordinator.PlacementEvidenceStatus()` and
  `Coordinator.PlacementExplain(cand, now)` (both exported, both truthful when
  no engine is attached).

## Tests (deterministic; no sleeps; fixed clock shared by coordinator + engine)

- `sched/placement_evidence_internal_test.go` (package sched, 5):
  - `TestEvidenceFeedShadowNeverApplies` — engine stats flip A/B; inactive
    feed returns the baseline order unchanged while the shadow result is
    exposed and differs; identical with no feed at all.
  - `TestEvidenceFeedSparseHistoryKeepsBaseline` — 19 valid samples + armed
    gate: proposed == baseline (no re-rank).
  - `TestEvidenceFeedActivationArmsAfterComparisonWindow` — activation refused
    (`ErrNoComparisonWindow`) before a window; after one recorded placement
    the gate arms and the applied order is the engine's proposed order; the
    decision audit row is baseline-only (scorer version 0, provider + contract,
    rank, candidate count).
  - `TestCoordinatorPlacementExplainIsTruthful` — engine Explain exposed with
    truthful adjustment/sample counts; unfed key → `no_evidence`; nil-feed
    coordinator reports disabled and no explanation.
  - `TestEvidenceFeedSkipsNonModelContracts` — probe.echo-style caps are not
    fed and their order is untouched.
- `sched/evidencefeed_test.go` (package sched_test, 2, real coordinator +
  real workers over the in-proc bus):
  - `TestEvidenceShadowOnPlacementsIdenticalWhileStatsDiffer` — a coordinator
    with the feed attached (gate off) and adversarial engine stats places
    every task on the same node as a coordinator with **no engine at all**
    (shadow never applies), while the engine's proposed order differs; the
    audit shows 2 windows / 2 decisions, version 0.
  - `TestEvidenceActivatedAppliesProposedOrderAfterWindow` — with the operator
    gate armed, the engine stays inactive until the first real placement
    records a window; the first task goes to the baseline winner, the second
    (post-activation) to the engine's proposed winner; Explain for the failing
    provider reports a negative adjustment.

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Targeted sched | `GOTOOLCHAIN=auto go test -count=1 -run 'Placement\|Shadow\|Explain\|Evidence' ./sched/` | 0 (`sched-feed-tests.stdout`, ~13 s) |
| Vet | `GOTOOLCHAIN=auto go vet ./sched/` | 0 (`sched-feed-vet.stdout`) |
| Race (new tests) | `GOTOOLCHAIN=auto go test -race -run 'TestEvidence\|TestEvidenceFeed' ./sched/` | 0 (`sched-feed-race.stdout`) |
| Other owned pkgs | `go test ./resourcebroker/... ./adapters/llamaswap/... ./adapters/resourcebroker/...` | 0 |
| Format | `gofmt -l sched/place.go sched/coordinator.go sched/placement_evidence.go …` | clean |

Full `./sched` and `./...` were not run (concurrent agent on `sched/onnode.go`;
re-verified at the end of the packet).

## Deferred items

- **CLI flag**: `-placement-evidence-activate` lives in `cmd/fabricd`
  (read-only here); the seam is `Config.PlacementEvidenceActivate`, which the
  coordinator refuses to honor until windows exist. Wiring the flag + engine
  construction in fabricd is the remaining integration step.
- **Key unification across processes**: the coordinator feed keys by node +
  advert attrs, while worker-side outcome records key by llama-swap URL; a
  cross-process join needs a shared provider identifier (deferred, documented).
- Full `./sched` and e2e reruns once `sched/onnode.go` settles.
