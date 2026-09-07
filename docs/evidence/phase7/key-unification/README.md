# Phase 7 provider-key unification — decision→outcome joins

Residual packet at `github.com/phenomenon0/fabric` @ `e7b6fca` (worktree clean
at start). Ownership: `sched/placement_evidence.go`, `adapters/llamaswap/`,
`resourcebroker/evidence` key helpers, tests, this evidence dir. `store/`,
`adapters/halgw/`, `cmd/*` READ-ONLY. No git ops.

## Problem (deferred Phase-7 item)

The coordinator's decision feed keyed placements by **node + advert contract**
(`placementKey`: provider = worker node), while the worker's llamaswap outcome
recorder keyed outcomes by **llama-swap transport URL** — the two key spaces
never joined, so decision→outcome comparison windows only ever saw one side of
a key.

## Fix: one canonical key function on both sides

**`resourcebroker/evidence/evidence.go`** — new exported `ModelKey(provider,
capability, model string, ctx int) Key` is THE canonical builder:
provider = the physical node the coordinator placed (the advert identity the
coordinator's registry saw), contract = capability + model + canonical `ctx=N`
runtime descriptor (`ctx <= 0` → empty runtime, never a malformed `ctx=`).

- **`sched/placement_evidence.go`**: `placementKey` now delegates to
  `evidence.ModelKey(workerNode(w), t.Capability, model, ctx)` with the ctx
  parsed from the advert's `ctx` attribute (the same number the worker
  published from its configured context length); a non-numeric ctx degrades to
  an empty runtime descriptor.
- **`adapters/llamaswap/llamaswap.go`**: `evidenceKey` builds
  `evidence.ModelKey(a.providerID(), Cap, model, ctx)` where `providerID()` is
  the node this worker advertises (`f.Advert().GetNode()`). The llama-swap URL
  survives only as the documented fallback for embedders with no fabric
  (`f == nil`, i.e. programmatic/tests); production records never carry the
  transport URL. Multi-provider workers map deterministically because the node
  is the advert identity the coordinator placed; the model name is the same
  contract attribute on both sides.

## Tests (deterministic)

- `resourcebroker/evidence/key_unify_test.go`:
  - `TestModelKeyIsCanonicalAndDeterministic` — shape, determinism, canonical
    string `node/cap:model:ctx=1024`, empty runtime for ctx 0, worker-vs-
    coordinator agreement.
  - `TestDecisionAndOutcomeJoinUnderOneCanonicalKey` — a decision candidate
    and 20 outcome records under one `ModelKey` merge into one bucket
    (SampleCount 20 on the decision row).
- `sched/placement_evidence_internal_test.go`:
  `TestPlacementKeyIsTheCanonicalSharedKey` — `placementKey` equals
  `evidence.ModelKey("A","llm.generate","m@1",1024)`; non-numeric ctx attr
  degrades cleanly.
- `adapters/llamaswap/llamaswap_unify_test.go`:
  `TestWorkerOutcomeUsesTheCoordinatorDecisionKey` — full round trip: fabric
  on node `alpha`, Register + one real generation; outcomes land in exactly
  one bucket under `ModelKey("alpha","llm.generate","small",1024)`; the old
  URL-shaped key is absent; a coordinator-style decision row over the same key
  sees the joined outcome count.

Existing URL-keyed assertions were updated only where the Register path now
records under the node (the fabric-backed leakage test); nil-fabric embedder
tests keep the documented URL fallback unchanged.

## Compatibility note (pre-existing rows)

Rows recorded by earlier builds under the URL provider shape remain readable
and reconstructible (append-only), but no new production record uses that
shape: the engine treats the node-keyed bucket as the comparable one and the
URL key space simply stops growing. No migration is needed because the old
rows never joined with coordinator decisions anyway (they were the orphaned
side of the key); operators comparing pre/post-unification windows should
expect outcome buckets to move to the node key going forward.

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Tests | `GOTOOLCHAIN=auto go test -count=1 ./sched/ ./resourcebroker/... ./adapters/llamaswap/...` | 0 (`key-tests.stdout`, sched 22.7 s) |
| Vet | `go vet ./sched/ ./resourcebroker/... ./adapters/llamaswap/...` | 0 (`key-vet.stdout`) |
| Race (new tests) | `go test -race -run 'TestModelKeyIsCanonical\|TestDecisionAndOutcomeJoin\|TestPlacementKeyIsTheCanonicalSharedKey\|TestWorkerOutcomeUsesTheCoordinatorDecisionKey' ./sched/ ./resourcebroker/evidence/ ./adapters/llamaswap/` | 0, ~2 s (`key-race.stdout`) |
| Format | `gofmt -l sched/placement_evidence.go resourcebroker/evidence/ adapters/llamaswap/` | clean |

## Files changed

- `resourcebroker/evidence/evidence.go` (+`ModelKey`), `key_unify_test.go` (new)
- `sched/placement_evidence.go` (delegates to `ModelKey`),
  `placement_evidence_internal_test.go` (+test)
- `adapters/llamaswap/llamaswap.go` (node-keyed `providerID`/`evidenceKey`),
  `llamaswap_evidence_test.go` (fabric-backed test keys updated),
  `llamaswap_unify_test.go` (new)
- `docs/evidence/phase7/key-unification/` (this README + logs)

## Deferred

Coordinator decision rows and worker outcome rows now share one canonical key
within a process pair; a durable cross-process join still assumes the worker's
`fabric` advert node equals what the coordinator saw (true within one cell).
Operator-facing joins (Status surfaces) remain future work.
