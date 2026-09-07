# W13-01 repair — provider-key edges

Repo @ `bc4f0dd` (clean). Ownership: `sched/placement_evidence.go`,
`adapters/llamaswap/llamaswap.go`, their tests, this evidence dir.
`store/`, `cmd/` READ-ONLY. No git ops.

Finding: `docs/evidence/phase13-review/findings-wave13-2026-09-07.md` W13-01
(MINOR).

## (a) sched ctx parsing — malformed/missing ctx is non-feedable

**Before:** `placementKey` ran `strconv.Atoi(attrs["ctx"])` and silently mapped
an error to `ctx = 0` → empty runtime descriptor. A candidate whose advert
lacked a numeric ctx was therefore *feedable* under a key that never matches
the worker's `ctx=N` outcome rows (the old code's invalid `"ctx="` descriptor
would have been rejected — the new code quietly bucketed it at ctx 0 instead).

**Fix (`sched/placement_evidence.go`):**
- ctx attribute **missing** → candidate is NON-feedable (`ok=false`), exactly
  like the non-model capability rule — no shadow row, no decision record.
- ctx attribute **present but non-numeric** (broken advert) → NON-feedable.
- ctx **explicitly numeric 0** stays feedable (runtime `""`): the worker's
  model config publishes ctx=0 identically, so both sides build the same empty
  runtime and join.

**Test** (`placement_evidence_internal_test.go`): malformed and missing ctx are
non-feedable; numeric `"0"` is feedable with provider B and empty runtime.

## (b) llamaswap providerID — attached fabric with empty node refuses

**Before:** `providerID()` fell back to the llama-swap URL whenever the advert
node was empty — including when a fabric was attached — so a misconfigured
production wiring would record URL-keyed outcomes while the coordinator keys
decisions by node: silent split buckets, no join, no error.

**Fix (`adapters/llamaswap/llamaswap.go`):**
- New pure seam `providerNode(ad *fabricv0.Advert, url)`:
  - `ad == nil` (no fabric attached — the documented fabric-less embedder
    path) → URL fallback, no error.
  - attached advert with a node → that node.
  - attached advert with an **empty node** → error (never a URL fallback).
- `evidenceProvider()` feeds the fabric advert (or nil) into `providerNode`;
  `evidenceKey(model)` now returns `(Key, error)` and propagates the refusal;
  `recordOutcome` logs the refusal loudly (`slog.Error`) and records nothing —
  no URL-keyed row can be produced while a fabric is attached.
- Production cannot actually reach the split state through the supported
  constructor: `fabric.Open` fails closed on an empty `Config.Node` (the advert
  node is `cfg.Node`), so the empty-advert branch is defense in depth for any
  future wiring that builds an advert another way.

**Tests (`llamaswap_w13_test.go`):**
- `TestProviderNodeRefusesEmptyAdvertNode` — embedder (nil advert) keeps the
  URL; real node wins; empty-node advert is refused.
- `TestEmptyAdvertNodeIsRefusedBeforeAnyOutcome` — `fabric.Open` with an empty
  node fails closed, so no outcome can ever be recorded under a split key.
- `TestEmbedderWithoutFabricKeepsURLEvidenceKeys` — the fabric-less embedder
  key still carries the URL.

Existing key-unification tests (node-keyed round trip on fabric `alpha`;
embedder durable/leakage tests on the URL fallback) all still pass.

## Verification (recorded in this directory)

| Check | Command | Exit |
|---|---|---|
| Tests | `GOTOOLCHAIN=auto go test -count=1 ./sched/ ./adapters/llamaswap/... ./resourcebroker/...` | 0 (`w13-tests.stdout`, sched 22.7 s) |
| Vet | `go vet ./sched/ ./adapters/llamaswap/... ./resourcebroker/...` | 0 (`w13-vet.stdout`) |
| Race (new tests) | `go test -race -run 'TestPlacementKeyIsTheCanonicalSharedKey\|TestProviderNodeRefuses\|TestEmptyAdvertNodeIsRefused\|TestEmbedderWithoutFabricKeepsURL\|TestWorkerOutcomeUsesTheCoordinatorDecisionKey' ./sched/ ./adapters/llamaswap/` | 0, ~3.9 s (`w13-race.stdout`) |
| Format | `gofmt -l sched/placement_evidence.go adapters/llamaswap/` | clean |

## Files changed

- `sched/placement_evidence.go` (+ internal test update)
- `adapters/llamaswap/llamaswap.go`, `llamaswap_w13_test.go` (new)
- `docs/evidence/phase7/key-unification/w13/` (this README + logs)
