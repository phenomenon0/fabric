# Phase 5 — Wave-9 packet B: coordinator grant issuance + effect-request carrier + fabric-worker wiring

Repo `github.com/phenomenon0/fabric` @ `4627a6d` + the store-authority packet
(schema rev 3: grants/leases; `store/authority.go` IssueGrant/RevokeGrant/
ResolveGrant/… — read-only here, its agent finished). Ownership: sched/
unchanged this packet; root `fabric.go`/`types.go` seams via two NEW root
files; `cmd/fabric-worker/`; proto unchanged (no carrier proto field was needed
— see below); tests. adapters/halgw, registry/, cmd/fabricd, store/,
adapters/agentd untouched.

## What was implemented

### 1. Coordinator issuance (`effectgrant.go`, root seam, new)
`fabric.IssueGrant(st, now, EffectGrant)`, `fabric.RevokeGrant(st, now, id, reason)`
and `fabric.Grant(st, id)` mint/revoke/resolve durable grants under the fixed
coordinator credential (`GrantIssuerCoordinator`). Frozen semantics are
enforced by the store inside one journaled transaction: operation vocabulary,
audience/object pins, and — for delegated effects — parent narrowing
(widening refused; revoked parents cannot delegate); lease-scoped grants pin
term/epoch. Cancellation/withdrawal of the approved effect calls
`RevokeGrant`, which durably bumps the revocation epoch every later effect
request sees. (The coordinator *approval flow itself* still lives in the
gateway/authority owner's lane; this seam is the issuance surface W9c's
store-backed GrantAuthority consumes.)

### 2. Carrier (`effectrequest.go`, root seam, new)
`fabric.EffectRequest` + field-name constants emit the struct payload fields
the adapter's send-boundary claim decoder reads (`claimFromFields`):
grant_id, principal_id, entity_id, capability_id, observed_generation,
action_id, request_digest, expires_at_ms, data_class, destination_id,
lease_id, authority_term, resource_epoch. No task.proto change was required —
effect requests already travel as opaque structs on the command lane, so no fp
rotation was needed. Producers (an agent/operator composing a request after
issuance) now have one builder + one name list.

### 3. fabric-worker wiring (`cmd/fabric-worker/gateway.go`, new; `main.go`)
Mirrors the fabricd F10 composition with the same Validate discipline:
`-gateway-*` flags; `workerGatewayConfig.Enabled/Validate` is the single gate
(any option without `-gateway-authority` refused; dev requires grants dir +
ledger dir; **store-backed refused with a precise wave-9c reason** — the
store-backed GrantAuthority adapter is not in the tree yet; unknown modes
refused). `composeWorkerGateway` installs the registry projection + roster
feed + `workerDevAuthority` (grant documents + revocation epochs + registry
generations, `ProjectionBacked` single-projection check) + ledger directory.
The halgw adapter entry passes `Authority/EnforcerID/Ledger/LedgerIdentity/
Registry/Roster` through when a composition is installed; `-gateway-*` without
`-adapters halgw` fails closed. `scopedFromStoreGrant` is the ResolveGrant →
halgw-compatible mapping (field-for-field, incl. ParentScope and Revoked) the
wave-9c store-backed authority will consume.

## Tests (deterministic; fixed clocks or future-dated fixtures, no wall-clock
assertions)

- Root `grant_test.go`: issuance persists and resolves under the coordinator
  credential; revocation bumps epoch and a fresh-disk full replay reconstructs
  the grant revoked at epoch 1 (never resurrected); parent widening and
  revoked-parent delegation refused at issuance; carrier builder emits every
  claim field.
- `cmd/fabric-worker/gateway_test.go`: Validate matrix (dev coherent passes;
  options-without-authority, dev-missing-grants, dev-missing-ledger,
  store-backed, unknown all refused with precise reasons); composition
  constructs with single projection; **full lane enforcement**: over a real
  fabric.Open + halgw.Register with the composed config — no grant →
  UNAUTHORIZED with zero wire calls; recorded grant → exactly one `media.play`
  on the fake gateway; a revocation file → next request UNAUTHORIZED and no
  further wire call; `scopedFromStoreGrant` mapping field alignment.

## Verification (issuance-*.exit/stdout)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... ./cmd/fabric-worker/... . ./internal/fp/` → exit 0.
- `go vet ./sched/ ./worker/ ./cmd/fabric-worker/ .` → exit 0.
- `go test -race` scoped to the new issuance/carrier/gateway tests → exit 0.
- gofmt clean.

## FNDW9-05 repair (this working tree): coordinator-only issuance by construction

Wave-9 review finding FNDW9-05 (docs/evidence/phase9-review/findings-wave9-2026-09-05.md):
root issuance was exported package functions over a bare `*store.Store`, so any
code holding a store handle could mint. Repair, `effectgrant.go`:

- **`fabric.Issuer` replaces the bare-store mint functions.** `Issue`/`Revoke`
  are methods on `Issuer`, and the only way to obtain an `Issuer` is
  `(*Fabric).Issuer()`, which yields a usable value only on a coordinator-bound
  Fabric — a store AND a coordinator bound (the shapes `Open` with
  `Config.Store` and fabricd's `Attach` build). The zero `Issuer` and any
  Fabric without the coordinator binding refuse every mint/revoke with
  `fabric.ErrNotCoordinator`. No exported function mints from a store handle
  anymore.
- Reads stay open: `fabric.Grant(st, id)` still resolves a durable row on any
  journaled projection — a grant row is public evidence, not an authority the
  reader holds (matches store.ResolveGrant being open).
- `grant_test.go` now routes issuance through the coordinator surface
  (journal store + `sched.New` coordinator + `fabric.Attach`, the fabricd
  shape) and adds `TestNonCoordinatorCallerCannotMint`: the zero Issuer and a
  coordinator-less attached Fabric both refuse Issue/Revoke with
  `ErrNotCoordinator`, and no forged row is journaled. Parent-narrowing and
  replay tests are unchanged in behavior but mint through the Issuer.

### FNDW9-05 verification (fndw9-*.exit/stdout)
- `GOTOOLCHAIN=auto go test -count=1 . ./store/...` → exit 0.
- `GOTOOLCHAIN=auto go vet .` → exit 0.
- `go test -race` scoped to the non-coordinator + coordinator issuance tests →
  exit 0. gofmt clean.

## Required changes elsewhere (precise)
1. Wave-9c: the store-backed GrantAuthority adapter (cmd/fabricd or halgw)
   implementing halgw.GrantAuthority over store.ResolveGrant/ResolveLease,
   consuming `scopedFromStoreGrant`; store-backed `-gateway-authority` is
   refused until then (both daemon and worker).
2. The coordinator approval flow owner should call `Issuer.Issue`/`Revoke` on
   the coordinator-bound Fabric at the approve/cancel edges to make
   issuance-on-approval and revocation-on-cancel end to end (the seam +
   persistence are proven here; minting is now coordinator-only by
   construction rather than by caller discipline).
3. A lease authority for lease-scoped renderer verbs remains F10 OPEN (the dev
   authority fails closed on any lease claim).
