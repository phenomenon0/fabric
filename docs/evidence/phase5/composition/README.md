# Phase 5 — F10 composition install (gateway authority chain in the daemon)

Date: 2026-09-05. Repo `/home/omen/Documents/Project/fabric` (working tree; no
commits by this packet) with the FNDW8 repair packet (FNDW8-01/-02) and the
Wave-9 packet C store-backed authority mode (store/authority.go landed: schema
rev 3 grants+leases tables; store read-only here). Scope: compose a
GrantAuthority, the durable send-ledger directory and the registry roster
into one install, wire it into fabricd's serve path via `-gateway.*` flags,
and prove the effect path end to end over the fabric lane with a real adapter
(adapters/halgw).

## Composition shape

| Piece | What this packet installs | Real vs DEV |
|---|---|---|
| Grant authority | `-gateway-authority dev` → `DevAuthority` (cmd/fabricd/gateway.go): ScopedGrant documents under `<grants-dir>/grants/<id>.json` (the grants.json fixture encoding the enforcer contract is defined against), re-read on every verification; enforced revocation epochs under `revocations/<id>`; object generation/withdrawal resolved live from the registry projection. `store-backed` mode is refused at boot until durable grant rows exist. | DEV authority (durable files), fail-closed — **the store has no grant rows** (audited below) |
| Send ledger | `-gateway-ledger-dir` (+ optional `-gateway-ledger-identity`): the adapter's marker-protected durable send ledger (adapters/halgw/ledger.go); effects are refused without it | REAL |
| Registry roster | `-gateway-roster-file` (JSON array of registry.Observation → `registry.SliceSource`) synced into a `registry.Store` (`-gateway-registry-dir` to persist it); the adapter gates offers/sends on the projection (withdrawn objects and stale generations refused) | Mechanic REAL, feed DEV (validated static roster; live fleethub snapshot consumer is the registry agent's item) |
| Adapter host | The composition is installed by fabricd's serve path (validated & materialized at boot); the adapter itself runs on a worker — `cmd/fabric-worker`'s halgw entry is a read-only file for this packet, so the required existing-file change there (flags → `halgw.Config{Authority, Ledger, Registry, Roster}`) is recorded, not made | — |

Audit (what is real vs dev, per the F10 packet rule): the fabric store has NO
durable grant/revocation rows — schema is queues/schema_meta/workers/tasks/
task_events/run_secrets/task_dependencies; approvals exist only as BLOCKED
task_events rows naming a task, not a scoped grant
(no audience/operation/object/generation vocabulary); registry/doc.go:
"No issuer, no grant/lease rows, no revocation distribution (F10 OPEN)";
halgw/authority.go: "issuer mechanics ... remain OPEN F10". This packet
therefore does NOT invent a store schema; it ships the dev authority and
records the REQUIRED store change precisely (durable grant/revocation rows +
a coordinator issuance API, plus a lease authority for lease-scoped renderer
verbs). No `fabric.go` edit was needed; no root seam file was added.

## Scenario table

| # | Packet requirement | How driven | Outcome | Result |
|---|---|---|---|---|
| F10-1 | Effect without grant → UNAUTHORIZED fail closed | Real fabric worker + halgw adapter composed with DevAuthority + ledger + roster; `fabric.Do` a `device.command` effect claiming no grant, then an unknown grant id | Both refused `UNAUTHORIZED`; the fake gateway saw zero wire calls | PASS — `TestGatewayF10EffectWithoutGrantFailsClosed` |
| F10-2 | With a durable grant + ledger → effect sent | Operator-written grant doc in the grants dir; effect via `device.command` (`media.play`) | Wire received exactly one `media.play`; the durable send ledger row is `sent` | PASS — `TestGatewayF10GrantedEffectSendsAndLedgerRecords` |
| F10-3 | Duplicate action id → recorded status, no second wire send | Same action id + digest issued twice | Second reply carries `receipt.duplicate=true` with the recorded `sent` status; the wire saw exactly one call | PASS — same test |
| F10-4 | Withdrawn roster object refuses | Registry projection applies an empty-capability observation (withdrawal) for the object | Refused `LEASE_LOST`, zero wire calls | PASS — `TestGatewayF10WithdrawnAndStaleGenerationRefuse` |
| F10-5 | Grant with advanced generation refuses | Registry projection observes the object at a newer generation than the grant pins | Refused `LEASE_LOST` (stale generation), zero wire calls — including when the claim carries the new generation, because the authority's observed generation still mismatches the grant's | PASS — same test |
| F10-6 | Revocation → fail closed, durable | `DevAuthority.Revoke` writes the revocation epoch; a fresh authority over the same directory still refuses | Refused `UNAUTHORIZED` after revoke; only the pre-revocation send reached the wire; a reopened authority sees the revocation | PASS — `TestGatewayF10RevocationFailsClosed` |
| F10-7 | Lease-scoped renderer effects fail closed (no lease authority) | Grant covers `render`; claim `scene.present` without a lease fence | Refused `LEASE_LOST` reason `lease-required` (FNDW6-02); the composition ships no lease authority (F10 open) so renderer-content verbs can never be sent through it | PASS — `TestGatewayF10LeaseScopedRendererEffectFailsClosed` |
| F10-8 | Boot refuses unimplemented/incoherent modes — Validate is the single gate (FNDW8-01) | Enumerated matrix: every lone option (grants-dir, ledger-dir, ledger-identity, enforcer, roster-file, registry-dir) without authority; grants+ledger without authority; store-backed; unknown; dev without grants/ledger; dev grants+identity without ledger | Each fails closed at Validate (and at ComposeGateway, which never interprets config itself) with a precise reason naming the missing piece; coherent dev configurations pass; zero-value config composes nothing | PASS — `TestGatewayF10ComposeValidateIsTheSingleGate` |
| F10-9 | Authority↔registry single projection (FNDW8-02) | DevAuthority declares its registry store (`halgw.ProjectionBacked`); `halgw.RequireSingleProjection` runs in ComposeGateway for dev mode | Authority over store A + adapter store B fails loudly ("must be one projection"); ComposeGateway constructs the authority over the same store it hands the adapter, and the composed wiring passes the seam | PASS — `TestGatewayF10DevAuthoritySingleProjectionWiring` |
| SB-1 | Store-backed effect path (grant issued in the store) | store.IssueGrant on the protected store; device.command `media.play` over the lane | One wire send + `sent` ledger row; duplicate action id → recorded status no resend; RevokeGrant → UNAUTHORIZED zero wire; advanced registry generation → LEASE_LOST zero wire | PASS — `TestGatewayStoreBackedControlEffectPath` |
| SB-2 | Store-issued lease fences a lease-scoped renderer effect | store.IssueLease + lease-scoped grant; `scene.present` claim with/without the fenced lease | No lease fence → LEASE_LOST `lease-required`; matching fenced lease → sent once; after ReleaseLease → LEASE_LOST | PASS — `TestGatewayStoreBackedLeaseScopedRenderer` |
| SB-3 | Authority restart over the same journaled store | Close and reopen the protected store (replay); fresh StoreAuthority | Live grant still verifies; revoked grant stays refused; re-issuance on the reopened store verifies; unknown grants fail closed | PASS — `TestGatewayStoreBackedAuthorityRestart` |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`
(toolchain go1.25.13).

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=600s ./cmd/fabricd/... ./cmd/fabric-worker/...` | exit 0 — fabricd 46/46 PASS (45 + FNDW9 lease-bound), fabric-worker PASS (FNDW9 re-run) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/ ./cmd/fabric-worker/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestGatewayStoreBacked' ./cmd/fabricd/` | exit 0 — no races | `gateway-store-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -run 'TestGatewayStoreBacked' -v ./cmd/fabricd/` | exit 0 — 3/3 PASS | `gateway-store-verbose.log` |

`./...` was not run (adapters/halgw and registry are another agent's live
working tree mid-FNDW6/FNDW7).

## Files changed (this packet's ownership)

| File | Change |
|---|---|
| `cmd/fabricd/gateway.go` (new) | `GatewayConfig` (flag surface + `Enabled`/`Validate`), `ComposeGateway` (authority/ledger/roster install; store-backed refused), `DevAuthority` (halgw.GrantAuthority over an operator grants directory + the live registry projection), `WriteGrantFile`, `WriteObservationsFile`. |
| `cmd/fabricd/main.go` | `config.gateway GatewayConfig`; `-gateway-authority/-gateway-grants-dir/-gateway-ledger-dir/-gateway-ledger-identity/-gateway-enforcer/-gateway-roster-file/-gateway-registry-dir` flags; serve() installs/validates the composition at boot before anything else. |
| `cmd/fabricd/gateway_composition_e2e_test.go` (new) | F10 e2e + unit tests above. |
| `docs/evidence/phase5/composition/` (this dir) | README + logs. |

## Limitations

- **Authority is DEV; store-backed is refused.** There is no durable grant
  table anywhere in the tree (audit above), so the authority resolves operator
  grant documents from disk and reads generations from the real registry
  projection. Required store change: durable grant/revocation rows + a
  coordinator issuance API; required lease change for renderer verbs: a lease
  authority (F10 open) — until then scene/render/wallconfig/asset.put effects
  fail closed (asserted).
- **Adapter host is the worker binary.** fabricd composes and validates at
  boot; the adapter construction with these pieces is proven on a fabric
  worker in-process (real fabric.Open + halgw.Register over the lane). The
  one-line required change in `cmd/fabric-worker`'s halgw entry (pass the
  composed `halgw.Config` fields through) is on a read-only file for this
  packet and is recorded for the gateway packet owner.
- **Fake device & DEV feed.** Effects reach a fake halgw HTTP gateway that
  counts wire calls; the roster is a validated static observation file. No
  live device, no live registry, no live fleethub.
- **Single host / one process.** Coordinator, worker, adapter and gateway are
  in one process; multi-host issuance/distribution is Phase 10.

## FNDW8 repair section (findings-wave8-2026-09-05.md)

- **FNDW8-01 (fixed).** `GatewayConfig.Enabled()` now counts every gateway
  option (including `-gateway-ledger-identity` and `-gateway-enforcer`);
  `Validate()` is the single gate and refuses any option set without
  `-gateway-authority` (precise message naming the set options), dev without
  grants/ledger, and grants+identity without ledger — a stray
  `-gateway-grants-dir` can no longer fall through as "inert" into a raw
  `os.MkdirAll("")` boot error. Covered by the enumerated matrix in
  `TestGatewayF10ComposeValidateIsTheSingleGate` (12 refusal rows + 4 coherent
  pass rows), which asserts both `Validate` and `ComposeGateway` agree.
- **FNDW8-02 (fixed).** `DevAuthority` now implements
  `halgw.ProjectionBacked` (`RegistryStore()` returns the registry projection
  it reads generations from), and `ComposeGateway` runs
  `halgw.RequireSingleProjection` on its own wiring for dev mode — a future
  worker-adapter install that hands the adapter a different store fails at
  construction instead of producing spurious stale-generation refusals.
  Covered by `TestGatewayF10DevAuthoritySingleProjectionWiring` (mismatched
  stores fail loudly; matching stores construct; composed wiring passes the
  seam with one store).
- Re-verification logs (FNDW8): `fabricd-suite.log` (38/38), `fabricd-vet.log`,
  `gateway-race.log`, `gateway-verbose.log` (7/7).

## Wave-9 packet C — store-backed authority mode (gateway_store.go)

The store authority packet landed (store/authority.go: IssueGrant/
RevokeGrant/ResolveGrant, IssueLease/RenewLease/ReleaseLease/RevokeLease/
ResolveLease over schema rev 3 `grants`+`leases` journaled rows; store
read-only here). `-gateway-authority store-backed` is now a real mode:

- **`cmd/fabricd/gateway_store.go`** — `StoreAuthority` implements
  `halgw.GrantAuthority`: `Grant` maps `store.Grant` onto `halgw.ScopedGrant`
  (field-for-field; pins `IssuerKind: coordinator-key` and the frozen schema
  id, documented divergences); `RevocationEpoch` reads the durable row epoch;
  `ObservedGeneration` reads the shared registry projection and `Lease`
  resolves the store's own lease records (`ResolveLease`) — real fencing for
  lease-scoped renderer verbs. Implements `halgw.ProjectionBacked`, so
  `RequireSingleProjection` applies.
- **`cmd/fabricd/gateway.go`** — Validate no longer refuses store-backed:
  it requires `-gateway-ledger-dir` and rejects the dev-only
  `-gateway-grants-dir`; unknown modes still refused. `ComposeGateway` now
  takes the protected `*store.Store` handle (dev ignores it; store-backed
  requires it and a journal-backed projection — local stores fail closed at
  `NewStoreAuthority`). `serve()` validates before the bus opens and composes
  after the store opens. Zero-value config unchanged.
- **Tests (`gateway_store_e2e_test.go`, real protected store over the
  three-replica cluster + real worker + adapter + fake gateway):**
  - store-issued control grant → one wire send + `sent` ledger row; duplicate
    action id → recorded status, no resend; `RevokeGrant` (journaled epoch
    bump) → UNAUTHORIZED zero wire; advanced registry generation → LEASE_LOST
    zero wire;
  - store-issued lease + lease-scoped renderer grant: claim without the lease
    fence → LEASE_LOST `lease-required`; with the fenced lease (term/epoch) →
    `scene.present` sent once; after `ReleaseLease` → LEASE_LOST;
  - authority restart: same journal store reopened (replay) + fresh
    StoreAuthority enforces identically (live grant verifies, revoked grant
    stays refused, re-issuance works);
  - FNDW8-01/FNDW8-02 gates unchanged (config matrix + single projection).

## FNDW9 repair section (findings-wave9-2026-09-05.md)

- **FNDW9-01 (fixed).** `StoreAuthority` now implements `halgw.LeaseBound`:
  `LeaseEntity` resolves the lease row's object `entity_id` via the new
  minimal store read `store.Store.ResolveLeaseEntity` (additive helper added
  to the stable store/authority.go, which this repair required and which no
  concurrent agent was editing). With `var _ halgw.LeaseBound` in place,
  `halgw.VerifyEffect`'s cross-object lease refusal now runs against the real
  journaled leases of the store-backed authority — the FNDW8-03 fix is live
  exactly where it matters. Test
  `TestGatewayStoreBackedLeaseBoundCrossObject`: a lease-scoped renderer grant
  with its matching store lease sends; presenting a live lease for a different
  object (correct term/epoch) is refused LEASE_LOST `lease-object-mismatch`
  with zero wire calls.
- **FNDW9-02 (fixed).** fabricd `-gateway-authority` flag help now lists both
  modes ("dev (operator grant directory) or store-backed (journaled store
  grants/leases via the coordinator's protected store)"); fabric-worker's
  gateway help no longer references the nonexistent "wave-9c" — it states
  precisely that store-backed needs the coordinator's journaled store (which
  the worker cannot reach), points at `fabricd -gateway-authority
  store-backed`, and its validate test asserts the new wording.
- **FNDW9-03 (documented).** The `IssuerKind: "coordinator-key"` pinning on
  the store mapping is now documented in code as a structural assumption
  (issuance is coordinator-surface-only today because only the store issuance
  methods can write rows and workers cannot reach the store) with the required
  store change recorded: an `issuer_kind` column on `grants` (default
  `coordinator-key`, validated at issuance) mapped through, or issuance gated
  behind a coordinator-only caller proof.
- Re-verification logs: `fabricd-suite.log` (see commands), `fabricd-vet.log`,
  `fabric-worker-suite.log`, `fabric-worker-vet.log`, `leasebound-race.log`.
