# Phase 5 — F10 composition install (gateway authority chain in the daemon)

Date: 2026-09-05. Repo `/home/omen/Documents/Project/fabric` @ `724e939`
(working tree; no commits by this packet). Scope: make the running binary's
gateway effect path real — compose a GrantAuthority, the durable send-ledger
directory and the registry roster into one install, wire it into fabricd's
serve path via `-gateway.*` flags, and prove the effect path end to end over
the fabric lane with a real adapter (adapters/halgw).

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
| F10-8 | Boot refuses unimplemented/incoherent modes | `store-backed`; unknown mode; dev without grants/ledger; roster without authority | Each fails closed at compose with the precise reason; zero-value config composes nothing | PASS — `TestGatewayF10ComposeRefusesUnimplementedOrIncoherent` |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`
(toolchain go1.25.13).

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=500s ./cmd/fabricd/...` | exit 0 — 37/37 PASS (31 pre-existing + 6 new F10 tests) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestGatewayF10' ./cmd/fabricd/` | exit 0 — no races | `gateway-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -run 'TestGatewayF10' -v ./cmd/fabricd/` | exit 0 — 6/6 PASS | `gateway-verbose.log` |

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
