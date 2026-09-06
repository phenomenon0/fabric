# Phase 6 — on-node session binding at the coordinator (journey-7A seed)

Wave-10 packet at repo `github.com/phenomenon0/fabric` HEAD `7e595d1`
(store-backed authority + grants/leases live upstream). Owner scope:
`sched/` (new on-node files + the Start gate) + root `fabric.go`/`types.go`
(new seams/files only — none were needed this wave) + this evidence
directory. Read-only: `adapters/halgw/`, `registry/`, `store/` (store
authority API usable but not editable), `cmd/fabric-worker/`, `cmd/fabricd/`,
`proto/`. No git ops; camera feeds are fakes — every check runs against a
journal-backed in-process store and a deterministic scripted clock.

Semantics sources: `docs/phase1-freeze/node-job-manifest-v1.md` +
`compound-lease-v1.md` + `scoped-grants-v1.md`; fixtures
`ss-valid-inference-on-source-node` / `ss-invalid-inference-implies-export`
in `stream-sessions.json`; grand-plan §5 Phase 6 "Amended scope"; errata E4;
the existing required-node hard pin in `sched/place.go` (previous packet).

## Binding shape (what a coordinator-level on-node session is)

`sched/onnode.go` (new file; coordinator half only — the adapter/gateway
half lives in the read-only `adapters/halgw/` packet of Phase 6):

- **Manifest** `OnNodeManifest`: session id, job id, source node/entity/
  generation, expiry, ops, implied rights, and the I/O binding set. Each
  binding `OnNodeBinding` names a `Role` (`capture|consumer|compute`), the
  bound resource (`EntityID`, `CapabilityID`), its fenced `LeaseID`, and
  whether the binding is `Required`. Complete binding set before start:
  partial activation never happens.
- **Fenced leases per bound resource**: `BindOnNodeSession` validates the
  manifest, then durably issues one lease per required binding through the
  store authority (`IssueLease`; a pre-existing held lease is re-verified,
  not doubled) and verifies each is actually held (`ResolveLease`). It then
  journals the manifest onto the job's run journal (`ONNODE.MANIFEST` via
  `AppendRunEvent`; the job must already hold its task lease) and registers
  the session with the coordinator's Start gate.
- **Start gate** (`sched/coordinator.go` `onStart`, edited): when the task
  has a bound session, Start re-verifies every required binding's lease is
  still held immediately before `store.Start`. Any missing/revoked/expired
  binding refuses the Start (`ErrOnNodeIncomplete`), the job stays leased and
  never runs, and the refusal is journaled `ONNODE.REJECTED`. A successful
  Start proceeds exactly as before for unbound tasks.
- **Inference never implies export**: a consume-scoped inference binding that
  also claims `raw_export`/`persist`/`broadcast` — as an op or as an implied
  right — is refused (`ErrInferenceImpliesExport`, fixture reason
  `inference-implies-export`). Those are separate graph edges/grants, never
  implied by consuming a feed.
- **Source-generation re-verification per phase**: `PhaseVerify(now,
  session, currentGeneration)` compares the live source generation against
  the manifest; a change invalidates the session (`ErrOnNodeStaleGeneration`),
  and expiry is checked the same way.
- **Teardown** `TeardownOnNodeSession`: releases every held binding lease
  exactly once via the store authority (already-released/revoked leases are
  skipped — the store's terminal lease state machine refuses double release),
  journals `ONNODE.TEARDOWN`, and forgets the session. Journal replay
  reconstructs the released (terminal) lease rows.

## Tests (deterministic; `sched/onnode_test.go`, internal package)

| Test | Fixture / claim | What it pins |
|---|---|---|
| `TestOnNodeValidSourceSessionActivates` | `ss-valid-inference-on-source-node` | bind issues both required leases and they are held; `ONNODE.MANIFEST` journaled; Start gate passes and the job runs; `PhaseVerify` accepts the manifest generation and refuses an advanced one (and an unknown session); teardown releases exactly 2, journals `ONNODE.TEARDOWN`, second teardown refuses (exactly-once) |
| `TestOnNodeIncompleteSetNeverActivates` | partial activation never happens | consumer's fenced lease revoked between bind and Start → Start refuses `ErrOnNodeIncomplete`; job stays `leased`, never `running`; `ONNODE.REJECTED` journaled; teardown releases only the still-held capture lease (1), not the revoked one |
| `TestOnNodeInferenceNeverImpliesExport` | `ss-invalid-inference-implies-export` | consume-only manifest validates; `ImpliedRights` containing each of `raw_export`/`persist`/`broadcast` refuses at validate and at bind; `Ops` claiming `raw_export` refuses; no lease is acquired for the refused session |
| `TestOnNodeManifestShapeRefusals` | manifest frozen invariants (CT05/CT25 family) | empty session id / expiry, required binding missing a lease, duplicate binding id, capture entity off the source node, unknown role → `ErrOnNodeIncomplete` |
| `TestOnNodeGenerationChangeInvalidatesSession` | source generation changes invalidate the session | `PhaseVerify` at an advanced generation → `ErrOnNodeStaleGeneration`; teardown of the stale session still releases both holds |
| `TestOnNodeTeardownIsExactlyOnceAndJournalReplaysRelease` | teardown releases every hold; released leases are terminal and durable | teardown releases 2; second `ReleaseLease` → `ErrLeaseState`; re-bind of the same manifest after teardown refuses (`ErrOnNodeIncomplete` — terminal leases are never revived); a fresh DB imported from the same journal replays both leases as released and reconstructs the `ONNODE.MANIFEST`/`TEARDOWN` rows |

Fixture note: the fixtures' consumer also carries `granted_operations` /
grant references. Grant issuance for bound consumers is store-authority
wiring that the tests deliberately leave empty (grants are issued by the
grant seam, then referenced by binding leases through `GrantIDs`); the lease
fence itself is exercised end to end.

## Verification (recorded in `onnode-*.exit` / `onnode-*.stdout`)
- `GOTOOLCHAIN=auto go test -count=1 ./sched/... ./worker/... .` → exit 0
  (all three packages `ok`).
- `GOTOOLCHAIN=auto go vet ./sched/ ./worker/ .` → exit 0.
- `GOTOOLCHAIN=auto go test -count=1 -race -run 'TestOnNode' ./sched/` →
  exit 0. gofmt clean on `sched/`, `worker/`, root `fabric.go`/`types.go`.

## Required changes elsewhere
- `store/` is read-only this wave; the on-node manifest rows live in the
  existing open `type` column of `task_events` (`ONNODE.MANIFEST` /
  `TEARDOWN` / `REJECTED`), so no store schema change is needed. A future
  structured store manifest (per-phase registry `Verify` on the real camera
  registry, lease-authority wiring for renderer verbs, F10 OPEN
  re-validation) remains open; this seed supplies the coordinator gate and
  the durable session shape it must fit.
- No proto, root `fabric.go`/`types.go`, or worker change was required this
  wave: the seam is entirely coordinator + journal + store authority.

## Limitations
- The on-node binding module is the coordinator-level seed: it gates Start
  and owns session teardown/phase-verify, but does not yet drive the camera
  registry (fake `mock-g1` generations) or the gateway send path
  (`adapters/halgw/`, another owner). Live feeds stay fakes.
- Session lookup is coordinator-memory (`onNodeSessions`), rebuilt from the
  journal on restart only for lease rows today; a crash between bind and
  start replays terminal leases but not the in-memory session registry — the
  documented future store-manifest row closes that gap.

---
