# Phase 8 — ops control surface at the binary (evidence)

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `38cfe6b`
(working tree; no git ops by this packet). Scope: the Phase-8 operations
surface over `fabricd`'s HTTP control surface — the drain-packet required
change ("fabricd HTTP should call fabric.OpsStatus/DrainNode when
coordinator-attached") rendered as three endpoints. Ownership: `cmd/fabricd/`
only (new `ops.go`, two route registrations in `http.go`, new
`ops_http_test.go`, this directory). Read-only: `sched/`, `store/`, root
`fabric.go`/`ops.go`, `adapters/*` (owned concurrently). `./sched` tests were
not run.

## What was implemented

`cmd/fabricd/ops.go` (new) + three registrations in `cmd/fabricd/http.go`
`routes()`, each a marshal of a coordinator method the attached Fabric already
owns — same shape as `/call`:

| Endpoint | Calls | Semantics |
|---|---|---|
| `GET /ops` | `fabric.OpsStatus` | Coordinator-truthful snapshot: drain ledger, fence list, stopped-writes, active on-node sessions, dependency waits, occupancy uncertainty. |
| `POST /ops/nodes/{node}/drain` | `fabric.DrainNode` | Idempotent drain request; node comes from the URL path, body unused. |
| `POST /ops/nodes/{node}/rejoin` | `fabric.RejoinNode` | Re-admit a drained node once a fresh (new-boot, non-draining) worker observation exists. |

Error surface (`opsErrStatus`): 409 Conflict for `sched.ErrDrainNeedsFreshObservation`
and `sched.ErrNodeNotDraining` (the request names a state that has moved on);
400 Bad Request when the Fabric has no coordinator bound (message names the
precise reason — the surface exists but this process cannot serve it); 500 for
anything else. No endpoint answers with invented rows.

Wiring: `serve()` already attaches the coordinator-backed Fabric
(`fabric.Attach` over the store/coordinator it built — fabric.Open would
CAS-claim its own lease) before `serveHTTP`, so the binary's ops endpoints
always ride a coordinator. The handlers additionally guard a Fabric with no
coordinator (`f.coord == nil`), which is what the refusal path pins.

## Deterministic harness (`ops_http_test.go`, new)

The fixture is the same shape `serve()` binds — `store.Open` + `sched.New`
+ `fabric.Attach` + `routes()` over an `httptest` server — with three
determinism levers:

- **Interval 0 coordinator**: no background cycles; every `drainStep` happens
  exactly when the test calls `co.CycleNow`, so draining → drained is a
  statement, never a poll.
- **Injected fake clock** shared by coordinator and Fabric, never advanced:
  nothing can expire a lease mid-test (`lease_until` is a minute ahead).
- **No worker process**: "work the node holds" is one real store row
  (Submit → Admit → LeaseAt), which is exactly what the coordinator's drain
  gate (`store.ReservedByNode`, keyed by durable `lease_node`) reads — the
  fence is truthful about a row, not about a process the test faked.

## Scenarios pinned

| Test / step | Claim |
|---|---|
| Fresh `GET /ops` | empty drain ledger, empty fence list before any drain |
| `POST /ops/nodes/ghost/rejoin` | 409; body names "not draining" (`ErrNodeNotDraining`) |
| `POST /ops/nodes/opsnode/drain` while the node holds a lease | 200; record phase `draining`, `Boots{b1}`, not rejoined; `FencedNodes=[opsnode]` in `GET /ops` |
| Second identical drain POST | 200 with the **byte-identical** body — idempotent over HTTP |
| Rejoin mid-drain | 409; body surfaces `ErrDrainNeedsFreshObservation` |
| Commit held work + one `CycleNow` | record phase `drained`, `DoneAt` set, still not rejoined; 0 sessions closed / 0 leases released (none were bound); node stays fenced |
| Rejoin without a fresh boot | 409; body surfaces the fresh-observation sentinel |
| Seed boot `b2` (new non-draining boot) + rejoin POST | 200; `Rejoined: true`; `GET /ops` fence list empty again |
| Every endpoint over a Fabric with no coordinator (`routes(nil, nil, …)`) | 400; body names the no-coordinator reason (`ops.go` guard) |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=600s ./cmd/fabricd/` | exit 0 — 49/49 PASS (47 pre-existing + 2 new) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -run 'TestOpsHTTP' -v ./cmd/fabricd/` | exit 0 — both new tests PASS under the race detector | `ops-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -run 'TestOpsHTTP' -v ./cmd/fabricd/` | exit 0 — deterministic non-race run | `ops-http.log` |

`./...` was not run (sched/, store/, adapters/ etc. owned concurrently; the
full-fleet drain e2e scenarios the phase8/e2e packet deferred were taken up by
the coordinator drain packet's own sched tests — this packet proves the HTTP
surface over the same coordinator seams).

## Deferred / limitations

- CLI flags for drain/rejoin were optional in the packet and were not added:
  the surface is the HTTP one.
- No live-worker drain over the wire in this packet: session teardown totals
  are asserted on the no-sessions path (0/0); a real worker draining with
  bounded on-node sessions is the coordinator drain packet's territory.
- Auth is untouched: the token gate (`authed`) wraps the whole surface, so
  the ops endpoints inherit it without per-route work.
