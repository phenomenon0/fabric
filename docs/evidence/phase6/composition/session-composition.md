# Phase 6 — session-manager composition routing (evidence)

Date: work-packet at repo `github.com/phenomenon0/fabric` HEAD `38cfe6b`. Owner
scope: `adapters/halgw/` (Config/session wiring), `cmd/fabricd/`,
`cmd/fabric-worker/` (gateway composition configs) + this evidence directory.
`store/`, `registry/`, `sched/` read-only (concurrent agents own
`sched/onnode.go` etc.; a transient sched edit was observed mid-packet and
cleared — re-verified at the end). No git ops.

## Wiring shape

- **halgw install surface** (`adapters/halgw/session.go`,
  `session_route.go`, `halgw.go`): `Config.Sessions *SessionManager` (nil =
  unchanged legacy behavior). The adapter handler routes a request to the
  session layer only when a session manager is installed AND the request
  declares a `session_op` — pooled device verbs and the normal lane/verb/
  mediation path are untouched. Session ops: `open` (spec carried as
  `session_spec` JSON), `frame`, `start_recording`, `watchdog_stop`,
  `finalize`, `consumer_failed`, `disconnect`, `status`. `watchdog_stop`
  passes the adapter's enforcing principal (`a.enforcer`) as the caller, so
  the stop identity comes from the composition/authority context, never a
  caller-declared field (FNDW10-03). Session denials map onto §4.2 vocabulary
  (`SessionDenial.fabricError`: schema → SCHEMA_MISMATCH, grant/watchdog/
  persist → UNAUTHORIZED, fence/state → LEASE_LOST). Construction validates
  single-projection discipline: a manager whose registry differs from the
  adapter's projection is refused.
- **Durable cleanup receipts**: `halgw.NewCleanupReceiptRecorder(dir)` persists
  receipts under `dir/receipts.json` with the send ledger's marker-before-body
  + atomic + dir-fsync discipline (receipt ids written once).
- **fabricd** (`cmd/fabricd/gateway.go`): `ComposeGateway` builds the
  SessionManager over the composed authority + registry projection + enforcer
  + ledger-dir recorder and returns it as `Gateway.Sessions`. **fabric-worker**
  (`cmd/fabric-worker/gateway.go`) mirrors this in `composeWorkerGateway`
  (`workerGateway.Sessions`), and the `halgw` adapter registration
  (`main.go`) installs `cfg.Sessions = o.gw.Sessions`. The fabricd composition
  e2e harness (`gateway_composition_e2e_test.go`) now also passes
  `Sessions: gw.Sessions` to the adapter.

## Tests

`cmd/fabricd/gateway_session_e2e_test.go` (real worker + composed adapter over
the fabric Command lane, fake camera gateway, fixture clock):

| Test | Asserts |
|---|---|
| `TestGatewaySessionOpenFrameWatchdogRoundTrip` | granted camera session: open + frame + start_recording + enforcer watchdog stop (non-enforcer `WatchdogStop` direct call refused) + finalize → closed; cleanup receipts durably recorded under the ledger dir; zero pooled wire calls for session ops |
| `TestGatewaySessionGrantSourceMismatchRefused` | a consume grant on mic-B refused at open for the node-x.cam session (UNAUTHORIZED, grant-source-mismatch); no pooled wire calls |
| `TestGatewaySessionEnforcerOwnedWatchdogEnforced` | a watchdog owned by a non-enforcer is refused at open |
| `TestGatewaySessionNilConfigIsLegacy` | no `Sessions` installed: legacy effect send still goes over the pooled lane; a `session_op` request hits the normal method gate (not routed) |

`cmd/fabric-worker/gateway_test.go`
`TestWorkerGatewayCompositionInstallsSessions`: worker composition installs a
SessionManager over the same registry projection + enforcer; a granted
session opens against the composed authority and its disconnect cleanup
receipt is durably recorded.

## Test commands and exit codes (recorded)

| Check | Command | Exit |
|---|---|---|
| Scoped suites | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -count=1 -timeout=500s ./adapters/halgw/... ./cmd/fabricd/... ./cmd/fabric-worker/...` | 0 (halgw 89 top-level; fabricd full suite incl. 4 new session tests; worker incl. 1 new) |
| Vet | `GOTOOLCHAIN=auto go vet ./adapters/halgw/ ./cmd/fabricd/ ./cmd/fabric-worker/` | 0 |
| Race (new tests) | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -race -count=1 -timeout=300s -run 'TestGatewaySession\|TestSS\|TestWorkerGatewayCompositionInstallsSessions' ./adapters/halgw/ ./cmd/fabricd/ ./cmd/fabric-worker/` | 0 (≈1 s each) |
| Format / whitespace | `gofmt -l adapters/halgw/ cmd/fabricd/ cmd/fabric-worker/`; `git diff --check` | clean |

Raw outputs: `session-composition-tests.stdout`, `session-composition-vet.stdout`,
`session-composition-race.stdout` in this directory.

## Files changed

- `adapters/halgw/session.go` (JSON tags, `SessionDenial.fabricError` code
  mapping, `SessionManager.Registry`), `session_route.go` (new: op routing +
  durable receipt recorder), `halgw.go` (Config.Sessions + adapter wiring +
  handler branch).
- `cmd/fabricd/gateway.go` (Gateway.Sessions + ComposeGateway install),
  `cmd/fabric-worker/gateway.go` (workerGateway.Sessions + compose),
  `cmd/fabric-worker/main.go` (adapter install),
  `cmd/fabricd/gateway_composition_e2e_test.go` (harness passes Sessions).
- Tests: `cmd/fabricd/gateway_session_e2e_test.go` (new),
  `cmd/fabric-worker/gateway_test.go` (added composition test).
- This evidence directory.

## Required changes elsewhere / limitations

- The worker `store-backed` authority mode remains refused (runs on the
  coordinator); session e2e here exercises the dev authority over the real
  worker+adapter path.
- Media frames are still simulated in-process; the dedicated data-plane
  transport and agentd's session tool-call carrier (session_spec producer)
  remain deployment/agentd items.
- The fabricd binary installs the composition at boot but runs no adapter
  itself (FNDW8-07); session effect routing becomes live where the halgw
  adapter runs (fabric-worker, or an embedded adapter in the e2e harness).
