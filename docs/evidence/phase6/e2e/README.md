# Phase 6 — camera e2e in the running composition (current surface)

Date: 2026-09-05. Repo `/home/omen/Documents/Project/fabric` @ `7e595d1`
(working tree; no commits by this packet). Scope: drive Phase-6
(grand-plan §5 Phase 6: sensor/on-node inference/output) camera scenarios over
the F10 composition that exists today — real protected store + store-backed
GrantAuthority (cmd/fabricd/gateway_store.go), the halgw adapter's
VerifyEffect/ledger/mediation checked seam, registry generation gating, and a
fake camera transport.

**Layer status:** the concurrent session layer (stream sessions, recording
watchdog, disconnect cleanup receipts) is NOT yet in the tree when this packet
ran. Every behavior that belongs to that layer is asserted only as far as the
current surface can prove it and is explicitly listed as deferred. The
composition under test is real: three-replica NATS cluster + journaled store,
store-issued grants/leases, real fabric worker, real halgw adapter, fake
camera HTTP gateway counting wire calls.

## Scenarios

| # | Phase-6 wording | Proven on the current surface | Deferred to the session layer |
|---|---|---|---|
| P6-1 | Camera "session open" with a store-issued grant incl. view op → view ok | A store grant covering control/consume lets the camera `look` (view) verb reach the wire once, with a `sent` ledger row | Session open/handshake object, stream subscription lifetime |
| P6-2 | Record without persist grant → UNAUTHORIZED | `record` under a control-only grant → UNAUTHORIZED, zero wire calls | — |
| P6-3 | Record with persist grant + duration/storage bounds → bounded recording, watchdog stop at the bound, finalized-artifact receipt | `record` under a persist grant sends exactly once with the duration/storage/session bounds present in the request the fake records; ledger row `sent` | Enforcer watchdog that stops at the bound; finalized-artifact receipt after stop |
| P6-4 | Command expiry limits start only | An expired action is never newly started (UNAUTHORIZED expiry denial, zero wire); an already-sent recording's ledger row stays `sent` when the same id repeats past its expiry — never re-dispatched, never stopped by requester expiry | Active-recording stop-if-requester-expires semantics (the watchdog owns a live recording) |
| P6-5 | Camera disconnect mid-session → truthful cleanup/uncertain receipt | Camera accepts the record then drops the connection: outcome INTERRUPTED_NON_IDEMPOTENT, ledger row `uncertain` (truthful); a later duplicate with a healthy transport answers the recorded uncertain status and never resends — ledger consistent | Cleanup receipts / session teardown beyond the ledger row |
| P6-6 | Source generation advanced → LEASE_LOST, session invalidated | Camera observed at a newer generation than the grant pins → LEASE_LOST with zero wire calls; the grant/route being unchanged does not resurrect the incarnation | Session invalidation object lifecycle |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`
(toolchain go1.25.13).

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=600s ./cmd/fabricd/...` | exit 0 — 45/45 PASS (41 pre-existing + 4 Phase-6) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |
| `GOTOOLCHAIN=auto go test -race -count=1 -timeout=300s -run 'TestPhase6' ./cmd/fabricd/` | exit 0 — no races | `phase6-race.log` |
| `GOTOOLCHAIN=auto go test -count=1 -timeout=300s -run 'TestPhase6' -v ./cmd/fabricd/` | exit 0 — 4/4 PASS | `phase6-verbose.log` |

`./...` was not run (adapters/halgw, store/, registry/, sched/, worker/, root
owned by concurrent agents; the tree was transiently mid-edit during this
packet — verification re-ran after it compiled clean).

## Files (this packet's ownership)

| File | Change |
|---|---|
| `cmd/fabricd/gateway_phase6_e2e_test.go` (new) | P6-1..P6-6 e2e over the store-backed composition + fake camera transport with fault injection. |
| `docs/evidence/phase6/e2e/` (this dir) | README + logs. |

No production code was changed (adapters/halgw, store/, registry/, sched/,
worker/, root read-only; cmd/fabricd's composition already exposed the seams
these tests drive).

## Limitations

- Single host / one process; camera is an HTTP fake; wire-send and ledger
  behavior are real (the adapter's actual POSTs).
- The session-layer guarantees (watchdog stop, finalized artifacts, session
  teardown receipts, live-recording expiry semantics, session invalidation
  objects) land when the concurrent halgw session layer merges; this evidence
  records the current-surface proof and names each deferred behavior in the
  table above.
