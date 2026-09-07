# Phase 7 — production wiring of the evidence engine + arm journal at the binaries

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `70959ff` (no
git commits by this packet). Ownership: `cmd/fabricd/` + `cmd/fabric-worker/`
only (new `evidence.go` in each, flag/config/serve wiring, deterministic
tests, this directory). Read-only: `store/`, `sched/`, `resourcebroker/`,
`adapters/*` (the `sched/` drain-repair agent was mid-edit during capture;
final verification below was re-run after it settled). This packet is the
FNDW11-03/04 deferred integration ("production arm persistence needs the
future cmd wiring to set `Config.ArmJournal` …") plus the Phase-7 sched-feed
deferred flag wiring ("`-placement-evidence-activate` lives in cmd/fabricd …
wiring the flag + engine construction is the remaining integration step").

## What was wired

### fabricd (coordinator) — `cmd/fabricd/evidence.go` + `main.go`

New flags: `-evidence-store`, `-evidence-arm-journal`,
`-placement-evidence-activate`. Serve() validates (single config gate before
the bus opens, mirroring `GatewayConfig.Validate`), composes the engine after
the protected store opens, and passes it — plus the activate gate — into
`sched.Config.PlacementEvidence` / `PlacementEvidenceActivate`.

**One journal store (non-duplicating choice).** fabricd already opens the
cell's protected journal store; `evidence_events` is a base schema table and
`store.AppendEvidenceEvent` refuses journal-less projections
(`store.ErrEvidenceRequiresJournal`), so the engine rides the coordinator's
own store — never a second ledger. `-evidence-store`, when named, must equal
`-db` (validated); empty defaults to it. Any evidence option without `-journal`
fails closed with the reason.

**Arm journal.** `-evidence-arm-journal` defaults to a stable path beside the
store (`<db-dir>/placement-evidence.arm.jsonl`), set as
`evidence.Config.ArmJournal` — the FNDW11-04 persisted arm intent. Operator
arming through the boot flag goes through the same exported API the engine
owns: `sched`'s feed calls `evidence.Store.Activate` once per cycle, the engine
refuses until a comparison window records (`ErrNoComparisonWindow`), and on a
successful arm appends the `arm` marker BEFORE flipping active (a journal write
failure fails the arm). A restart over the same store + arm journal therefore
reports `ArmedBeforeRestart` and inactive until a fresh window re-arms.

No evidence flags = `ComposeEvidence` nil = `Config.PlacementEvidence` nil =
pre-Phase-7 placement byte-identical (the sched feed's documented nil
semantics).

### fabric-worker — `cmd/fabric-worker/evidence.go` + `main.go`

New flags (same names). The worker dials the coordinator's bus and owns no
journal-backed projection (Invariant II; its gateway composition is dev-only
by the same fact), so the honest shapes are:

- no flags → no engine → llamaswap's `Config.Evidence` stays nil (legacy);
- `-evidence-store` → refused precisely: durable evidence needs a
  journal-backed projection the worker cannot open; run it on the coordinator
  (fabricd);
- `-placement-evidence-activate` → refused precisely: the placement gate lives
  on the coordinator's scheduler;
- `-evidence-arm-journal` (optionally with the above absent) → in-memory
  engine composed and attached to the llamaswap provider-outcome recorder
  (the Phase-7 "required change #2"), with the arm journal configured for
  forward-compat marker persistence.

`-evidence-*` options additionally require `-adapters llamaswap` (the only
in-process consumer), mirroring the gateway require-`halgw` rule.

## Tests (deterministic; journal store over in-proc memory log; no NATS/worker)

| Test | Claim |
|---|---|
| `TestEvidenceWiringArmsAcrossCompositionRestart` (fabricd) | activate flag + journal store → engine present, arm-journaled, inactive; explain reachable (no_evidence); no arm before any comparison window; one window + a driven cycle arms (marker `{"op":"arm"}` persisted at the default path beside the store); restart over the same store + journal keeps `ArmedBeforeRestart=true`, inactive, with the note; a fresh window re-arms |
| `TestEvidenceWiringNoFlagsIsLegacyNilSafe` (fabricd) | no flags → `ComposeEvidence` nil; coordinator `PlacementEvidenceStatus` disabled, `PlacementExplain` unavailable (nil-safe legacy) |
| `TestEvidenceWiringValidateFailClosed` (fabricd) | evidence without `-journal` and a second `-evidence-store` are refused with precise reasons; disabled config validates anywhere |
| `TestWorkerEvidenceNoFlagsIsLegacy` / `TestWorkerEvidenceRefusalsFailClosed` / `TestWorkerEvidenceArmJournalComposesInMemory` (worker) | zero config → nil,nil; `-evidence-store` and activate refused naming why; arm-journal-only composes an in-memory engine with `ArmJournaled` |

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `go test -count=1 -timeout=600s ./cmd/fabricd/... ./cmd/fabric-worker/...` | exit 0 — fabricd 58/58 (55 pre-existing + 3 new), fabric-worker 13/13 (pre-existing + 3 new) | `wiring-suite.log` |
| `go vet ./cmd/fabricd/ ./cmd/fabric-worker/` | exit 0, no findings | `wiring-vet.log` |
| `go test -race -count=1 -run 'TestEvidenceWiring\|TestWorkerEvidence' ./cmd/fabricd/ ./cmd/fabric-worker/` | exit 0 — all 6 new tests PASS under the race detector | `wiring-race.log` |

`./sched` tests not run (concurrent owner); `go build ./sched/` was used only
to wait out the concurrent editor's mid-edit compile break, and the final runs
above were executed after it compiled clean.

## Deferred / limitations

- Worker durable evidence and worker-side activation are refused (documented
  above): both need a store/authority the worker does not own. The
  cross-process key unification (worker llama-swap-URL keys vs coordinator
  node keys) remains the documented sched-feed deferral.
- No HTTP/status row for the evidence engine was added: the operator surfaces
  are the coordinator methods (`PlacementEvidenceStatus`, `PlacementExplain`)
  the composition tests drive directly; a control-surface row is a separate
  surface change.
- Shadow-vs-baseline placement ordering itself is not re-tested here — it is
  proven at sched level; these tests assert the wiring reaches the engine.
