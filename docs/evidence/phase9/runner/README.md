# Phase 9 — acceptance-runner seed

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `7bf8cca`
(working tree; no commits by this packet). Scope: one reproducible acceptance
runner for the seven-journey executable scenarios that exist today as
cmd/fabricd e2e tests, on recorded revisions, with a journey/CT coverage
manifest that states what each scenario executes and what stays pending.

## Runner shape

`scripts/phase9_acceptance.py` mirrors the `phase01_check.py` evidence
discipline:

- CLI: `phase9_acceptance.py <evidence-dir> <label> <cwd> [--] CMD...`
  (refuses to overwrite existing evidence; captures stdout/stderr with exit
  code, duration and sha256s; counts per-test pass/fail/skip from
  `go test -json` events; writes `<label>.json`, `<label>.stdout`,
  `<label>.stderr`).
- Additionally emits `<label>.manifest.json`: a journey map (J1–J7) from the
  grand-plan section-1 titles to the scenario tests that executed (matched by
  test-name prefix) with their executed obligations, and the pending gaps
  (which package/owner proves the rest today).

The single acceptance pass selects every current fabricd journey e2e family:

```
go test -json -count=1 -timeout=600s ./cmd/fabricd/... \
  -run 'Test(E2E|GatewayF10|GatewayStoreBacked|Phase6|Phase8Restart)'
```

## Journey / CT coverage manifest (from the recorded run)

| Journey | Scenarios executed in this pass | Executed obligations (subset) | Pending today |
|---|---|---|---|
| J1 durable agent survives restart | recovery S1, fault windows, fresh replay + checkpoint, MIG-1..3 | acknowledged work intact across restart; crash windows reconcile by command identity; fresh-projection + checkpoint recovery; cross-worker migration exactly once | agentd continuation + live multi-host recovery |
| J2 shared compute | — | — | sched placement/score suites (concurrent owner) |
| J3 physical intent vs observation | GatewayF10, GatewayStoreBacked, Phase6 | fail-closed no-grant; granted send + durable ledger; duplicate returns recorded status; revocation/stale-generation refusals; uncertain transport outcome; lease-scoped fences incl. cross-object | real-device delivery/observation split (live window) |
| J4 device disappears/rejoins | Phase6 disconnect + generation advance, StoreBacked restart, Phase8 restart | truthful uncertain ledger, no re-dispatch; generation advance → LEASE_LOST; fresh advert required to rejoin | live rejoin observation |
| J5 evidence placement | — | — | sched score/evidence suites (concurrent owner) |
| J6 maintenance during active work | Phase8 restart components | coordinator restart forward recovery; worker restart; truthful status | coordinator drain (concurrent drain packet) |
| J7 job on a node | lease-scoped renderer + camera view/record | store-lease fenced renderer send; camera authority | journey-7A on-node inference (session/on-node layer tests) |

Full per-test evidence lists and obligation tags: `seven-journey-fabricd-e2e.manifest.json`.

## Matrix completion — 2026-09-07, HEAD `e7b6fca` (J2/J5 now executable)

The table above is the recorded seed pass @ `7bf8cca`, in which journeys J2 and
J5 had no executable scenario and were the only rows flagged in the manifest's
`ct_obligations_pending`. The completion packet (evidence:
`docs/evidence/phase9/matrix-completion/`) extends `scripts/phase9_acceptance.py`
with deterministic, pure-stdlib, in-process MODEL scenarios for exactly those
two journeys (`ModelJ2SharedCompute*`, `ModelJ5AdaptivePlacement*`), so the
full runner now reports every journey J1..J7 executed on one pass:

| Journey | Scenarios executed in the completion pass | Executed obligations | Remaining pending (live window only) |
|---|---|---|---|
| J2 shared compute | 6 model scenarios: cross-node bindings resolve; per-node lease scope fails closed; no oversubscription/unsafe eviction; drain compute node keeps I/O alive; drain I/O node keeps compute alive; offline rejoin needs a fresh observation | cross-node lease resolution; per-node/entity/capability scope; partial-acquisition unwind; no oversubscription/eviction; drain/offline refusal both directions; fresh-observation rejoin | live multi-node compute sharing over real backends (contended unload/probe, hardware rejoin) |
| J5 evidence placement | 8 model scenarios: shadow exposed but never applied; activation requires a comparison window; activation applies ProposedOrder for the fed key; sparse floor keeps baseline; stale/contradictory/no-evidence neutral; mixed/indistinguishable sets keep baseline; ±10 bound + immediate disable | baseline until a comparison window; no activation without a window; proposed-order application (1:1 re-map); guardrail floors; unfed fallback; bounded ±10 adjustment | live coordinator/broker feeds over real placements; cross-process provider-key joins |

Full-run manifest delta (3 identical passes, exit 0 each): 38 scenarios run
(24 fabricd e2e + 14 model), every journey matched,
`ct_obligations_pending` = `[]`, `ct_obligations_executed` 18 → 30. Commands,
exit codes and determinism reruns are recorded in
`docs/evidence/phase9/matrix-completion/README.md`.

## Commands and exit codes

| Command | Result | Evidence |
|---|---|---|
| `python3 scripts/phase9_acceptance.py docs/evidence/phase9/runner seven-journey-fabricd-e2e . -- env GOTOOLCHAIN=auto go test -json -count=1 -timeout=600s ./cmd/fabricd/... -run 'Test(E2E\|GatewayF10\|GatewayStoreBacked\|Phase6\|Phase8Restart)'` | exit 0 | `seven-journey-fabricd-e2e.json/.stdout/.stderr/.manifest.json` |

The runner re-executes the same scenarios the Phase-8 and Phase-2..6 evidence
logs report individually; this is the reproducible single-pass form.
