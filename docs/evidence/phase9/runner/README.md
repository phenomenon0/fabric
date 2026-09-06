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

## Commands and exit codes

| Command | Result | Evidence |
|---|---|---|
| `python3 scripts/phase9_acceptance.py docs/evidence/phase9/runner seven-journey-fabricd-e2e . -- env GOTOOLCHAIN=auto go test -json -count=1 -timeout=600s ./cmd/fabricd/... -run 'Test(E2E\|GatewayF10\|GatewayStoreBacked\|Phase6\|Phase8Restart)'` | exit 0 | `seven-journey-fabricd-e2e.json/.stdout/.stderr/.manifest.json` |

The runner re-executes the same scenarios the Phase-8 and Phase-2..6 evidence
logs report individually; this is the reproducible single-pass form.
