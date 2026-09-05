# Phase 0 baseline test report

Recorded 2026-09-04 for the local six-journey stage. This is an isolated
source/test check: no live tags, fleet endpoints, leases, routes, cameras,
physical devices, or recording were used. The `ipad-lab` live probe was not
run because it would violate that boundary.

## Reproduction environment

The Fabric checkout was tested at the revision and worktree state recorded in
`/tmp/fabric-phase0-baseline-tDv0CH/environment.txt` (snapshot 20:11:00
local time). The checkout was dirty before this report. A concurrent agent
created the untracked `contractdraft/` package after that snapshot (files first
appeared at about 20:13:44), so it is intentionally absent from this baseline
suite's package events; its later dedicated checks are a separate result. The
complete command outputs, stderr, exit codes, and hashes are in
`/tmp/fabric-phase0-baseline-tDv0CH/`.

A preserved copy is checked into [evidence/phase01/baseline](evidence/phase01/baseline/)
so the evidence does not depend on temporary-directory retention.

All Go commands used `GOTOOLCHAIN=auto`,
`GOCACHE=/tmp/fabric-review-gocache`, and `-p 2`. Go test invocations also used
`-count=1`, so test-result caching was bypassed. Go build artifacts could still
use the named build cache; the cache path and `GOWORK` value are captured in
`environment.txt`. This report does not claim a clean-checkout or standalone
build result; that gate remains the agentd-pin workstream.

Environment caveat: the initial shell snapshot prints its default `go version`
(1.25.5) and an unset shell GOWORK variable, not the effective auto-selected
test toolchain/workspace. Commands explicitly use GOTOOLCHAIN=auto; effective
Go environment is recorded separately in `evidence/phase01/staging/effective-go-env.*`.

## Checks and results

Every command below exited 0. JSON logs are newline-delimited Go test event
streams. Counts distinguish package events from test events and split test
events into top-level and slash-delimited subtests.

| Check | Command (run from stated repository) | Package pass/skip | Top-level pass/fail/skip | Subtest pass/fail/skip | Exit |
|---|---|---:|---:|---:|---:|
| Full Fabric suite | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -count=1 -p 2 -timeout=120s -json ./...` (`fabric`) | 27 / 8 | 536 / 0 / 0 | 186 / 0 / 0 | 0 |
| Core scoped race | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=120s -json ./store ./cmd/fabricd ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap` (`fabric`) | 6 / 0 | 161 / 0 / 0 | 27 / 0 / 0 | 0 |
| Gateway race | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s -json ./adapters/halgw` (`fabric`) | 1 / 0 | 21 / 0 / 0 | 0 / 0 / 0 | 0 |
| Dependency race | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s -json ./worker ./sched ./adapters/agentd -run 'Depend\|Delegate\|Suspend'` (`fabric`) | 3 / 0 | 5 / 0 / 0 | 0 / 0 / 0 | 0 |
| Journal dependency race | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s -json ./store -run JournalRecoversDependency` (`fabric`) | 1 / 0 | 1 / 0 / 0 | 0 / 0 / 0 | 0 |
| Scoped vet | `GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go vet ./cmd/fabricd ./store ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap ./adapters/halgw ./worker ./sched ./adapters/agentd` (`fabric`) | clean stdout/stderr | — | — | 0 |
| Gateway self-check | `python3 host/halgw/test_halgw.py` (`ipad-lab`) | — | — | — | 0 |
| Python compilation | `python3 -m py_compile host/halgw/halgw.py host/halgw/test_halgw.py` (`ipad-lab`) | — | — | — | 0 |
| Fabric whitespace | `git diff --check` (`fabric`) | — | — | — | 0 |
| ipad-lab whitespace | `git diff --check` (`ipad-lab`) | — | — | — | 0 |

The full-suite package skips were `adapters/probe`, `examples/dayone`,
`internal/apierror`, `internal/capcontract`, `internal/journal`,
`internal/protocol`, `internal/telemetry`, and `proto/fabric/v0`; these had no
test events. There were no failing test or subtest events, and no deterministic
failure was retried. The self-check printed `halgw self-check OK`.

## Evidence map

* `fabric-go-test-all.json`, `fabric-race-*.json`: complete JSON event streams.
* `fabric-*.exit`: exact process exit status for each Go command.
* `fabric-vet.stdout`, `fabric-vet.stderr`, and `ipad-*.stdout/stderr`: command
  output streams.
* `environment.txt`: timestamps, revisions, dirty-file snapshots, Go/Python
  versions, `GOWORK`, and cache setting.
* `SHA256SUMS`: hashes for the captured evidence files.
