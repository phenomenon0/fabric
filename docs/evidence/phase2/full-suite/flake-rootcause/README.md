# Root-cause: intermittent TempDir cleanup flake (TestCancelEndsAwait…)

Root package (`github.com/phenomenon0/fabric`) tests, seen across review
rounds only when the package ran in a combined `./...` run (green isolated).
Repo @ `e7b6fca`; fix scope = the root package's own test files only (the
helper + call sites); no git ops.

## Observed failure

```
--- FAIL: TestCancelEndsAwaitWithACodeAndStatusKeepsIt
    testing.go:1369: TempDir RemoveAll cleanup: unlinkat /tmp/TestCancel…/001: directory not empty
```
Same class previously hit other root Await/store tests
(`TestAwaitOnABlockedTaskSaysWhyInsteadOfWaiting`, phase-2 full-suite log) and
the sched harness under the same combined load.

## Root cause

`strace -f -e trace=file` of the test shows the mechanism precisely: multiple
threads keep executing store reads that **recreate the SQLite WAL sidecars
`fabric.db-wal` / `fabric.db-shm` with `O_RDWR|O_CREAT` while `os.RemoveAll` is
already walking the directory**:

```
openat(…, "…/001/fabric.db-wal", O_RDWR|O_CREAT…)  # reader still draining
openat(…, "…/001/fabric.db-shm", O_RDWR|O_CREAT…)  # after Fabric.Close returned
unlinkat(…, "…/TestCancel…", AT_REMOVEDIR) = -1 ENOTEMPTY
```

The store read pool does not wait for an in-use read connection when the pool
is closed (`database/sql` closes busy connections only when their query
returns). A store.Watch / Status reader that is mid-query when `Fabric.Close`
drains the store finishes its WAL access afterwards, and SQLite recreates the
`-wal`/`-shm` files in the already-open store directory. `t.TempDir`'s own
cleanup does a single eager `RemoveAll` with no retry, so when a sidecar lands
between its directory listing and the final `unlinkat`, the cleanup fails with
`ENOTEMPTY`. Under the CPU contention of a combined `./...` run the window
widens and the race surfaces; in isolation it almost never loses.

## Fix (root package test files only)

`testStorePath(t)` (external `fabric_test` package) and `internalStorePath(t)`
(package `fabric`) replace every `filepath.Join(t.TempDir(), "fabric.db")`
store path: each helper owns a private store directory (`os.MkdirTemp`) whose
cleanup retries `os.RemoveAll` on `ENOTEMPTY` for a short grace window (200 ×
5 ms) — long enough for the draining SQLite reader to finish and stop
recreating sidecars — before giving up. Cleanup ordering is unchanged: the
`Fabric.Close` cleanup still runs before the directory removal (LIFO), so the
only change is tolerating the milliseconds-long drain instead of failing the
whole test on it. All store call sites in root tests were converted; no
production file changed and no other package was touched.

## Commands and exit codes

All run from `/home/omen/Documents/Project/fabric`.

| Command | Runs | Result |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 ./ ./worker/ ./store/ ./transitionlog/` | 20 consecutive | all exit 0 (combo-run-*.exit/stdout) |
| `GOTOOLCHAIN=auto go test -race -count=3 -run 'TestCancelEndsAwaitWithACodeAndStatusKeepsIt\|TestAwaitOnABlockedTaskSaysWhyInsteadOfWaiting\|TestAwaitAfterDeadline\|TestStatusNamesTheBudget' ./` | 5 runs | all exit 0 (race-run-*.exit/stdout) |
| `GOTOOLCHAIN=auto go vet ./` | 1 | exit 0 |
| `GOTOOLCHAIN=auto go test -count=1 ./` (full root suite) | 1 | exit 0 (34.2 s) |

Results: 20/20 combined runs exit 0 with zero "directory not empty" or FAIL
lines (combo-run-01..20.*); 5/5 `-race` runs of the flaky Await tests exit 0
(race-run-01..05.*); a verbose `-race -count=3` confirmation run reports
6/6 PASS (race-verbose-6th.*) — the target tests genuinely execute under race
(`ok  github.com/phenomenon0/fabric` with per-test PASS lines).

Files changed (root test files only): new `teststore_test.go`; store path
call sites in approvals_test.go, await_dependency_park_test.go,
cancel_cascade_test.go, control_test.go, fabric_test.go,
fabric_internal_test.go, fndw4_blockkind_test.go, nodepin_test.go,
runjournal_test.go.
