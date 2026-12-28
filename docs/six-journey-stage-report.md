# Six-Journey Reliability Release — local integration stage

Operator approved 2026-09-04. Work is confined to source changes, mocks and
isolated test instances. No live fleet services, GPU backends, routes, leases,
camera recording or physical device state are changed by this stage.

## 1. Fabricd durability lifecycle

The journal path already existed at resume. `cmd/fabricd/main.go` now starts
leadership renewal immediately after acquisition, covering recovery, and cancels
recovery on authority loss. Startup error cleanup cancels dependent components
before waiting for them, stops renewal before releasing leadership, and releases
the lease on early failure as well as normal shutdown.

`cmd/fabricd/journal_lifecycle_test.go` exercises the actual serve path with three
temporary NATS servers: explicit local-ledger import, same-database restart,
fresh-database recovery, refusal of untracked existing state and wrong-journal
state. Additional tests cover pre-scheduler renewal/authority loss and early
startup cleanup with immediate leadership reacquisition. `store/journal.go`
checks journal identity before reporting an ahead-of-log position. Its read-only
preflight refuses untracked recovery before migrations can alter legacy tasks.
Protection marking, clearing initial defaults and recording the first authority
receipt are atomic; failed preflight cannot strand a local database as protected.
Replay re-verifies artifact references and refuses a missing initial term
barrier. `store/journal_safeguards_test.go` covers these cases and resuming an
interrupted artifact-verification replay on the same protected database.
It also verifies fresh-disk recovery of a completed child whose parent wake had
not yet been processed, including preservation of the parent's retry budget.
`store/journal_schema.go` and tests supply the shared canonical schema check:
an import with incompatible ALTER/index history is refused before migration or
journal append, rather than promising recovery onto a fresh schema it cannot
reproduce.

The dependency table is registered in `store/schema.sql`, `store/migrate.go`,
and `store/journal.go`. `store/export_checkpoint_test.go` verifies the earlier
tape cursor/retention integration, including recovery and regression rejection.

Validation: uncached race tests passed for store, fabricd, transitionlog,
bus/nats, resourcebroker and llama-swap. A combined-suite run subsequently
exposed an artifact-stream election timeout after the simulated peer failure.
The integration test now permits bounded retries of failed-closed recovery onto
the same database for transient deadline/not-ready errors only: journal and
object streams elect independently. Production verification is not weakened.

## 2. Dependencies and resource replacement

`store/dependencies.go` and tests persist semantic child bindings, reject digest
conflicts, fence suspension and wake only for terminal children. Scheduler wake
scans repair the completion-before-wake crash window. Continuation wake does not
consume a retry attempt. `sched/coordinator.go` and `sched/delegate_test.go`
resolve existing children before provider discovery and restrict suspension to
the explicitly checkpoint-capable `agent.run` handler; other handlers still wait.

`worker/worker.go` defers dependency parking until handler unwind, hook cleanup
and local resource release; parking failure propagates through `OnDone`.
`adapters/agentd/{agentd.go,completer.go}` distinguish dependency suspension from
human approval and preserve both agentd and worker suspension sentinels. Local
agentd prerequisites are in `facade/facade.go`, `internal/core/agent_loop.go` and
`internal/core/recovery.go`; they preserve a suspended run for continuation.

`adapters/agentd/{completer_test.go,dependency_test.go}` include a real `agent.run`
and delegated model child sharing a queue with `MaxRunning=1` and a worker with
`MaxConcurrency=1`. The parent yields, the child runs, and the parent resumes to
return the delegated result. This uncached test, the full scoped dependency
suite and targeted dependency race tests pass. Generic typed continuation,
complete cancellation cascading and scoped device-tool delegation remain beyond
this narrow checkpoint-capable path.

`resourcebroker/broker.go` and its tests now enforce an atomic shared-broker
observe/reconcile/grant path for required-reconcile devices. Direct fresh grants
cannot reuse an older resident set. Observation, eviction selection, per-model
unload, re-observation and grant share the host broker lifecycle lock. Missing
pinned models keep conservative reservations but are no longer called resident.

`adapters/llamaswap/llamaswap.go` and its tests use that path, reclaiming only
idle, observed, unleased and unpinned models before a cold grant. Unknown or
unsizeable running models fail closed. One normalized backend URL is bound as
the complete resident authority for each broker device: several adapters for
that backend are allowed, but different backends cannot overwrite each other's
device view. Multi-backend occupancy composition remains future work; generation
POST serialization itself remains adapter-local.

Scoped unit tests, race tests and vet pass for resourcebroker and llama-swap.
The per-model unload seam matches the [upstream llama-swap API](https://github.com/mostlygeek/llama-swap/blob/main/README.md);
compatibility with the installed fleet version remains a live-window check.

## 3. Gateway/camera and goal-first architecture review

`ipad-lab/host/halgw/halgw.py` and its self-check now require explicit action ID,
canonical request digest and expiry for effects. The persistent local ledger
uses sibling-file `flock`, atomic replacement, file/directory fsync and an
initialization marker. Missing-after-initialization, malformed or unreadable
state refuses effects; lack of process-lock support does not silently downgrade
safety. State is revalidated and an uncertain attempt is durably recorded before
dispatch; expiry is checked at the send boundary. Unsupported preconditions and
unreviewed methods are rejected.

`fabric/adapters/halgw/{halgw.go,lanes.go,halgw_test.go}` forwards these proofs and
receipts, validates endpoint/method doors and rejects connection-owning streams
on pooled RPC. Camera recording accepts explicit start/stop only. A backend ACK
is `result_received` with effect unknown, not proof that hardware acted; camera
timeouts likewise retain delivery/effect uncertainty.

Python self-check and compilation, scoped Go tests, and whitespace checks pass.
The final send-boundary regressions also cover expiry during persistence and a
crash window whose pre-send receipt must not falsely claim `not_sent`.
No physical device was used for any assertion.

**Retained policy:** fleethub remains the presentation owner. halgw does not
acquire or steal its leases. This preserves conflict prevention for the current
wall, without pretending presentation ownership also governs camera recording.

**Identity gap, not a completed migration:** the authoritative object registry
remains the intended identity source, but current halgw `RegistryManager` still
consumes `fleet.json` routing seeds. It is not the registry database. A stable
registry-to-door/address binding and withdrawal/rejoin integration remain a
deployment follow-up. `hal://cam/0` is currently a fixed control alias, not a
verified physical-camera identity. No competing identity authority was added.

**Changed prototype assumptions:** subscriptions cannot share pooled request/
reply connections; recording is a privacy-sensitive effect, not an ordinary
display command; unknown physical outcomes must remain unknown; arbitrary
preconditions cannot be accepted merely because they were included in a hash.
The security-review skill informed input whitelists, fail-closed action-state
handling and the distinction between request identity and authorization.

The [gateway/camera contract](gateway-camera-contract.md) specifies request
proofs, recording versus viewing, dispatch expiry versus recording duration,
local-ledger limits and the requirements for a future dedicated stream session.
It explicitly marks registry identity, authenticated authorization composition,
bounded recording sessions and stream implementation as uncompleted gates.

## 4. Scheduled live validation — not executed or authorized by this stage

The later operator-reviewed window would cover:

- Inspect independent NATS hosts/disks, synchronous persistence settings,
  protected bucket configuration and scoped coordinator/worker credentials.
- Quiesce the old coordinator, preserve its ledger/artifacts, explicitly import,
  then test coordinator host/disk loss and replay on a replacement host. Never
  restore an obsolete ledger after acknowledging newer journal writes.
- Exercise parent/child continuation and shared compute replacement against real
  backends, confirming freshness, pinning and occupancy after disconnects.
- Verify registry discovery and capability withdrawal/rejoin; preserve fleethub
  presentation ownership while testing conflict behavior and reconciliation.
- With separate explicit effect authorization, test camera identity at
  `hal://cam/0`, recording start/stop and stream lifecycle, unplug/rejoin,
  expiry/digest conflicts and uncertain receipts. Screen capture is a distinct
  operation. No recording is implied merely by attaching a camera.
- Exercise maintenance/drain during active work, checking retained results,
  resumable tasks and unknown physical effects rather than assuming success.

## Release limits

Isolated processes are not independent-host durability proof. Full journal
checkpoint compaction, chunked genesis, protected schema migration tooling,
adaptive placement acceptance and the complete six-journey live matrix remain
separate release gates. Passing this local stage does not declare the entire
release complete.

The standalone `GOWORK=off go build -mod=readonly -p 2 ./...` check currently
fails: Fabric pins agentd `9f73149de84f`, which lacks APIs supplied by the local
agentd workspace (including `Completer`, `ChatCompleter`, and `ErrSuspended`).
The local agentd tree is at `e251645` with additional uncommitted suspension
changes. No `replace` workaround or external publication was performed. A
reviewed/published agentd revision and matching Fabric pin are a release gate;
workspace test success does not clear it.

## Verification commands

Run from `fabric`, unless noted. All omit live-test tags.

```
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -p 2 -timeout=120s ./...
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=120s ./store ./cmd/fabricd ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s ./adapters/halgw
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s ./worker ./sched ./adapters/agentd -run 'Depend|Delegate|Suspend'
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=90s ./store -run JournalRecoversDependency
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go vet ./cmd/fabricd ./store ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap ./adapters/halgw ./worker ./sched ./adapters/agentd
```

From `ipad-lab`: `python3 host/halgw/test_halgw.py` and
`python3 -m py_compile host/halgw/halgw.py host/halgw/test_halgw.py`.
Whitespace validation: `git diff --check` in both repositories.

The standalone build command recorded above failed and is not represented as a
passing gate. Source changes remain uncommitted across the workspace; no
published dependency, deployment or verified release commit is implied.

Final results: the complete workspace suite passes after the recovery-test fix
(some packages reused Go's test cache). The isolated peer-loss recovery test
passes five uncached repetitions; the final bus/nats race rerun passes. The
uncached race runs listed above, scoped vet, Python self-check/compilation and
whitespace checks pass. The standalone build remains failed for the recorded
agentd dependency mismatch. This is a local-stage handoff for operator review,
not permission to start the scheduled live window.
