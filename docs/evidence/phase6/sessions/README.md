# Phase 6 — camera/stream session manager at the gateway boundary (evidence)

Date: work-packet at repo `github.com/phenomenon0/fabric` HEAD `7e595d1`
(store-backed authority + grants/leases live upstream). Owner scope:
`adapters/halgw/` (new session files) + this evidence directory; `registry/`
read. `sched/`, `worker/`, root `fabric.go`/`types.go`, `proto/`,
`cmd/fabric-worker/`, `cmd/fabricd/`, `store/` read-only (concurrent owners).
No git ops; no live camera, no fleethub/halgw on hardware — every check runs
against fakes and deterministic scripted clocks.

## Session-layer shape

`adapters/halgw/session.go` adds the Phase-6 session layer at the adapter send
boundary (grand-plan §5 Phase 6; `docs/fixtures/phase1-freeze/stream-sessions.json`
as the executable semantics reference):

- **Fixture vocabulary types**: `SessionSpec` (source binding/entity/generation,
  capture lease, format, dedicated transport, bounded buffering, state,
  granted operations, requester, enforcer-owned `Watchdog`, start-only
  `CommandExpiryMS`, `Finalization` evidence), `SessionConsumer` (purpose
  view/infer/persist/broadcast, grants, storage binding, persist limits,
  execution host/compute reservation for on-node inference, `FailurePolicy`,
  `ImpliedRights`), `CleanupReceipt` (receipts.json cleanup vocabulary:
  stop_requested|stopped|released|quarantined|unknown).
- **Structural validation** (`ValidateSession`): pooled lane refused
  (`pooled-lane-stream`); command expiry as stop timer refused
  (`expiry-as-stop-timer`); bounded buffers (positive max_frames/max_bytes/
  max_age, declared overflow); consumer failure policy must release holds and
  claim no observation (`consumer-failure-unsafe`); inference never implies
  rights (`inference-implies-export`) and must run on the source host;
  stale current-vs-source generation (`stale-source-generation`); recording
  requires a storage binding (`persist-without-storage-binding`), bounded
  duration/retention/storage limits, the `persist` operation granted
  (`persist-without-grant`), and an enforcer-owned watchdog independent of the
  requester; a `stop_observed` finalization needs artifact evidence
  (`missing-finalized-artifact-evidence`).
- **SessionManager** keyed by session id, with a registry projection for
  source-generation rechecking at open and per send (`registry.Store.Verify`:
  a returned address never proves the same object), an optional
  `GrantAuthority`, and an optional durable receipt recorder (the send ledger
  in composition). State machine `prepared|opening|active|stopping|closed|
  disconnected|uncertain` plus a recording sub-state:
  - `Open` validates structurally, authorizes consumers (persist needs the
    persist grant), rechecks the registry source generation, and activates.
  - `Frame` rechecks generation per send (stale source invalidates the session
    and later frames are refused) and enforces the bounded buffer policy:
    `drop_oldest` evicts, `reject_consumer` returns backpressure.
  - `StartRecording` is a start-deadline: command expiry refuses a start past
    the window but never stops a running recording.
  - `WatchdogStop` accepts only the enforcer watchdog owner (independent of
    the requester) and moves to `stopping`.
  - `FinalizeRecording` needs finalized-artifact evidence (ref + digest)
    before the stop is observed and the session closes.
  - `ConsumerFailed` releases the consumer's hold (removed from the session)
    and records a `released` cleanup receipt with no observation claim.
  - `Disconnect` preserves the unknown physical outcome in the cleanup
    receipt (transport acks never observe).
- Enforcement rides the existing package surfaces (`GrantAuthority` incl.
  `LeaseBound`, `registry.Store.Verify`, ledger-recordable receipts); pooled
  `input.subscribe`/streams remain refused by the existing lane contract.

## Fixture → test mapping (18 session tests in `session_test.go`)

| Fixture id | Test | Assertion |
|---|---|---|
| ss-valid-mic-b-fanout | `TestSSValidMicBFanout` | exclusive capture fanned out to two non-persist consumers; no recording sub-state |
| ss-invalid-persist-without-storage-binding | `TestSSInvalidPersistWithoutStorageBinding` | `persist-without-storage-binding` |
| ss-valid-camera-view-no-record | `TestSSValidCameraViewNoRecord` | view opens; StartRecording refused (`persist-without-grant`) |
| ss-valid-camera-bounded-recording | `TestSSValidCameraBoundedRecording` | persist grant+storage+limits; start; enforcer watchdog stop; finalize → stop-observed receipt with artifact |
| ss-invalid-record-without-persist-grant | `TestSSInvalidRecordWithoutPersistGrant` | `persist-without-grant` |
| ss-invalid-command-expiry-as-stop-timer | `TestSSInvalidCommandExpiryAsStopTimer` | `expiry-as-stop-timer` |
| ss-valid-camera-dedicated-backpressure | `TestSSValidCameraDedicatedBackpressure` | reject_consumer backpressure on bounded buffer |
| ss-valid-camera-slow-consumer-bounded | `TestSSValidCameraSlowConsumerBounded` | drop_oldest keeps memory bounded; failure releases holds, no observation, `released` receipt |
| ss-invalid-consumer-failure-unsafe | `TestSSInvalidConsumerFailureUnsafe` | `consumer-failure-unsafe` |
| ss-invalid-stream-on-pooled-lane | `TestSSInvalidStreamOnPooledLane` | `pooled-lane-stream` |
| ss-invalid-source-generation-replaced | `TestSSInvalidSourceGenerationReplaced` | structural `stale-source-generation` + runtime registry invalidation refuses frames |
| ss-valid-inference-on-source-node | `TestSSValidInferenceOnSourceNode` | inference consumer on source host with compute reservation |
| ss-invalid-inference-implies-export | `TestSSInvalidInferenceImpliesExport` | `inference-implies-export` |
| ss-invalid-recording-no-finalized-evidence | `TestSSInvalidRecordingNoFinalizedEvidence` | `missing-finalized-artifact-evidence` |
| (runtime) expiry limits start only | `TestSSCommandExpiryLimitsStartOnly` | expiry never stops a running recording; a post-deadline start is refused |
| (runtime) stop evidence | `TestSSStopWithoutFinalizedEvidenceIsNotObserved` | finalize without ref/digest refused; stop not observed |
| (runtime) watchdog independence | `TestSSRecordingWatchdogIsIndependent` | requester-owned watchdog refused; non-owner stop refused |
| (runtime) unplug unknown | `TestSSUnplugCleanupPreservesUnknown` | disconnect → `unknown` cleanup receipt, recorded once |

## Test commands and exit codes

| Check | Command | Exit |
|---|---|---|
| Scoped suite | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -count=1 -timeout=180s ./adapters/halgw/...` | 0 (83 top-level tests; 18 new session) |
| Vet | `GOTOOLCHAIN=auto go vet ./adapters/halgw/` | 0 |
| Race (new tests incl.) | `GOTOOLCHAIN=auto GOTMPDIR=/home/omen/finalwave-tmp go test -race -count=1 -timeout=300s ./adapters/halgw/` | 0 (≈2.4 s) |
| Format | `gofmt -l adapters/halgw/` | clean |

Raw outputs: `session-tests.stdout`, `session-vet.stdout`, `session-race.stdout`
in this directory. `./registry/` also re-verified green alongside (exit 0).

## Files changed / added

- `adapters/halgw/session.go` (new), `adapters/halgw/session_test.go` (new).
- `docs/evidence/phase6/sessions/` (this directory). No other files touched.

## Required changes elsewhere

1. **Composition/adapter install**: a real session layer feeds the dedicated
   data plane, so `cmd/fabricd`/`fabric-worker` must hand `SessionManager` a
   registry projection (same store as the authority), a `GrantAuthority`, and
   the durable send-ledger recorder — and route camera *sessions* (not pooled
   verbs) to it (recorded required change; the on-wire verbs `open`/`record` on
   the cam door still map through the existing lanes for the legacy path).
2. **Stream transport**: the dedicated data-plane transport itself
   (endpoint/profile/credential) remains a deployment item; this wave models
   its state machine and buffers with fakes.
3. **Agentd tool factory**: session start/stop tool calls must carry the
   session carrier fields (source entity/generation, grants, watchdog) into the
   adapter.

## Limitations

- No live camera or transport: frames are simulated pushes; buffer policies
  are exercised deterministically in-process.
- Stop-observed claims and finalization evidence are asserted structurally and
  in the state machine; physical observation (F07 whitelist) remains a live
  window item.
- `SessionManager` is package-local state keyed by session id; cross-process
  session durability (beyond ledger-recorded cleanup receipts) is out of scope
  for this adapter-side wave.
