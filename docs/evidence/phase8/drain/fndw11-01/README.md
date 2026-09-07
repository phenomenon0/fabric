# FNDW11-01 repair — durable operator node drains

Wave-11 review MAJOR: operator-initiated drains (DrainNode over the ops HTTP
surface) were coordinator-memory only; a coordinator restart mid-drain
silently re-admitted the node (reconcileDrains re-derived only the
all-workers-draining case). drain.go's "restart does not silently re-admit"
claim was false for the operator path.

## Fix
- store schema rev 6: journaled `node_drains` table (node PK; state
  draining/drained/rejoined; since_ms/done_ms; boots_json; counters;
  updated_at_ms) + seams UpsertNodeDrain / NodeDrainRow / ListNodeDrains
  (journal-table discipline: rides journal/checkpoints/StateDigest; caller
  clock; local stores refuse ErrNodeDrainRequiresJournal; shape gate now
  names "missing revision-6 tables: node_drains").
- sched/drain.go: DrainNode persists the marker BEFORE fencing (a drain that
  cannot be made durable fails instead of silently vanishing); completion
  journals drained; a fresh-observation rejoin journals rejoined;
  worker-derived (rowless) entries are never persisted (the workers table is
  their durable half) and reconcileDrains no longer overwrites existing
  entries' boots/phase.
- coordinator cycle: restoreDrains() runs BEFORE placement each cycle —
  a restarted coordinator re-fences an operator-drained node before the
  first placement could re-admit it.
- cmd/fabricd ops_http_test fixture upgraded to a journal-backed store
  (operator drains now refuse journal-less projections by design).

## Tests
- sched: TestDrainOperatorMarkerPersistsAcrossRestart (drain -> restart ->
  fence stands with healthy workers -> drainStep without fresh obs keeps
  fence -> fresh boot rejoins + rejoined marker -> third restart does not
  re-fence); TestDrainOperatorMarkerRequiresJournal.
- store: TestNodeDrainWriteReadUpsert, TestNodeDrainValidationRefusals,
  TestNodeDrainRequiresJournal, TestNodeDrainRowsSurviveCheckpointRecovery
  (StateDigest-equal replay).

## Verification (commands + exit codes)
- go test ./store/... exit 0; ./sched/... exit 0 (drain + onnode + FNDW10
  + seams all green)
- go test ./... (full workspace, -p 2) exit 0
- go vet ./... exit 0
- go test -race -run 'TestDrain|TestNodeDrain' ./sched/ ./store/ exit 0
- gofmt clean
