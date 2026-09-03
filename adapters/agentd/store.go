package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
)

// LedgerStore is a facade.RunStore whose durable home is the run task's
// task_events ledger (NORTHSTAR.md single truth, fabric BLUEPRINT §17 row 5).
// It is bound to one attempt: the task id and the append lane come from the
// attempt the handler is running under, and the fence lives in the fabric —
// appends are refused by the coordinator unless this worker still holds the
// task's lease at its current epoch.
//
// What this store deliberately is not: a second durable truth. Status, leases
// and recovery are the task row's (the loop's own lease calls answer "yes, we
// hold the task lease"), and the run's semantic events are the only rows this
// store writes. Snapshots are advisory (replay from the ledger is monotone in
// seq), so SaveSnapshot is a no-op and LoadLatestSnapshot says "none" — the
// C7 fast path restores them as ObjectRefs.
type LedgerStore struct {
	taskID string
	// append journals one event through the fence (fabric.JournalRunEvent
	// bound to this attempt's ctx).
	append func(eventType, payload, dedupeKey string) error
}

// NewLedgerStore binds a ledger-backed run store to the attempt ctx carries.
// taskID is fabric.CallID(ctx); the append lane is fabric.JournalRunEvent,
// which reads the epoch and worker id from the same ctx, so the store can only
// ever journal to its own task under its own lease.
func NewLedgerStore(ctx context.Context, taskID string) *LedgerStore {
	return &LedgerStore{
		taskID: taskID,
		append: func(typ, payload, key string) error {
			return fabric.JournalRunEvent(ctx, typ, payload, key)
		},
	}
}

// Append journals one run event. The payload is marshalled exactly as agentd
// marshals it (JSON of the typed payload), and the event's DedupeKey rides the
// journal's dedupe column — agentd's per-run keys (llm:<step>,
// tool:<step>:<id>, approval:<requestID>) — so a re-delivered append after a
// node change dedupes instead of doubling the journal.
//
// ponytail: agentd's own redaction runs inside its SQLite store's Append; the
// ledger path does not redact yet. Same exposure surface as agentd's SSE tail
// had before M3 — add redaction at this write path when the run's tool outputs
// can carry secrets (fabric BLUEPRINT §21, phase 5).
func (s *LedgerStore) Append(event *facade.RunEvent) error {
	payloadJSON, err := json.Marshal(event.Payload)
	if err != nil {
		return fmt.Errorf("marshal run event payload: %w", err)
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	return s.append(string(event.Type), string(payloadJSON), event.DedupeKey)
}

// TryAcquireLease answers "do we hold this run's lease?" — and the answer is
// yes, because the run's lease IS the task's lease, which this worker holds
// for the whole attempt (fabric's fence guarantees single-worker-per-run).
func (s *LedgerStore) TryAcquireLease(ctx context.Context, runID facade.RunID, owner string, duration time.Duration) (bool, error) {
	return true, nil
}

// ExtendLease and ReleaseLease are the same truth: the fabric worker renews
// the task lease itself, on its own clock; there is nothing for the loop to
// extend or release.
func (s *LedgerStore) ExtendLease(ctx context.Context, runID facade.RunID, owner string, duration time.Duration) error {
	return nil
}
func (s *LedgerStore) ReleaseLease(ctx context.Context, runID facade.RunID, owner string) error {
	return nil
}

// FindRecoverableRuns is the reaper's job in fabric mode, not agentd's: a run
// whose task lease expired is re-placed and resumed by the coordinator.
func (s *LedgerStore) FindRecoverableRuns(ctx context.Context) ([]facade.RunID, error) {
	return nil, nil
}

// SaveSnapshot is advisory under the single-truth decision; replay from the
// ledger covers [afterSeq+1..], so a dropped snapshot loses nothing.
func (s *LedgerStore) SaveSnapshot(ctx context.Context, runID facade.RunID, seq uint64, schemaVersion int, codec string, blob []byte) error {
	return nil
}

// LoadLatestSnapshot says "none": recovery replays from the ledger. The C7
// fast path restores snapshots as ObjectRefs.
func (s *LedgerStore) LoadLatestSnapshot(ctx context.Context, runID facade.RunID) (seq uint64, schemaVersion int, codec string, blob []byte, err error) {
	return 0, 0, "", nil, nil
}

// The reads and status writes below answer the loop's replay questions from
// the ledger. They are not wired until C4/C5 add the read lane (the journal
// lives on the coordinator; in-process tests inject a reader); until then they
// fail loudly rather than pretend, so a resume path that needs them cannot
// silently run against an empty view.
func (s *LedgerStore) unreadable(op string) error {
	return fmt.Errorf("agentd.LedgerStore: %s not wired until phase-5 C4/C5 (read lane over the coordinator)", op)
}

func (s *LedgerStore) Query(runID facade.RunID, fromSeq uint64, limit int) ([]*facade.RunEvent, error) {
	return nil, s.unreadable("Query")
}
func (s *LedgerStore) QueryByType(runID facade.RunID, eventType facade.RunEventType) ([]*facade.RunEvent, error) {
	return nil, s.unreadable("QueryByType")
}
func (s *LedgerStore) QueryByCorrelation(correlation facade.MsgID) ([]*facade.RunEvent, error) {
	return nil, s.unreadable("QueryByCorrelation")
}
func (s *LedgerStore) GetLastSeqNum(runID facade.RunID) (uint64, error) {
	return 0, s.unreadable("GetLastSeqNum")
}
func (s *LedgerStore) GetEventByDedupeKey(ctx context.Context, runID facade.RunID, dedupeKey string) (*facade.RunEvent, error) {
	return nil, s.unreadable("GetEventByDedupeKey")
}
func (s *LedgerStore) GetRunStatus(runID facade.RunID) (string, error) {
	return "", s.unreadable("GetRunStatus")
}
func (s *LedgerStore) ListRuns(status string, limit int) ([]facade.RunID, error) {
	return nil, s.unreadable("ListRuns")
}
func (s *LedgerStore) TailChannel(ctx context.Context, runID facade.RunID, fromSeq uint64, pollInterval time.Duration) <-chan *facade.RunEvent {
	ch := make(chan *facade.RunEvent)
	close(ch)
	return ch
}
func (s *LedgerStore) GetRunInfo(ctx context.Context, runID facade.RunID) (*facade.RunInfo, error) {
	return nil, s.unreadable("GetRunInfo")
}
func (s *LedgerStore) UpdateRunProgress(ctx context.Context, runID facade.RunID, step int, status *facade.RunStatus, waitingReason, lastError *string) error {
	return s.unreadable("UpdateRunProgress")
}
func (s *LedgerStore) SetRunStatus(ctx context.Context, runID facade.RunID, status facade.RunStatus, waitingReason, lastError string) error {
	return s.unreadable("SetRunStatus")
}
func (s *LedgerStore) Close() error { return nil }
