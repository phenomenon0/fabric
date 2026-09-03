package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/store"
)

// runEventEnvelope is what a run event becomes in task_events.payload_json.
// task_events has columns for the run id, seq, ts, type and dedupe key but
// not for agentd's correlation/conversation/agent_id/metadata — those ride the
// opaque payload so the ledger can reconstruct the event faithfully on read.
type runEventEnvelope struct {
	Correlation  uint64          `json:"correlation,omitempty"`
	Conversation uint64          `json:"conversation,omitempty"`
	AgentID      uint32          `json:"agent_id,omitempty"`
	Metadata     map[string]any  `json:"metadata,omitempty"`
	Payload      json.RawMessage `json:"payload"`
}

// LedgerStore is a facade.RunStore whose durable home is the run task's
// task_events ledger (NORTHSTAR.md single truth, fabric BLUEPRINT §17 row 5).
// It is bound to one attempt: the task id and the append lane come from the
// attempt the handler is running under, and the fence lives in the fabric —
// appends are refused by the coordinator unless this worker still holds the
// task's lease at its current epoch.
//
// What this store deliberately is not: a second durable truth. The run's own
// status (agentd's vocabulary: needs_review, awaiting_approval, ...) lives in
// its journal as status events; the task row's state is the fabric's
// coordination state, not a second copy of the run's. Leases answer "yes, we
// hold the task lease" because the task lease IS the run lease. Snapshots are
// advisory (replay from the ledger is monotone in seq), so SaveSnapshot is a
// no-op and LoadLatestSnapshot says "none" — the C7 fast path restores them
// as ObjectRefs.
//
// Reads are served by an injected reader: in-process, a second pool over the
// coordinator's ledger file; the bus read lane (any node answering any run)
// is C5. Without a reader the read methods fail loudly rather than pretend,
// so a resume path that needs them cannot silently run against an empty view.
type LedgerStore struct {
	taskID string
	// append journals one event through the fence (fabric.JournalRunEvent
	// bound to this attempt's ctx).
	append func(eventType, payload, dedupeKey string) error
	// read decodes the task's agentd-vocab journal rows after seq.
	read func(afterSeq uint64) ([]*facade.RunEvent, error)
	// readInfo reads the run's projection for resume.
	readInfo func() (*facade.RunInfo, error)
	// progress reports that the run advanced (fabric.ReportProgress bound to
	// this attempt's ctx). Nil outside a fabric attempt, where there is no
	// lease for a progress report to be fenced on.
	progress func(fraction float32, note string)
}

// NewLedgerStore binds a ledger-backed run store to the attempt ctx carries.
// taskID is fabric.CallID(ctx); the append lane is fabric.JournalRunEvent,
// which reads the epoch and worker id from the same ctx, so the store can only
// ever journal to its own task under its own lease. Reads are not available
// until a reader is injected (NewLedgerStoreWithReader).
func NewLedgerStore(ctx context.Context, taskID string) *LedgerStore {
	ls := &LedgerStore{
		taskID: taskID,
		append: func(typ, payload, key string) error {
			return fabric.JournalRunEvent(ctx, typ, payload, key)
		},
		progress: func(fraction float32, note string) {
			fabric.ReportProgress(ctx, fraction, note)
		},
	}
	// Reads go over the bus to the coordinator (the read lane, live now): a
	// resume on any node replays what the previous attempt wrote. One round
	// trip fetches the events and the task row's coordination state together.
	readAll := func(afterSeq uint64) ([]*facade.RunEvent, string, string, error) {
		eventsJSON, taskState, blockReason, err := fabric.ReadRunJournal(ctx, taskID, afterSeq)
		if err != nil {
			return nil, "", "", err
		}
		evs, err := decodeRunEventRows(eventsJSON)
		if err != nil {
			return nil, "", "", err
		}
		return evs, taskState, blockReason, nil
	}
	ls.read = func(afterSeq uint64) ([]*facade.RunEvent, error) {
		evs, _, _, err := readAll(afterSeq)
		return evs, err
	}
	ls.readInfo = func() (*facade.RunInfo, error) {
		evs, taskState, blockReason, err := readAll(0)
		if err != nil {
			return nil, err
		}
		return deriveRunInfo(evs, taskState, blockReason), nil
	}
	return ls
}

// Append journals one run event. The event's correlation/conversation/agent
// id/metadata ride the opaque payload envelope (task_events has no columns
// for them); the payload itself is marshalled exactly as agentd marshals it,
// and the event's DedupeKey rides the journal's dedupe column — agentd's
// per-run keys (llm:<step>, tool:<step>:<id>, approval:<requestID>) — so a
// re-delivered append after a node change dedupes instead of doubling the
// journal.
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
	env := runEventEnvelope{
		Correlation:  uint64(event.Correlation),
		Conversation: uint64(event.Conversation),
		AgentID:      uint32(event.AgentID),
		Metadata:     event.Metadata,
		Payload:      payloadJSON,
	}
	wire, err := store.CanonJSON(env)
	if err != nil {
		return fmt.Errorf("marshal run event envelope: %w", err)
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	return s.append(string(event.Type), string(wire), event.DedupeKey)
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

// Query returns the run's journal rows (agentd vocabulary only) after seq,
// decoded back into events. Fabric lifecycle rows (SUBMITTED, ASSIGNED, ...)
// share the task's seq stream but are not agentd events; they are filtered
// out here, which is what leaves seq gaps agentd treats as monotone.
func (s *LedgerStore) Query(runID facade.RunID, fromSeq uint64, limit int) ([]*facade.RunEvent, error) {
	if s.read == nil {
		return nil, s.unreadable("Query")
	}
	return s.read(fromSeq)
}

func (s *LedgerStore) QueryByType(runID facade.RunID, eventType facade.RunEventType) ([]*facade.RunEvent, error) {
	evs, err := s.Query(runID, 0, 0)
	if err != nil {
		return nil, err
	}
	out := make([]*facade.RunEvent, 0, len(evs))
	for _, e := range evs {
		if e.Type == eventType {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *LedgerStore) QueryByCorrelation(correlation facade.MsgID) ([]*facade.RunEvent, error) {
	return nil, s.unreadable("QueryByCorrelation")
}

func (s *LedgerStore) GetLastSeqNum(runID facade.RunID) (uint64, error) {
	evs, err := s.Query(runID, 0, 0)
	if err != nil {
		return 0, err
	}
	if len(evs) == 0 {
		return 0, nil
	}
	return evs[len(evs)-1].SeqNum, nil
}

func (s *LedgerStore) GetEventByDedupeKey(ctx context.Context, runID facade.RunID, dedupeKey string) (*facade.RunEvent, error) {
	evs, err := s.Query(runID, 0, 0)
	if err != nil {
		return nil, err
	}
	for _, e := range evs {
		if e.DedupeKey == dedupeKey {
			return e, nil
		}
	}
	return nil, nil
}

func (s *LedgerStore) GetRunStatus(runID facade.RunID) (string, error) {
	info, err := s.GetRunInfo(context.Background(), runID)
	if err != nil {
		return "", err
	}
	return string(info.Status), nil
}

// ListRuns returns whole run rows, not ids: agentd's own store reads them off
// its `runs` table, which in fabric mode does not exist — the run's truth is
// the task's event ledger and there is no cross-task index over it. Every
// caller of this is a read lane (§17 row 5's C5), so it stays unreadable here
// rather than being faked from a single attempt's journal.
func (s *LedgerStore) ListRuns(status string, limit int) ([]*facade.RunInfo, error) {
	return nil, s.unreadable("ListRuns")
}

func (s *LedgerStore) TailChannel(ctx context.Context, runID facade.RunID, fromSeq uint64, pollInterval time.Duration) <-chan *facade.RunEvent {
	ch := make(chan *facade.RunEvent)
	close(ch)
	return ch
}

// GetRunInfo reads the run's projection: the latest status the run journaled
// itself, the task row's coordination state, and the last journal seq.
func (s *LedgerStore) GetRunInfo(ctx context.Context, runID facade.RunID) (*facade.RunInfo, error) {
	if s.readInfo == nil {
		return nil, s.unreadable("GetRunInfo")
	}
	return s.readInfo()
}

// UpdateRunProgress is agentd's per-step tick, and it is this adapter's answer
// to a question fabric could not previously ask: is this run advancing, or is
// the worker merely alive? The agent loop calls it once per step, before the
// step runs — so silence here for longer than a step's worth of time is the
// definition of a wedged run, and it is what a worker's StallTimeout reads.
//
// Nothing durable is written here on purpose. The step counter is derivable by
// replay from the journal rows Append already writes (the single-truth
// decision, BLUEPRINT §21), so persisting it would be the second durable truth
// the house rule forbids. What this adds is the *liveness* statement, which
// replay cannot reconstruct because it is about now.
//
// It returns nil rather than an error: agentd ignores this call's result at its
// one call site, and a run must not fail because its commentary did not land.
func (s *LedgerStore) UpdateRunProgress(ctx context.Context, runID facade.RunID, step int, status *facade.RunStatus, waitingReason, lastError *string) error {
	if s.progress == nil {
		return nil // Not running under a fabric attempt: no lease, nothing to report against.
	}
	// No fraction: an agent loop does not know how many steps it will take, and
	// inventing a denominator would put a number in the journal that means
	// nothing. The note carries what is actually known.
	note := fmt.Sprintf("step %d", step)
	if status != nil {
		note += " " + string(*status)
	}
	if waitingReason != nil && *waitingReason != "" {
		note += " waiting:" + *waitingReason
	}
	if lastError != nil && *lastError != "" {
		note += " err:" + *lastError
	}
	s.progress(0, note)
	return nil
}

// SetRunStatus journals the run's own status as a RUN_STATUS event. In fabric
// mode the run's status is part of its journal (single truth), and the task
// row's state is the coordination state the coordinator owns. A needs_review
// parking therefore lands in the journal here; mapping it onto the task's
// blocked state (the human's view, §14) is the C4 approval lane.
func (s *LedgerStore) SetRunStatus(ctx context.Context, runID facade.RunID, status facade.RunStatus, waitingReason, lastError string) error {
	meta := map[string]any{"status": string(status), "waiting_reason": waitingReason}
	if lastError != "" {
		meta["last_error"] = lastError
	}
	env := runEventEnvelope{Metadata: meta}
	wire, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return s.append("RUN_STATUS", string(wire), "")
}

func (s *LedgerStore) Close() error { return nil }

func (s *LedgerStore) unreadable(op string) error {
	return fmt.Errorf("agentd.LedgerStore: %s needs the read lane (in-process reader or C5 bus reads)", op)
}
