package agentd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// RunRead is paged at the wire; these are the adapter's per-page boundaries.
// A complete recovery may span any number of monotone pages: a fixed total-row
// ceiling makes a healthy long-running task permanently unrecoverable.
const (
	maxJournalQueryLimit        = 1024
	maxJournalResponseBytes     = 4 << 20
	maxJournalEventPayloadBytes = store.MaxEventPayloadBytes
	journalWirePageLimit        = 256
)

var ErrJournalLimit = errors.New("agentd: journal exceeds bounded replay limit")

var errJournalScanComplete = errors.New("agentd: journal scan complete")

// NewLedgerStoreWithReader is NewLedgerStore plus an in-process reader over
// the coordinator's ledger file (a second store pool) instead of the bus read
// lane. It exists for tests that construct the store outside a running
// attempt; the bus reader is the production path.
func NewLedgerStoreWithReader(ctx context.Context, taskID string, s *store.Store) *LedgerStore {
	ls := NewLedgerStore(ctx, taskID)
	ls.read = func(afterSeq uint64, limit int) ([]*facade.RunEvent, error) {
		evs, err := readRunEventsFromPool(s, taskID, afterSeq, limit)
		if err != nil {
			return nil, err
		}
		return evs, nil
	}
	ls.readInfo = func() (*facade.RunInfo, error) {
		info := newRunInfo()
		started := false
		if err := scanRunEventsFromPool(s, taskID, 0, 0, func(event *facade.RunEvent) error {
			applyRunInfoEvent(info, &started, event)
			return nil
		}); err != nil {
			return nil, err
		}
		t, err := s.Get(taskID)
		if err != nil {
			return nil, err
		}
		finishRunInfo(info, started, t.BlockReason)
		return info, nil
	}
	ls.refreshIndex = func(afterSeq uint64, visit func(journalRow) error) (uint64, error) {
		return scanJournalRowsFromPool(s, taskID, afterSeq, func(rows []journalRow) error {
			for _, row := range rows {
				if err := visit(row); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return ls
}

// fabricLifecycle is the set of task_events types that are the fabric's own
// lifecycle rows. Everything else in a run task's journal is agentd vocabulary.
// MANIFEST is in the set too: the D.2 workspace manifest is fabric vocabulary
// (written by this adapter through the same fenced lane), not an agentd run
// event, so the run-event readers skip it exactly like a SUBMITTED row — it
// shows up only in the raw journal reads the workspace gate makes.
var fabricLifecycle = map[string]bool{
	"SUBMITTED": true, "ADMITTED": true, "ASSIGNED": true, "STARTED": true,
	"PROGRESS": true, "RENEWED": true, "COMPLETED": true, "FAILED": true,
	"BLOCKED": true, "RESUMED": true, "CANCELLED": true, "LEASE_EXPIRED": true,
	"HELD": true, "UNAUTHORIZED": true, ManifestType: true,
}

// journalRow is one row of the coordinator's RunReadReply JSON array.
type journalRow struct {
	Seq     uint64 `json:"seq"`
	TSMs    int64  `json:"ts_ms"`
	Type    string `json:"type"`
	Payload string `json:"payload"`
	Key     string `json:"key"`
}

// decodeRunEventRows parses the coordinator's JSON rows and decodes the
// agentd-vocab ones into run events, filtering out the fabric's own lifecycle
// rows (which is what leaves the seq gaps agentd treats as monotone).
func decodeRunEventRows(eventsJSON string) ([]*facade.RunEvent, error) {
	rows, err := decodeJournalRows(eventsJSON)
	if err != nil {
		return nil, err
	}
	return decodeRunJournalRows(rows)
}

func decodeRunJournalRows(rows []journalRow) ([]*facade.RunEvent, error) {
	out := make([]*facade.RunEvent, 0, len(rows))
	for _, r := range rows {
		if fabricLifecycle[r.Type] {
			continue
		}
		ev, err := decodeRunEvent(r.Type, r.Payload, r.Key, r.Seq, time.UnixMilli(r.TSMs))
		if err != nil {
			return nil, fmt.Errorf("decode %s at seq %d: %w", r.Type, r.Seq, err)
		}
		out = append(out, ev)
	}
	return out, nil
}

// readJournalRows pages directly over the worker's bounded RunRead helper. A
// positive limit returns one bounded logical query; zero drains every page.
func readJournalRows(ctx context.Context, taskID string, afterSeq uint64, limit int) ([]journalRow, string, string, error) {
	limit = journalQueryLimit(limit)
	capacity := limit
	if capacity == 0 || capacity > journalWirePageLimit {
		capacity = journalWirePageLimit
	}
	rows := make([]journalRow, 0, capacity)
	taskState, blockReason, _, err := scanJournalRows(ctx, taskID, afterSeq, limit, func(page []journalRow) error {
		rows = append(rows, page...)
		return nil
	})
	return rows, taskState, blockReason, err
}

// scanJournalRows drains bounded pages without imposing a total-row ceiling.
// visit sees at most journalWirePageLimit rows at a time, which lets manifest
// and status projections scan arbitrarily old runs in constant adapter memory.
func scanJournalRows(ctx context.Context, taskID string, afterSeq uint64, limit int, visit func([]journalRow) error) (string, string, uint64, error) {
	return scanJournalRowsWith(ctx, taskID, afterSeq, limit, worker.ReadRunJournalPage, visit)
}

type journalPageReader func(context.Context, string, uint64, uint32) (*worker.RunJournalPage, error)

func scanJournalRowsWith(ctx context.Context, taskID string, afterSeq uint64, limit int, readPage journalPageReader, visit func([]journalRow) error) (string, string, uint64, error) {
	limit = journalQueryLimit(limit)
	cursor := afterSeq
	var taskState, blockReason string
	seen := 0
	for {
		if limit > 0 && seen >= limit {
			return taskState, blockReason, cursor, nil
		}
		request := journalWirePageLimit
		if limit > 0 && limit-seen < request {
			request = limit - seen
		}
		if request <= 0 {
			return taskState, blockReason, cursor, nil
		}
		if request > journalWirePageLimit {
			request = journalWirePageLimit
		}
		page, err := readPage(ctx, taskID, cursor, uint32(request))
		if err != nil {
			return "", "", cursor, err
		}
		if len(page.EventsJSON) > maxJournalResponseBytes {
			return "", "", cursor, fmt.Errorf("%w: page is %d bytes (max %d)", ErrJournalLimit, len(page.EventsJSON), maxJournalResponseBytes)
		}
		pageRows, err := decodeJournalRows(page.EventsJSON)
		if err != nil {
			return "", "", cursor, err
		}
		if len(pageRows) > request {
			return "", "", cursor, fmt.Errorf("%w: coordinator returned %d rows for requested limit %d", ErrJournalLimit, len(pageRows), request)
		}
		last := cursor
		for _, row := range pageRows {
			if row.Seq <= last {
				return "", "", cursor, fmt.Errorf("%w: non-monotonic row seq %d after %d", ErrJournalLimit, row.Seq, last)
			}
			last = row.Seq
		}
		if err := visit(pageRows); err != nil {
			return taskState, blockReason, cursor, err
		}
		seen += len(pageRows)
		taskState, blockReason = page.TaskState, page.BlockReason
		if !page.HasMore {
			return taskState, blockReason, last, nil
		}
		if len(pageRows) == 0 || page.NextSeq != last || page.NextSeq <= cursor {
			return "", "", cursor, fmt.Errorf("%w: invalid continuation %d after %d with %d rows", ErrJournalLimit, page.NextSeq, cursor, len(pageRows))
		}
		cursor = page.NextSeq
	}
}

func decodeJournalRows(eventsJSON string) ([]journalRow, error) {
	if eventsJSON == "" {
		return nil, nil
	}
	if len(eventsJSON) > maxJournalResponseBytes {
		return nil, fmt.Errorf("%w: reply is %d bytes (max %d)", ErrJournalLimit, len(eventsJSON), maxJournalResponseBytes)
	}
	var rows []journalRow
	if err := json.Unmarshal([]byte(eventsJSON), &rows); err != nil {
		return nil, fmt.Errorf("decode journal rows: %w", err)
	}
	if len(rows) > maxJournalQueryLimit {
		return nil, fmt.Errorf("%w: page has %d rows (max %d)", ErrJournalLimit, len(rows), maxJournalQueryLimit)
	}
	for _, row := range rows {
		if len(row.Payload) > maxJournalEventPayloadBytes {
			return nil, fmt.Errorf("%w: seq %d payload is %d bytes (max %d)", ErrJournalLimit, row.Seq, len(row.Payload), maxJournalEventPayloadBytes)
		}
	}
	return rows, nil
}

func scanRunEvents(ctx context.Context, taskID string, afterSeq uint64, limit int, visit func(*facade.RunEvent) error) (string, string, error) {
	produced := 0
	taskState, blockReason, _, err := scanJournalRows(ctx, taskID, afterSeq, 0, func(rows []journalRow) error {
		for _, row := range rows {
			if fabricLifecycle[row.Type] {
				continue
			}
			if limit > 0 && produced >= limit {
				return errJournalScanComplete
			}
			event, err := decodeRunEvent(row.Type, row.Payload, row.Key, row.Seq, time.UnixMilli(row.TSMs))
			if err != nil {
				return fmt.Errorf("decode %s at seq %d: %w", row.Type, row.Seq, err)
			}
			if err := visit(event); err != nil {
				return err
			}
			produced++
			if limit > 0 && produced >= limit {
				return errJournalScanComplete
			}
		}
		return nil
	})
	if errors.Is(err, errJournalScanComplete) {
		err = nil
	}
	return taskState, blockReason, err
}

// readRunEventsFromPool reads the ledger through a second store pool (tests).
func readRunEventsFromPool(s *store.Store, taskID string, afterSeq uint64, limit int) ([]*facade.RunEvent, error) {
	limit = journalQueryLimit(limit)
	capacity := limit
	if capacity == 0 || capacity > journalWirePageLimit {
		capacity = journalWirePageLimit
	}
	out := make([]*facade.RunEvent, 0, capacity)
	err := scanRunEventsFromPool(s, taskID, afterSeq, limit, func(event *facade.RunEvent) error {
		out = append(out, event)
		return nil
	})
	return out, err
}

func scanRunEventsFromPool(s *store.Store, taskID string, afterSeq uint64, limit int, visit func(*facade.RunEvent) error) error {
	limit = journalQueryLimit(limit)
	produced := 0
	_, err := scanJournalRowsFromPool(s, taskID, afterSeq, func(rows []journalRow) error {
		for _, row := range rows {
			if fabricLifecycle[row.Type] {
				continue
			}
			if limit > 0 && produced >= limit {
				return errJournalScanComplete
			}
			event, err := decodeRunEvent(row.Type, row.Payload, row.Key, row.Seq, time.UnixMilli(row.TSMs))
			if err != nil {
				return fmt.Errorf("decode %s at seq %d: %w", row.Type, row.Seq, err)
			}
			if err := visit(event); err != nil {
				return err
			}
			produced++
			if limit > 0 && produced >= limit {
				return errJournalScanComplete
			}
		}
		return nil
	})
	if errors.Is(err, errJournalScanComplete) {
		return nil
	}
	return err
}

func scanJournalRowsFromPool(s *store.Store, taskID string, afterSeq uint64, visit func([]journalRow) error) (uint64, error) {
	cursor := afterSeq
	for {
		page, err := s.EventsPage(taskID, cursor, journalWirePageLimit, maxJournalResponseBytes)
		if err != nil {
			return cursor, fmt.Errorf("ledger read: %w", err)
		}
		rows := make([]journalRow, 0, len(page.Events))
		last := cursor
		for _, event := range page.Events {
			if event.Seq <= last {
				return cursor, fmt.Errorf("%w: non-monotonic row seq %d after %d", ErrJournalLimit, event.Seq, last)
			}
			if len(event.Payload) > maxJournalEventPayloadBytes {
				return cursor, fmt.Errorf("%w: seq %d payload is %d bytes (max %d)", ErrJournalLimit, event.Seq, len(event.Payload), maxJournalEventPayloadBytes)
			}
			last = event.Seq
			rows = append(rows, journalRow{Seq: event.Seq, TSMs: event.At.UnixMilli(), Type: event.Type, Payload: event.Payload, Key: event.DedupeKey})
		}
		if err := visit(rows); err != nil {
			return cursor, err
		}
		if !page.More {
			return last, nil
		}
		if len(rows) == 0 || page.NextSeq != last || page.NextSeq <= cursor {
			return cursor, fmt.Errorf("%w: invalid local continuation %d after %d", ErrJournalLimit, page.NextSeq, cursor)
		}
		cursor = page.NextSeq
	}
}

func journalQueryLimit(limit int) int {
	if limit <= 0 {
		// RunStore defines zero as "all". The transport still reads bounded
		// pages; only the interface-required result slice spans the full query.
		return 0
	}
	if limit > maxJournalQueryLimit {
		return maxJournalQueryLimit
	}
	return limit
}

// decodeRunEvent rebuilds a run event from a ledger row: the envelope carries
// correlation/conversation/agent/metadata, the payload is agentd's typed JSON.
func decodeRunEvent(typ, payload, dedupeKey string, seq uint64, at time.Time) (*facade.RunEvent, error) {
	if err := validateDedupeKey(dedupeKey); err != nil {
		return nil, err
	}
	var env runEventEnvelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		return nil, fmt.Errorf("envelope: %w", err)
	}
	ev := &facade.RunEvent{
		SeqNum:       seq,
		DedupeKey:    dedupeKey,
		Type:         facade.RunEventType(typ),
		Timestamp:    at,
		Correlation:  facade.MsgID(env.Correlation),
		Conversation: facade.ConvID(env.Conversation),
		AgentID:      facade.AgentID(env.AgentID),
		Metadata:     env.Metadata,
	}
	if len(env.Payload) > 0 && string(env.Payload) != "null" {
		var p facade.RunEventPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return nil, fmt.Errorf("payload: %w", err)
		}
		ev.Payload = &p
	}
	return ev, nil
}

// deriveRunInfo derives the run's projection from its journal and the task
// row's coordination state. The run's own status is what it journaled: a
// terminal event wins, then the latest RUN_STATUS event (carried in the
// envelope's metadata by SetRunStatus), then "running" once RUN_STARTED
// exists.
func deriveRunInfo(evs []*facade.RunEvent, taskState, blockReason string) *facade.RunInfo {
	info := newRunInfo()
	started := false
	for _, e := range evs {
		applyRunInfoEvent(info, &started, e)
	}
	finishRunInfo(info, started, blockReason)
	return info
}

func newRunInfo() *facade.RunInfo {
	return &facade.RunInfo{Status: facade.RunStatus("queued")}
}

func applyRunInfoEvent(info *facade.RunInfo, started *bool, event *facade.RunEvent) {
	info.LastSeq = event.SeqNum
	switch event.Type {
	case "RUN_STARTED":
		*started = true
		info.Status = facade.RunStatus("running")
	case "RUN_COMPLETED":
		info.Status = facade.RunStatus("completed")
	case "RUN_FAILED":
		info.Status = facade.RunStatus("failed")
	case "RUN_CANCELLED":
		info.Status = facade.RunStatus("cancelled")
	case "RUN_STATUS":
		if !terminalStatus(info.Status) {
			if st, ok := event.Metadata["status"].(string); ok && st != "" {
				info.Status = facade.RunStatus(st)
				info.WaitingReason, _ = event.Metadata["waiting_reason"].(string)
				info.LastError, _ = event.Metadata["last_error"].(string)
			}
		}
	}
}

func finishRunInfo(info *facade.RunInfo, started bool, blockReason string) {
	if !started && info.Status == "" {
		info.Status = facade.RunStatus("queued")
	}
	if blockReason != "" && info.WaitingReason == "" {
		info.WaitingReason = blockReason
	}
}

func terminalStatus(st facade.RunStatus) bool {
	switch st {
	case facade.RunStatus("completed"), facade.RunStatus("failed"), facade.RunStatus("cancelled"):
		return true
	}
	return false
}
