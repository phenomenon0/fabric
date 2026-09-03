package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/store"
)

// NewLedgerStoreWithReader is NewLedgerStore plus an in-process reader over
// the coordinator's ledger file (a second store pool) instead of the bus read
// lane. It exists for tests that construct the store outside a running
// attempt; the bus reader is the production path.
func NewLedgerStoreWithReader(ctx context.Context, taskID string, s *store.Store) *LedgerStore {
	ls := NewLedgerStore(ctx, taskID)
	ls.read = func(afterSeq uint64) ([]*facade.RunEvent, error) {
		evs, err := readRunEventsFromPool(s, taskID, afterSeq)
		if err != nil {
			return nil, err
		}
		return evs, nil
	}
	ls.readInfo = func() (*facade.RunInfo, error) {
		evs, err := readRunEventsFromPool(s, taskID, 0)
		if err != nil {
			return nil, err
		}
		t, err := s.Get(taskID)
		if err != nil {
			return nil, err
		}
		return deriveRunInfo(evs, t.State, t.BlockReason), nil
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
	if eventsJSON == "" {
		return nil, nil
	}
	var rows []journalRow
	if err := json.Unmarshal([]byte(eventsJSON), &rows); err != nil {
		return nil, fmt.Errorf("decode journal rows: %w", err)
	}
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

// readRunEventsFromPool reads the ledger through a second store pool (tests).
func readRunEventsFromPool(s *store.Store, taskID string, afterSeq uint64) ([]*facade.RunEvent, error) {
	evs, err := s.Events(taskID, afterSeq)
	if err != nil {
		return nil, fmt.Errorf("ledger read: %w", err)
	}
	out := make([]*facade.RunEvent, 0, len(evs))
	for _, e := range evs {
		if fabricLifecycle[e.Type] {
			continue
		}
		ev, err := decodeRunEvent(e.Type, e.Payload, e.DedupeKey, e.Seq, e.At)
		if err != nil {
			return nil, fmt.Errorf("decode %s at seq %d: %w", e.Type, e.Seq, err)
		}
		out = append(out, ev)
	}
	return out, nil
}

// decodeRunEvent rebuilds a run event from a ledger row: the envelope carries
// correlation/conversation/agent/metadata, the payload is agentd's typed JSON.
func decodeRunEvent(typ, payload, dedupeKey string, seq uint64, at time.Time) (*facade.RunEvent, error) {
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
	info := &facade.RunInfo{Status: facade.RunStatus("queued")}
	started := false
	for _, e := range evs {
		info.LastSeq = e.SeqNum
		switch e.Type {
		case "RUN_STARTED":
			started = true
			info.Status = facade.RunStatus("running")
		case "RUN_COMPLETED":
			info.Status = facade.RunStatus("completed")
		case "RUN_FAILED":
			info.Status = facade.RunStatus("failed")
		case "RUN_CANCELLED":
			info.Status = facade.RunStatus("cancelled")
		case "RUN_STATUS":
			if !terminalStatus(info.Status) {
				if st, ok := e.Metadata["status"].(string); ok && st != "" {
					info.Status = facade.RunStatus(st)
					info.WaitingReason, _ = e.Metadata["waiting_reason"].(string)
					info.LastError, _ = e.Metadata["last_error"].(string)
				}
			}
		}
	}
	if !started && info.Status == "" {
		info.Status = facade.RunStatus("queued")
	}
	if blockReason != "" && info.WaitingReason == "" {
		info.WaitingReason = blockReason
	}
	return info
}

func terminalStatus(st facade.RunStatus) bool {
	switch st {
	case facade.RunStatus("completed"), facade.RunStatus("failed"), facade.RunStatus("cancelled"):
		return true
	}
	return false
}
