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
// the coordinator's ledger file (a second store pool). The single-process
// shape — Invariant VII's "the same script works in-process" — is what the C4
// resume tests run against; the bus read lane (C5) replaces the pool on a
// two-node cell.
func NewLedgerStoreWithReader(ctx context.Context, taskID string, s *store.Store) *LedgerStore {
	ls := NewLedgerStore(ctx, taskID)
	ls.read = func(afterSeq uint64) ([]*facade.RunEvent, error) {
		return readRunEvents(s, taskID, afterSeq)
	}
	ls.readInfo = func() (*facade.RunInfo, error) {
		return readRunInfo(s, taskID)
	}
	return ls
}

// fabricLifecycle is the set of task_events types that are the fabric's own
// lifecycle rows. Everything else in a run task's journal is agentd vocabulary.
var fabricLifecycle = map[string]bool{
	"SUBMITTED": true, "ADMITTED": true, "ASSIGNED": true, "STARTED": true,
	"PROGRESS": true, "RENEWED": true, "COMPLETED": true, "FAILED": true,
	"BLOCKED": true, "RESUMED": true, "CANCELLED": true, "LEASE_EXPIRED": true,
	"HELD": true,
}

// readRunEvents decodes the task's agentd-vocab journal rows after seq into
// run events, filtering out the fabric's own lifecycle rows that share the
// seq stream (which is what leaves the seq gaps agentd treats as monotone).
func readRunEvents(s *store.Store, taskID string, afterSeq uint64) ([]*facade.RunEvent, error) {
	evs, err := s.Events(taskID, afterSeq)
	if err != nil {
		return nil, fmt.Errorf("ledger read: %w", err)
	}
	out := make([]*facade.RunEvent, 0, len(evs))
	for _, e := range evs {
		if fabricLifecycle[e.Type] {
			continue
		}
		ev, err := decodeRunEvent(e.Type, e.Payload, e.Seq, e.At)
		if err != nil {
			return nil, fmt.Errorf("decode %s at seq %d: %w", e.Type, e.Seq, err)
		}
		out = append(out, ev)
	}
	return out, nil
}

// decodeRunEvent rebuilds a run event from a ledger row: the envelope carries
// correlation/conversation/agent/metadata, the payload is agentd's typed JSON,
// and the dedupe key is not recoverable from the row (the caller that needs it
// scans in memory via GetEventByDedupeKey).
func decodeRunEvent(typ, payload string, seq uint64, at time.Time) (*facade.RunEvent, error) {
	var env runEventEnvelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		return nil, fmt.Errorf("envelope: %w", err)
	}
	ev := &facade.RunEvent{
		SeqNum:       seq,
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

// readRunInfo derives the run's projection from its journal and the task row.
// The run's own status is what it journaled: a terminal event wins, then the
// latest RUN_STATUS event (carried in the envelope's metadata by SetRunStatus),
// then "running" once RUN_STARTED exists. The task row's coordination state
// rides alongside (WaitingReason carries the block reason when the fabric has
// parked the task).
func readRunInfo(s *store.Store, taskID string) (*facade.RunInfo, error) {
	evs, err := readRunEvents(s, taskID, 0)
	if err != nil {
		return nil, err
	}
	info := &facade.RunInfo{RunID: facade.RunID(taskID)}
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
	t, err := s.Get(taskID)
	if err != nil {
		return nil, err
	}
	if t.BlockReason != "" && info.WaitingReason == "" {
		info.WaitingReason = t.BlockReason
	}
	return info, nil
}

func terminalStatus(st facade.RunStatus) bool {
	switch st {
	case facade.RunStatus("completed"), facade.RunStatus("failed"), facade.RunStatus("cancelled"):
		return true
	}
	return false
}
