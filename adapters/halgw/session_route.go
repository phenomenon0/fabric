package halgw

// Session composition routing: when the adapter is installed with a
// SessionManager (Config.Sessions), camera session intents — session-shaped
// requests, NOT pooled device verbs — are routed through the session layer at
// the adapter boundary. Pooled legacy verbs are unchanged: the branch only
// fires when the request declares a `session_op` and the manager is installed.
// Media frames never ride the pooled lane; the session control operations are
// the adapter-side surface the composition (and agentd's session tool calls)
// reach.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/phenomenon0/fabric"
	"google.golang.org/protobuf/types/known/structpb"
)

// Session op codes carried in the request's `session_op` field.
const (
	SessionOpOpen           = "open"
	SessionOpFrame          = "frame"
	SessionOpStartRecording = "start_recording"
	SessionOpWatchdogStop   = "watchdog_stop"
	SessionOpFinalize       = "finalize"
	SessionOpConsumerFailed = "consumer_failed"
	SessionOpDisconnect     = "disconnect"
	SessionOpStatus         = "status"
)

// sessionField helpers read scalar request fields.
func sessionField(fields map[string]*structpb.Value, name string) string {
	if v := fields[name]; v != nil {
		return v.GetStringValue()
	}
	return ""
}

func sessionNumber(fields map[string]*structpb.Value, name string) int64 {
	if v := fields[name]; v != nil {
		return int64(v.GetNumberValue())
	}
	return 0
}

// NewCleanupReceiptRecorder returns a durable cleanup-receipt recorder that
// persists every receipt to dir/receipts.json under the same atomic+fsync
// discipline as the send ledger (marker-before-body; each receipt id is
// written once). It is the composed binaries' SessionManagerConfig.Record
// sink, so session cleanup outcomes survive restarts instead of being dropped.
func NewCleanupReceiptRecorder(dir string) (func(CleanupReceipt) error, error) {
	rec := &receiptRecorder{dir: dir, receipts: map[string]CleanupReceipt{}}
	if err := rec.open(); err != nil {
		return nil, err
	}
	return rec.record, nil
}

// receiptRecorder persists cleanup receipts under dir.
type receiptRecorder struct {
	mu       sync.Mutex
	dir      string
	receipts map[string]CleanupReceipt
}

func (r *receiptRecorder) open() error {
	path := filepath.Join(r.dir, "receipts.json")
	marker := filepath.Join(r.dir, "receipts.json.ready")
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist) && !fileExists(marker):
		return writeLedgerDoc(r.dir, "receipts.json", map[string]CleanupReceipt{})
	case errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("fabric/halgw: cleanup receipts lost after initialization (marker present)")
	case err != nil:
		return err
	}
	var doc map[string]CleanupReceipt
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("fabric/halgw: cleanup receipts corrupt: %w", err)
	}
	r.receipts = doc
	return nil
}

func (r *receiptRecorder) record(rc CleanupReceipt) error {
	if rc.ReceiptID == "" {
		return errors.New("fabric/halgw: cleanup receipt without an id")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.receipts[rc.ReceiptID] = rc
	return writeLedgerDoc(r.dir, "receipts.json", r.receipts)
}

// writeLedgerDoc persists a JSON document atomically with the send ledger's
// marker+fsync discipline.
func writeLedgerDoc(dir, name string, doc any) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	payload, err := json.MarshalIndent(doc, "", " ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(filepath.Join(dir, name+".ready"), []byte("1\n")); err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, name), payload)
}

// sessionRequest handles one session-shaped request on the composed adapter.
// Denials map onto §4.2 vocabulary via SessionDenial.fabricError.
func (a *adapter) sessionRequest(ctx context.Context, fields map[string]*structpb.Value) (*structpb.Struct, error) {
	op := sessionField(fields, "session_op")
	m := a.sessions
	if m == nil {
		return nil, &fabric.Error{Code: fabric.ErrNotFound.Code,
			Message: "fabric/halgw: no session manager installed on this adapter"}
	}
	sessionID := sessionField(fields, "session_id")
	switch op {
	case SessionOpOpen:
		specJSON := sessionField(fields, "session_spec")
		if specJSON == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "session_spec",
				Message: "fabric/halgw: session open needs the session_spec JSON"}
		}
		var spec SessionSpec
		if err := json.Unmarshal([]byte(specJSON), &spec); err != nil {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "session_spec",
				Message: "fabric/halgw: session_spec undecodable: " + err.Error()}
		}
		if err := m.Open(ctx, spec); err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReply(op, spec.SessionID, m)
	case SessionOpFrame:
		consumer := sessionField(fields, "consumer_id")
		size := sessionNumber(fields, "frame_bytes")
		if sessionID == "" || consumer == "" || size <= 0 {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: session frame needs session_id, consumer_id and frame_bytes"}
		}
		if err := m.Frame(ctx, sessionID, consumer, int(size)); err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReply(op, sessionID, m)
	case SessionOpStartRecording:
		if sessionID == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: start_recording needs session_id"}
		}
		if err := m.StartRecording(ctx, sessionID, sessionField(fields, "principal_id")); err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReply(op, sessionID, m)
	case SessionOpWatchdogStop:
		if sessionID == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: watchdog_stop needs session_id"}
		}
		// The stopping identity is the adapter's enforcing principal — from the
		// composition/authority context, never from a caller-declared field
		// (FNDW10-03).
		if a.enforcer == "" {
			return nil, &fabric.Error{Code: fabric.ErrUnauthorized.Code,
				Message: "fabric/halgw: no enforcing principal configured on this adapter"}
		}
		if err := m.WatchdogStop(sessionID, a.enforcer); err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReply(op, sessionID, m)
	case SessionOpFinalize:
		if sessionID == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: finalize needs session_id"}
		}
		r, err := m.FinalizeRecording(sessionID, sessionField(fields, "artifact_ref"),
			sessionField(fields, "artifact_digest"))
		if err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReplyWithReceipt(op, sessionID, m, &r)
	case SessionOpConsumerFailed:
		consumer := sessionField(fields, "consumer_id")
		if sessionID == "" || consumer == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: consumer_failed needs session_id and consumer_id"}
		}
		r, err := m.ConsumerFailed(sessionID, consumer)
		if err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReplyWithReceipt(op, sessionID, m, &r)
	case SessionOpDisconnect:
		r, err := m.Disconnect(sessionID)
		if err != nil {
			return nil, sessionFabricError(err)
		}
		return sessionReplyWithReceipt(op, sessionID, m, &r)
	case SessionOpStatus:
		return sessionReply(op, sessionID, m)
	default:
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "session_op",
			Message: fmt.Sprintf("fabric/halgw: unknown session op %q", op)}
	}
}

func sessionReply(op, sessionID string, m *SessionManager) (*structpb.Struct, error) {
	return sessionReplyWithReceipt(op, sessionID, m, nil)
}

func sessionReplyWithReceipt(op, sessionID string, m *SessionManager, receipt *CleanupReceipt) (*structpb.Struct, error) {
	st, err := m.Status(sessionID)
	if err != nil {
		return nil, sessionFabricError(err)
	}
	out := map[string]any{
		"session_op": op, "session_id": sessionID,
		"state": string(st.State), "recording": st.Recording, "consumers": st.Consumers,
	}
	if receipt != nil {
		out["cleanup_receipt"] = receiptJSON(receipt)
	}
	return structpb.NewStruct(out)
}

func receiptJSON(r *CleanupReceipt) map[string]any {
	b, err := json.Marshal(r)
	if err != nil {
		return map[string]any{"receipt_id": r.ReceiptID}
	}
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
