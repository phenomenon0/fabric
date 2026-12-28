package halgw

// Durable send ledger (grand-plan §5 Phase 5 bullet 3; gateway-camera-contract
// §"Local action ledger and receipts"; actions.json as the executable
// semantics reference).
//
// The adapter persists the action identity, digest and expiry BEFORE any
// effectful POST /call, then settles the row from the reply. Because the row
// is durable, a coordinator retry of the same logical action returns the
// recorded status instead of sending again, a same-id/different-digest request
// conflicts (CT08), an action whose window has closed is never newly sent, and
// a gateway that lost its state refuses effects instead of authorizing blind
// replay from an empty ledger (CT28).
//
// The file shape and the marker protocol mirror host/halgw's own ledger
// (ipad-lab/host/halgw/halgw.py): a `.ready` marker is written before the
// ledger body so a crash between the two fails closed on the next open, and a
// body that disappears after initialization is state loss, not an empty
// ledger. This is the fabric-side layer above that wire ledger: it survives
// adapter/process restarts independently of host/halgw.

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Ledger action statuses (fabric-side send states).
const (
	StatusPrepared   = "prepared"  // intent durably recorded; not yet settled
	StatusSent       = "sent"      // a reply was received; delivery settled
	StatusUncertain  = "uncertain" // dispatch happened or may have; outcome unknown
	StatusRejected   = "rejected"  // the gateway/device refused determinately
	StatusExpired    = "expired"   // never sent: the action window had closed
	ledgerVersion    = 1
	ledgerFileName   = "ledger.json"
	ledgerMarkerName = "ledger.json.ready"
)

// ErrLedgerUnavailable is returned when the ledger cannot be read or written:
// uninitialized/unconfigured, corrupt, or lost after initialization. Effects
// must fail closed on it (CT28).
var ErrLedgerUnavailable = errors.New("fabric/halgw: send ledger unavailable")

// LedgerConflictError reports a same-action-id request whose digest differs
// from the recorded one: changed content conflicts (CT08), never re-dispatches.
type LedgerConflictError struct {
	ActionID       string
	RecordedDigest string
	ClaimedDigest  string
}

func (e *LedgerConflictError) Error() string {
	return fmt.Sprintf("fabric/halgw: action %s was already recorded with digest %s; %s conflicts (changed-digest)",
		e.ActionID, e.RecordedDigest, e.ClaimedDigest)
}

// LedgerEntry is one durable action row.
type LedgerEntry struct {
	ActionID      string          `json:"action_id"`
	RequestDigest string          `json:"request_digest"`
	Endpoint      string          `json:"endpoint"`
	Method        string          `json:"method"`
	PrincipalID   string          `json:"principal_id"`
	GrantID       string          `json:"grant_id"`
	ExpiresAtMS   int64           `json:"expires_at_ms"`
	Status        string          `json:"status"`
	UpdatedAtMS   int64           `json:"updated_at_ms"`
	Receipt       json.RawMessage `json:"receipt,omitempty"`
}

// BeginOutcome is the ledger decision for one action identity.
type BeginOutcome struct {
	// Duplicate is true when the action id was already recorded: the caller
	// must return the recorded status and must NOT send (no blind resend).
	Duplicate bool
	// New is true when the row was freshly prepared and the caller may send.
	New bool
	// Expired is true when the action window had already closed: never send.
	Expired bool
	// Entry is the recorded row (duplicate) or the freshly prepared row.
	Entry LedgerEntry
}

// sendLedger is the durable, marker-protected send ledger. All methods are
// safe for concurrent use; each mutation rewrites the ledger atomically.
type sendLedger struct {
	mu sync.Mutex

	dir      string
	identity string // pinned installation identity ("" = self-minted)
	now      func() time.Time
	log      logger

	actions map[string]LedgerEntry
	// loaded is true once open() succeeded; err pins the open failure so every
	// later Begin/Settle fails closed with the same reason instead of re-reading
	// a ledger that cannot be read.
	loaded bool
	err    error
}

// logger is the tiny subset of *slog.Logger this file needs, so tests can use
// a discard handler without importing slog everywhere.
type logger interface {
	Warn(msg string, args ...any)
}

func (l *sendLedger) warn(msg string, args ...any) {
	if l.log != nil {
		l.log.Warn(msg, args...)
	}
}

func newSendLedger(dir, identity string, now func() time.Time, log logger) *sendLedger {
	if now == nil {
		now = time.Now
	}
	return &sendLedger{dir: dir, identity: identity, now: now, log: log, actions: map[string]LedgerEntry{}}
}

// open loads an existing ledger or initializes a fresh one. The caller must
// hold mu. Rules:
//   - ledger missing and marker missing: first use — initialize both.
//   - marker present but ledger missing: state loss after initialization —
//     refuse (an empty ledger must never authorize blind replay, CT28).
//   - ledger corrupt or of the wrong shape: refuse.
//   - pinned identity present and different: refuse (operator reconciliation).
//   - rows left `prepared` by an interrupted process are reconciled to
//     `uncertain` on open: dispatch may have happened, so they are quarantined
//     and never re-sent.
func (l *sendLedger) open() error {
	bodyPath := filepath.Join(l.dir, ledgerFileName)
	markerPath := filepath.Join(l.dir, ledgerMarkerName)
	_, bodyErr := os.Stat(bodyPath)
	_, markerErr := os.Stat(markerPath)
	switch {
	case errors.Is(bodyErr, os.ErrNotExist) && errors.Is(markerErr, os.ErrNotExist):
		// Fresh installation. Initialize marker first, then the empty ledger.
		if err := os.MkdirAll(l.dir, 0o700); err != nil {
			l.err = fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
			return l.err
		}
		id := l.identity
		if id == "" {
			id = randomID()
		}
		l.identity = id
		doc := ledgerDoc{Version: ledgerVersion, Identity: id, Actions: map[string]LedgerEntry{}}
		if err := writeLedgerFiles(bodyPath, markerPath, doc); err != nil {
			l.err = fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
			return l.err
		}
		l.actions = doc.Actions
		l.loaded = true
		return nil
	case errors.Is(markerErr, os.ErrNotExist):
		l.err = fmt.Errorf("%w: ledger body exists without its ready marker (corrupt state)", ErrLedgerUnavailable)
		return l.err
	case errors.Is(bodyErr, os.ErrNotExist):
		// The marker says this ledger was initialized; the body is gone. That
		// is host/state loss, not an empty first-use ledger (CT28).
		l.err = fmt.Errorf("%w: ledger is missing after initialization (marker present); reconcile before enabling effects", ErrLedgerUnavailable)
		return l.err
	}
	raw, err := os.ReadFile(bodyPath)
	if err != nil {
		l.err = fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
		return l.err
	}
	var doc ledgerDoc
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Version != ledgerVersion || doc.Actions == nil {
		l.err = fmt.Errorf("%w: ledger is corrupt or of an unsupported shape", ErrLedgerUnavailable)
		return l.err
	}
	if l.identity != "" && doc.Identity != l.identity {
		l.err = fmt.Errorf("%w: ledger identity %q does not match the pinned %q (state restored from another host?)",
			ErrLedgerUnavailable, doc.Identity, l.identity)
		return l.err
	}
	// Reconcile unresolved prepared rows: after a restart the adapter cannot
	// know whether the POST happened, so each prepared row becomes uncertain —
	// recorded, quarantined, never automatically re-sent.
	changed := false
	for id, e := range doc.Actions {
		if e.Status == StatusPrepared {
			e.Status = StatusUncertain
			e.UpdatedAtMS = l.now().UnixMilli()
			doc.Actions[id] = e
			changed = true
		}
	}
	l.actions = doc.Actions
	if changed {
		return l.rewriteLocked()
	}
	return nil
}

type ledgerDoc struct {
	Version  int                    `json:"version"`
	Identity string                 `json:"identity"`
	Actions  map[string]LedgerEntry `json:"actions"`
}

func (l *sendLedger) rewriteLocked() error {
	doc := ledgerDoc{Version: ledgerVersion, Identity: l.identity, Actions: l.actions}
	return writeLedgerFiles(filepath.Join(l.dir, ledgerFileName), filepath.Join(l.dir, ledgerMarkerName), doc)
}

// writeLedgerFiles persists the ledger with the marker-before-body protocol and
// fsyncs both, so a crash cannot leave a state that looks like an empty ledger.
func writeLedgerFiles(bodyPath, markerPath string, doc ledgerDoc) error {
	if err := os.MkdirAll(filepath.Dir(bodyPath), 0o700); err != nil {
		return err
	}
	payload, err := json.MarshalIndent(doc, "", " ")
	if err != nil {
		return err
	}
	// Marker first.
	if err := writeFileAtomic(markerPath, []byte("1\n")); err != nil {
		return err
	}
	return writeFileAtomic(bodyPath, payload)
}

func writeFileAtomic(path string, payload []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".ledger-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if _, err := tmp.Write(payload); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	// FNDW6-05: the rename itself must be durable — fsync the containing
	// directory, or a power loss can drop a just-Begun send intent (the
	// exactly-once purpose of this ledger).
	return syncDir(dir)
}

// syncDir is the directory-fsync seam: writers call this variable, tests
// override it to inject a failure.
var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Lookup reads one recorded action row without writing anything. ok is true
// when the action id is already known; the ledger is authoritative for whether
// an action was already sent, so mediation answers known ids from here even
// before consulting the surface guard (FNDW6-06).
func (l *sendLedger) Lookup(actionID string) (LedgerEntry, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.ensureOpen(); err != nil {
		return LedgerEntry{}, false, err
	}
	e, ok := l.actions[actionID]
	return e, ok, nil
}

func randomID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("ledger-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// Begin records intent or reports the recorded status of an already-known
// action identity. Never send when the outcome is not New.
func (l *sendLedger) Begin(e LedgerEntry, now time.Time) (BeginOutcome, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.ensureOpen(); err != nil {
		return BeginOutcome{}, err
	}
	e.UpdatedAtMS = now.UnixMilli()
	if prev, ok := l.actions[e.ActionID]; ok {
		if prev.RequestDigest != e.RequestDigest {
			return BeginOutcome{}, &LedgerConflictError{ActionID: e.ActionID,
				RecordedDigest: prev.RequestDigest, ClaimedDigest: e.RequestDigest}
		}
		return BeginOutcome{Duplicate: true, Entry: prev}, nil
	}
	if e.ExpiresAtMS > 0 && !now.Before(time.UnixMilli(e.ExpiresAtMS)) {
		e.Status = StatusExpired
		l.actions[e.ActionID] = e
		if err := l.rewriteLocked(); err != nil {
			return BeginOutcome{}, fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
		}
		return BeginOutcome{Expired: true, Entry: e}, nil
	}
	e.Status = StatusPrepared
	l.actions[e.ActionID] = e
	if err := l.rewriteLocked(); err != nil {
		return BeginOutcome{}, fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
	}
	return BeginOutcome{New: true, Entry: e}, nil
}

// Settle records the terminal status of an action row from the reply. A settle
// for a row that was never begun is refused: an effect must never be recorded
// as sent without the durable intent that preceded it.
func (l *sendLedger) Settle(actionID, status string, receipt json.RawMessage, now time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.ensureOpen(); err != nil {
		return err
	}
	e, ok := l.actions[actionID]
	if !ok {
		return fmt.Errorf("%w: settle of %s without a prepared row", ErrLedgerUnavailable, actionID)
	}
	e.Status = status
	e.UpdatedAtMS = now.UnixMilli()
	if len(receipt) > 0 {
		e.Receipt = receipt
	}
	l.actions[actionID] = e
	return l.rewriteLocked()
}

func (l *sendLedger) ensureOpen() error {
	if l.err != nil {
		return l.err
	}
	if l.loaded {
		return nil
	}
	return l.open()
}

// Entries returns a copy of the ledger rows (tests/status).
func (l *sendLedger) Entries() map[string]LedgerEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]LedgerEntry, len(l.actions))
	for k, v := range l.actions {
		out[k] = v
	}
	return out
}
