package store

// Durable provider-outcome evidence (schema rev 4): an append-only keyed
// event table for the broker evidence engine (resourcebroker/evidence), so
// raw outcomes survive coordinator restarts and placement adjustments can be
// reconstructed from their source cursors. Rows are journaled row images like
// every other operational table and ride checkpoints + StateDigest; there is
// deliberately no update/delete/revoke path (append-only by design, mirrored
// by the API surface). recorded_at_ms is the CALLER's clock — the store never
// takes a wall clock — and term is the journal term of the recording
// transition.

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
)

var (
	// ErrEvidenceRequiresJournal refuses evidence writes on a local
	// (journal-less) store.
	ErrEvidenceRequiresJournal = errors.New("fabric/store: evidence events require a journal-backed projection")
	// ErrEvidenceInvalid is the single sentinel for invalid event fields.
	ErrEvidenceInvalid = errors.New("fabric/store: invalid evidence event")
)

// EvidenceKind tokens mirror resourcebroker/evidence OutcomeKind.String():
// only success/failure are provider outcomes; the wait/cancel kinds are
// recorded for audit but never count toward provider-failure statistics.
const (
	EvidenceSuccess        = "success"
	EvidenceFailure        = "failure"
	EvidenceUserCancel     = "user_cancel"
	EvidenceApprovalWait   = "approval_wait"
	EvidenceDependencyWait = "dependency_wait"
)

var evidenceKinds = []string{EvidenceSuccess, EvidenceFailure, EvidenceUserCancel, EvidenceApprovalWait, EvidenceDependencyWait}

// evidenceKeyOK is the safe identifier alphabet mirroring the broker evidence
// engine (no whitespace, no payload-smuggling bytes). Code is a short
// classifier from a fixed vocabulary; raw error text never enters the store.
var evidenceKeyOK = regexp.MustCompile(`^[A-Za-z0-9._:@/+=-]+$`)
var evidenceRuntimeOK = regexp.MustCompile(`^([A-Za-z0-9_.]+=[A-Za-z0-9_.:+-]+)(;[A-Za-z0-9_.]+=[A-Za-z0-9_.:+-]+)*$`)

// EvidenceKey is one comparable outcome bucket: provider plus contract.
type EvidenceKey struct {
	Provider   string
	Capability string
	Model      string
	Runtime    string // canonical runtime-config descriptor, e.g. "ctx=1024"
}

// EvidenceEvent is one outcome observation to append. RecordedAtMS is the
// caller's clock (ms since epoch); the store never reads a wall clock.
type EvidenceEvent struct {
	Key           EvidenceKey
	Kind          string
	LatencyMS     int64
	Pressure      *float64 // nil = unknown (broker NaN)
	Code          string
	PolicyVersion int
	RecordedAtMS  int64
}

// StoredEvidenceEvent is one retained row: the event plus its journal term
// and global monotonic sequence.
type StoredEvidenceEvent struct {
	Seq   uint64
	Term  uint64
	Event EvidenceEvent
}

// EvidencePage is a bounded, ordered read cursor: events after FromSeq for one
// key, ordered by seq. NextSeq is the last returned seq; More tells the caller
// another page exists.
type EvidencePage struct {
	Events  []StoredEvidenceEvent
	NextSeq uint64
	More    bool
}

// evidencePageDefaultLimit bounds reads that pass limit <= 0.
const evidencePageDefaultLimit = 256

// AppendEvidenceEvent records one outcome as a single journaled transition and
// returns its global monotonic sequence. seq is assigned inside the
// transaction (MAX(seq)+1), so replay applies identical sequences in journal
// order. Rows are append-only: no update or delete path exists.
func (s *Store) AppendEvidenceEvent(e EvidenceEvent) (uint64, error) {
	if s.journal == nil {
		return 0, ErrEvidenceRequiresJournal
	}
	if err := validateEvidenceEvent(e); err != nil {
		return 0, err
	}
	tx, err := s.begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var seq int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(seq),0)+1 FROM evidence_events`).Scan(&seq); err != nil {
		return 0, err
	}
	var pressure any
	if e.Pressure != nil {
		pressure = *e.Pressure
	}
	if _, err := tx.Exec(`INSERT INTO evidence_events (
		seq, term, provider, capability, model, runtime, kind, latency_ms,
		pressure, code, policy_version, recorded_at_ms)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		seq, int64(s.journal.cfg.Term), e.Key.Provider, e.Key.Capability, e.Key.Model, e.Key.Runtime,
		e.Kind, e.LatencyMS, pressure, e.Code, e.PolicyVersion, e.RecordedAtMS); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return uint64(seq), nil
}

func validateEvidenceEvent(e EvidenceEvent) error {
	key := e.Key
	for what, v := range map[string]string{
		"provider": key.Provider, "capability": key.Capability, "model": key.Model, "runtime": key.Runtime,
	} {
		if v == "" || len(v) > 256 || strings.ContainsAny(v, " \t\r\n") || !evidenceKeyOK.MatchString(v) {
			return fmt.Errorf("%w: unsafe %s %q", ErrEvidenceInvalid, what, v)
		}
	}
	if !evidenceRuntimeOK.MatchString(key.Runtime) {
		return fmt.Errorf("%w: runtime descriptor %q", ErrEvidenceInvalid, key.Runtime)
	}
	if !evidenceContains(evidenceKinds, e.Kind) {
		return fmt.Errorf("%w: unknown evidence kind %q", ErrEvidenceInvalid, e.Kind)
	}
	if e.LatencyMS < 0 {
		return fmt.Errorf("%w: negative latency", ErrEvidenceInvalid)
	}
	if e.Pressure != nil {
		if math.IsNaN(*e.Pressure) || *e.Pressure < 0 || *e.Pressure > 1 {
			return fmt.Errorf("%w: pressure %v outside 0..1", ErrEvidenceInvalid, *e.Pressure)
		}
	}
	if e.Code != "" && (len(e.Code) > 32 || !evidenceKeyOK.MatchString(e.Code)) {
		return fmt.Errorf("%w: code %q is not a short safe classifier", ErrEvidenceInvalid, e.Code)
	}
	if e.RecordedAtMS < 0 {
		return fmt.Errorf("%w: recorded_at_ms must not be negative", ErrEvidenceInvalid)
	}
	return nil
}

// ReadEvidenceEvents returns events for one key with seq > fromSeq, ordered by
// seq, bounded by limit. Empty key buckets return an empty page.
func (s *Store) ReadEvidenceEvents(key EvidenceKey, fromSeq uint64, limit int) (EvidencePage, error) {
	if limit <= 0 {
		limit = evidencePageDefaultLimit
	}
	rows, err := s.r.Query(`SELECT seq, term, provider, capability, model, runtime, kind,
		latency_ms, pressure, code, policy_version, recorded_at_ms
		FROM evidence_events
		WHERE provider=? AND capability=? AND model=? AND runtime=? AND seq>?
		ORDER BY seq LIMIT ?`,
		key.Provider, key.Capability, key.Model, key.Runtime, fromSeq, limit+1)
	if err != nil {
		return EvidencePage{}, err
	}
	defer rows.Close()
	page := EvidencePage{}
	for rows.Next() {
		var e StoredEvidenceEvent
		var latency int64
		var pressure sql.NullFloat64
		var policyVersion, recordedAt int64
		if err := rows.Scan(&e.Seq, &e.Term, &e.Event.Key.Provider, &e.Event.Key.Capability,
			&e.Event.Key.Model, &e.Event.Key.Runtime, &e.Event.Kind, &latency, &pressure,
			&e.Event.Code, &policyVersion, &recordedAt); err != nil {
			return EvidencePage{}, err
		}
		e.Event.LatencyMS = latency
		e.Event.PolicyVersion = int(policyVersion)
		e.Event.RecordedAtMS = recordedAt
		if pressure.Valid {
			v := pressure.Float64
			e.Event.Pressure = &v
		}
		if len(page.Events) == limit {
			page.More = true
			break
		}
		page.Events = append(page.Events, e)
		page.NextSeq = e.Seq
	}
	if err := rows.Err(); err != nil {
		return EvidencePage{}, err
	}
	return page, nil
}

// EvidenceHead returns the highest recorded sequence for one key, or the
// global highest sequence when key is nil. Returns 0 when nothing is recorded.
func (s *Store) EvidenceHead(key *EvidenceKey) (uint64, error) {
	var query string
	var args []any
	if key == nil {
		query = `SELECT COALESCE(MAX(seq),0) FROM evidence_events`
	} else {
		query = `SELECT COALESCE(MAX(seq),0) FROM evidence_events WHERE provider=? AND capability=? AND model=? AND runtime=?`
		args = []any{key.Provider, key.Capability, key.Model, key.Runtime}
	}
	var head uint64
	if err := s.r.QueryRow(query, args...).Scan(&head); err != nil {
		return 0, err
	}
	return head, nil
}

func evidenceContains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}
