package store

// Store read/enumeration seams for the on-node session residuals (schema
// rev 5, FNDW10-01/-02 close-out).
//
// sched restores journaled ONNODE.MANIFEST sessions demand-driven at first
// lookup; a restarted coordinator that sees no Start cannot find pre-restart
// sessions by session id. This file adds:
//
//  1. by-type event enumeration over task_events (per-task indexed on the hot
//     path; a bounded global boot scan ordered by (task_id, seq)), without a
//     full-table scan for a task's rows;
//  2. journaled per-session state rows keyed by (task, session id) with
//     bound / restored / torn-down / closed transitions (mirroring the
//     sched/onnode vocabulary: ONNODE.MANIFEST → bound, ONNODE.RESTORE →
//     restored, ONNODE.TEARDOWN → torn-down) plus a boot-time derived scan
//     over legacy ONNODE rows written by a prior handle;
//  3. full-row lease reads (entity/capability/holder/term/epoch/state/… are
//     already columns on `leases` from schema rev 3, so the FNDW10-02
//     collision compare can be row-based — no registry inference needed).

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// OnNode session state tokens (sched/onnode vocabulary).
const (
	OnNodeStateBound    = "bound"
	OnNodeStateRestored = "restored"
	OnNodeStateTornDown = "torn-down"
	OnNodeStateClosed   = "closed"
)

var onNodeStates = []string{OnNodeStateBound, OnNodeStateRestored, OnNodeStateTornDown, OnNodeStateClosed}

// legalOnNodeTransitions maps current state -> allowed next states. "" is the
// absent row (first transition). torn-down and closed are terminal.
var legalOnNodeTransitions = map[string][]string{
	"":                  {OnNodeStateBound, OnNodeStateRestored, OnNodeStateTornDown, OnNodeStateClosed},
	OnNodeStateBound:    {OnNodeStateRestored, OnNodeStateTornDown, OnNodeStateClosed},
	OnNodeStateRestored: {OnNodeStateTornDown, OnNodeStateClosed},
	OnNodeStateTornDown: {},
	OnNodeStateClosed:   {},
}

var (
	// ErrOnNodeRequiresJournal refuses session-state writes on a local store.
	ErrOnNodeRequiresJournal = errors.New("fabric/store: on-node session rows require a journal-backed projection")
	// ErrOnNodeSessionInvalid is the sentinel for invalid ids/states.
	ErrOnNodeSessionInvalid = errors.New("fabric/store: invalid on-node session")
	// ErrOnNodeSessionTransition refuses an illegal state transition.
	ErrOnNodeSessionTransition = errors.New("fabric/store: illegal on-node session state transition")
)

// OnNodeSessionRow is one journaled per-session state row.
type OnNodeSessionRow struct {
	TaskID      string
	SessionID   string
	State       string
	UpdatedAtMS int64
}

// RecordOnNodeSession records a session state transition as one journaled row
// image keyed by (task, session id): bound → restored/torn-down/closed,
// restored → torn-down/closed; torn-down and closed are terminal. Rows ride
// the journal, checkpoints and StateDigest; recorded timestamps come from the
// caller clock.
func (s *Store) RecordOnNodeSession(now time.Time, taskID, sessionID, to string) error {
	if s.journal == nil {
		return ErrOnNodeRequiresJournal
	}
	if err := validateOnNodeSessionIDs(taskID, sessionID); err != nil {
		return err
	}
	if !stringsContains(onNodeStates, to) {
		return fmt.Errorf("%w: unknown session state %q", ErrOnNodeSessionInvalid, to)
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current string
	err = tx.QueryRow(`SELECT state FROM onnode_sessions WHERE task_id=? AND session_id=?`, taskID, sessionID).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if !stringsContains(legalOnNodeTransitions[current], to) {
		return fmt.Errorf("%w: %s -> %s", ErrOnNodeSessionTransition, stateOrNone(current), to)
	}
	if _, err := tx.Exec(`INSERT INTO onnode_sessions(task_id, session_id, state, updated_at_ms)
		VALUES (?,?,?,?)
		ON CONFLICT(task_id, session_id) DO UPDATE SET state=excluded.state, updated_at_ms=excluded.updated_at_ms`,
		taskID, sessionID, to, ms(now)); err != nil {
		return err
	}
	return tx.Commit()
}

func stateOrNone(state string) string {
	if state == "" {
		return "(none)"
	}
	return state
}

func validateOnNodeSessionIDs(taskID, sessionID string) error {
	for what, v := range map[string]string{"task": taskID, "session": sessionID} {
		if v == "" || len(v) > 256 || strings.ContainsAny(v, " \t\r\n*>") {
			return fmt.Errorf("%w: unsafe %s id %q", ErrOnNodeSessionInvalid, what, v)
		}
	}
	return nil
}

// OnNodeSessionPage is a bounded enumeration of session rows ordered by
// (task_id, session_id).
type OnNodeSessionPage struct {
	Rows []OnNodeSessionRow
	More bool
	// Next is the exclusive cursor key after the last returned row.
	Next *OnNodeSessionKey
}

// OnNodeSessionKey is the (task, session) cursor key.
type OnNodeSessionKey struct {
	TaskID    string
	SessionID string
}

// ListOnNodeSessions enumerates journaled session rows, optionally filtered by
// state, ordered by (task_id, session_id), bounded by limit.
func (s *Store) ListOnNodeSessions(states []string, after *OnNodeSessionKey, limit int) (OnNodeSessionPage, error) {
	if limit <= 0 {
		limit = 256
	}
	query := `SELECT task_id, session_id, state, updated_at_ms FROM onnode_sessions`
	var conds []string
	var args []any
	if len(states) > 0 {
		marks := stringsRepeat("?", len(states))
		conds = append(conds, "state IN ("+marks+")")
		for _, st := range states {
			args = append(args, st)
		}
	}
	if after != nil {
		conds = append(conds, "(task_id > ? OR (task_id = ? AND session_id > ?))")
		args = append(args, after.TaskID, after.TaskID, after.SessionID)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY task_id, session_id LIMIT ?"
	args = append(args, limit+1)
	rows, err := s.r.Query(query, args...)
	if err != nil {
		return OnNodeSessionPage{}, err
	}
	defer rows.Close()
	page := OnNodeSessionPage{}
	for rows.Next() {
		var r OnNodeSessionRow
		if err := rows.Scan(&r.TaskID, &r.SessionID, &r.State, &r.UpdatedAtMS); err != nil {
			return OnNodeSessionPage{}, err
		}
		if len(page.Rows) == limit {
			page.More = true
			break
		}
		page.Rows = append(page.Rows, r)
		page.Next = &OnNodeSessionKey{TaskID: r.TaskID, SessionID: r.SessionID}
	}
	if err := rows.Err(); err != nil {
		return OnNodeSessionPage{}, err
	}
	return page, nil
}

func stringsRepeat(s string, n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = s
	}
	return strings.Join(out, ",")
}

// ScanOnNodeSessionsFromJournal derives per-session state from the journaled
// ONNODE.* task_events rows a PRIOR store handle wrote (bound from
// ONNODE.MANIFEST, restored from a later ONNODE.RESTORE, torn-down from
// ONNODE.TEARDOWN), mirroring sched/onnode.go rebuildSessionsForTask: a torn
// down session is never listed as bound/restored. This is the eager boot scan
// for pre-restart sessions before the journaled state rows exist; it is a
// read-only bounded walk over ONNODE rows only. filter limits which states
// are returned (nil = all derived rows).
func (s *Store) ScanOnNodeSessionsFromJournal(filter []string) ([]OnNodeSessionRow, error) {
	rows, err := s.r.Query(`SELECT task_id, seq, type, COALESCE(payload_json,'') FROM task_events
		WHERE type LIKE 'ONNODE.%' ORDER BY task_id, seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type sess struct {
		task      string
		bound     bool
		restored  bool
		tornDown  bool
		updatedAt int64
	}
	sessions := map[string]*sess{}
	var order []string
	key := func(t, id string) string { return t + "\x00" + id }
	for rows.Next() {
		var task, typ, payload string
		var seq int64
		if err := rows.Scan(&task, &seq, &typ, &payload); err != nil {
			return nil, err
		}
		var meta struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal([]byte(payload), &meta); err != nil || meta.SessionID == "" {
			continue
		}
		k := key(task, meta.SessionID)
		e := sessions[k]
		if e == nil {
			e = &sess{task: task}
			sessions[k] = e
			order = append(order, k)
		}
		switch typ {
		case OnNodeManifestEvent:
			e.bound = true
		case OnNodeRestoreEvent:
			if e.bound && !e.tornDown {
				e.restored = true
			}
		case OnNodeTeardownEvent:
			e.tornDown = true
		}
		e.updatedAt = seq
	}
	var out []OnNodeSessionRow
	for _, k := range order {
		e := sessions[k]
		state := ""
		switch {
		case e.tornDown:
			state = OnNodeStateTornDown
		case e.restored:
			state = OnNodeStateRestored
		case e.bound:
			state = OnNodeStateBound
		default:
			continue
		}
		if len(filter) > 0 && !stringsContains(filter, state) {
			continue
		}
		parts := strings.SplitN(k, "\x00", 2)
		out = append(out, OnNodeSessionRow{TaskID: parts[0], SessionID: parts[1], State: state, UpdatedAtMS: e.updatedAt})
	}
	return out, nil
}

// OnNode event row vocabulary shared with sched (event types only; sched owns
// the payload schema).
const (
	OnNodeManifestEvent = "ONNODE.MANIFEST"
	OnNodeTeardownEvent = "ONNODE.TEARDOWN"
	OnNodeRestoreEvent  = "ONNODE.RESTORE"
)

// TypedEvent is one task_events row surfaced by the by-type enumeration seam.
type TypedEvent struct {
	TaskID    string
	Seq       uint64
	At        time.Time
	Epoch     uint64
	Type      string
	Payload   string
	DedupeKey string
}

// EventCursor is the (task, seq) pagination cursor for EventsByType.
type EventCursor struct {
	TaskID string
	Seq    uint64
}

// EventsByType enumerates journaled event rows whose type starts with
// typePrefix ("" = every type), ordered by seq within a task. When task is
// non-nil the read is bounded to that task's rows (indexed on the primary key
// — the hot path); when nil it is a bounded boot-time walk ordered by
// (task_id, seq). after is the exclusive continuation cursor. Returns
// more=true when another page exists.
func (s *Store) EventsByType(task *string, typePrefix string, after *EventCursor, limit int) ([]TypedEvent, bool, error) {
	if limit <= 0 {
		limit = 256
	}
	var query string
	var args []any
	switch {
	case task != nil && after != nil:
		query = `SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
			FROM task_events WHERE task_id=? AND seq>? AND (?='' OR type LIKE ?)
			ORDER BY seq LIMIT ?`
		args = []any{*task, after.Seq, typePrefix, typePrefix + "%", limit + 1}
	case task != nil:
		query = `SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
			FROM task_events WHERE task_id=? AND (?='' OR type LIKE ?)
			ORDER BY seq LIMIT ?`
		args = []any{*task, typePrefix, typePrefix + "%", limit + 1}
	case after != nil:
		query = `SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
			FROM task_events WHERE (task_id > ? OR (task_id = ? AND seq > ?)) AND (?='' OR type LIKE ?)
			ORDER BY task_id, seq LIMIT ?`
		args = []any{after.TaskID, after.TaskID, after.Seq, typePrefix, typePrefix + "%", limit + 1}
	default:
		query = `SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
			FROM task_events WHERE (?='' OR type LIKE ?)
			ORDER BY task_id, seq LIMIT ?`
		args = []any{typePrefix, typePrefix + "%", limit + 1}
	}
	rows, err := s.r.Query(query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []TypedEvent
	more := false
	for rows.Next() {
		var e TypedEvent
		var ts int64
		if err := rows.Scan(&e.TaskID, &e.Seq, &ts, &e.Epoch, &e.Type, &e.Payload, &e.DedupeKey); err != nil {
			return nil, false, err
		}
		e.At = time.UnixMilli(ts)
		if len(out) == limit {
			more = true
			break
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return out, more, nil
}

func stringsContains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}
