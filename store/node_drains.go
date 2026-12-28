package store

// Coordinator-durable operator node drains (schema rev 6, FNDW11-01).
//
// An operator-initiated drain (sched.DrainNode over the HTTP/ops surface)
// must survive a coordinator restart: nothing may silently re-admit the node
// mid-drain. The all-workers-draining case is already durable (worker rows
// carry Draining), but operator drains fence nodes whose workers are healthy
// — the coordinator's own marker is the only durable half, so it is journaled
// here as a per-node row that rides the journal, checkpoints and StateDigest
// like every other journal table. The store never reads a wall clock: all
// timestamps come from the caller.

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Node-drain state tokens (sched/drain vocabulary).
const (
	NodeDrainStateDraining = "draining"
	NodeDrainStateDrained  = "drained"
	NodeDrainStateRejoined = "rejoined"
)

var nodeDrainStates = []string{NodeDrainStateDraining, NodeDrainStateDrained, NodeDrainStateRejoined}

var (
	// ErrNodeDrainRequiresJournal refuses node-drain writes on a local store.
	ErrNodeDrainRequiresJournal = errors.New("fabric/store: node drain rows require a journal-backed projection")
	// ErrNodeDrainInvalid is the sentinel for invalid ids/states/fields.
	ErrNodeDrainInvalid = errors.New("fabric/store: invalid node drain")
)

// NodeDrainRow is one journaled coordinator drain marker.
type NodeDrainRow struct {
	Node           string
	State          string
	SinceMS        int64
	DoneMS         int64 // 0 until the drain completes
	Boots          []string
	SessionsClosed int
	LeasesReleased int
	UpdatedAtMS    int64
}

// UpsertNodeDrain writes one journaled drain marker row for node, replacing
// the previous row image. State transitions are the caller's (sched) concern;
// the store validates shape and journals the row like every other journal
// table. doneMS must be 0 or >= sinceMS; boots must be sorted, unique and
// safe. Local stores refuse.
func (s *Store) UpsertNodeDrain(now time.Time, node, state string, sinceMS, doneMS int64, boots []string, sessionsClosed, leasesReleased int) error {
	if s.journal == nil {
		return ErrNodeDrainRequiresJournal
	}
	if err := validateNodeDrain(node, state, sinceMS, doneMS, boots, sessionsClosed, leasesReleased); err != nil {
		return err
	}
	bootsJSON, err := json.Marshal(boots)
	if err != nil {
		return fmt.Errorf("%w: boots: %v", ErrNodeDrainInvalid, err)
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO node_drains(node, state, since_ms, done_ms, boots_json, sessions_closed, leases_released, updated_at_ms)
		VALUES (?,?,?,?,?,?,?,?)
		ON CONFLICT(node) DO UPDATE SET
		  state=excluded.state, since_ms=excluded.since_ms, done_ms=excluded.done_ms,
		  boots_json=excluded.boots_json, sessions_closed=excluded.sessions_closed,
		  leases_released=excluded.leases_released, updated_at_ms=excluded.updated_at_ms`,
		node, state, sinceMS, doneMS, string(bootsJSON), sessionsClosed, leasesReleased, ms(now)); err != nil {
		return err
	}
	return tx.Commit()
}

// NodeDrainRow loads one node's drain marker. found is false when no row
// exists (no operator drain recorded for the node).
func (s *Store) NodeDrainRow(node string) (NodeDrainRow, bool, error) {
	var r NodeDrainRow
	var bootsJSON string
	err := s.r.QueryRow(`SELECT node, state, since_ms, done_ms, boots_json, sessions_closed, leases_released, updated_at_ms
		FROM node_drains WHERE node=?`, node).
		Scan(&r.Node, &r.State, &r.SinceMS, &r.DoneMS, &bootsJSON, &r.SessionsClosed, &r.LeasesReleased, &r.UpdatedAtMS)
	if errors.Is(err, sql.ErrNoRows) {
		return NodeDrainRow{}, false, nil
	}
	if err != nil {
		return NodeDrainRow{}, false, err
	}
	if err := json.Unmarshal([]byte(bootsJSON), &r.Boots); err != nil {
		return NodeDrainRow{}, false, fmt.Errorf("fabric/store: corrupt node_drains boots for %q: %v", node, err)
	}
	return r, true, nil
}

// ListNodeDrains enumerates every journaled drain marker, ordered by node.
func (s *Store) ListNodeDrains() ([]NodeDrainRow, error) {
	rows, err := s.r.Query(`SELECT node, state, since_ms, done_ms, boots_json, sessions_closed, leases_released, updated_at_ms
		FROM node_drains ORDER BY node`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []NodeDrainRow
	for rows.Next() {
		var r NodeDrainRow
		var bootsJSON string
		if err := rows.Scan(&r.Node, &r.State, &r.SinceMS, &r.DoneMS, &bootsJSON, &r.SessionsClosed, &r.LeasesReleased, &r.UpdatedAtMS); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(bootsJSON), &r.Boots); err != nil {
			return nil, fmt.Errorf("fabric/store: corrupt node_drains boots for %q: %v", r.Node, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func validateNodeDrain(node, state string, sinceMS, doneMS int64, boots []string, sessionsClosed, leasesReleased int) error {
	if node == "" || len(node) > 256 || strings.ContainsAny(node, " \t\r\n*>") {
		return fmt.Errorf("%w: unsafe node %q", ErrNodeDrainInvalid, node)
	}
	if !stringsContains(nodeDrainStates, state) {
		return fmt.Errorf("%w: unknown drain state %q", ErrNodeDrainInvalid, state)
	}
	if sinceMS <= 0 {
		return fmt.Errorf("%w: since_ms must be > 0", ErrNodeDrainInvalid)
	}
	if doneMS != 0 && doneMS < sinceMS {
		return fmt.Errorf("%w: done_ms %d before since_ms %d", ErrNodeDrainInvalid, doneMS, sinceMS)
	}
	for _, b := range boots {
		if b == "" || len(b) > 256 || strings.ContainsAny(b, " \t\r\n*>") {
			return fmt.Errorf("%w: unsafe boot id %q", ErrNodeDrainInvalid, b)
		}
	}
	if !sort.StringsAreSorted(boots) {
		return fmt.Errorf("%w: boots must be sorted", ErrNodeDrainInvalid)
	}
	for i := 1; i < len(boots); i++ {
		if boots[i] == boots[i-1] {
			return fmt.Errorf("%w: duplicate boot id %q", ErrNodeDrainInvalid, boots[i])
		}
	}
	if sessionsClosed < 0 || leasesReleased < 0 {
		return fmt.Errorf("%w: counters must be >= 0", ErrNodeDrainInvalid)
	}
	return nil
}
