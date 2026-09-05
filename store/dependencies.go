package store

// Durable parent/child delegation bookkeeping.  This is deliberately kept
// separate from tasks.go: the relation is an index of delegation intent, not a
// second task state machine.  The coordinator uses it to recover a child
// without consulting live providers and to release/requeue a parent that is
// waiting for a child.

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrDependencyConflict means a replay reused a parent-scoped semantic key
	// for a different immutable request/contract.  Reusing the old child would
	// silently return the wrong result, so callers must fail closed.
	ErrDependencyConflict = errors.New("fabric/store: delegated dependency conflicts with existing request")
	// ErrDependencyNotFound means a worker asked to suspend a parent for a
	// child that was never durably delegated from that parent.  Treating the
	// dependency reason as an ambient escape hatch would let any handler with a
	// valid lease park itself forever, without a checkpoint the coordinator can
	// later resume.
	ErrDependencyNotFound = errors.New("fabric/store: delegated dependency not found")
)

// DependencyConflict carries the stable identity and both digests for an
// operator-facing diagnostic while retaining errors.Is(err, ErrDependencyConflict).
type DependencyConflict struct {
	ParentID  string
	Semantic  string
	ChildID   string
	Existing  string
	Requested string
}

func (e *DependencyConflict) Error() string {
	return fmt.Sprintf("%v: parent=%s semantic=%s child=%s existing=%s requested=%s",
		ErrDependencyConflict, e.ParentID, e.Semantic, e.ChildID, e.Existing, e.Requested)
}

func (e *DependencyConflict) Unwrap() error { return ErrDependencyConflict }

// Dependency is the immutable binding between one parent semantic operation
// and one child task. AttrsJSON is canonical JSON supplied by the coordinator;
// it is retained for audit and should not be reconstructed from live adverts.
type Dependency struct {
	ParentID   string
	Semantic   string
	ChildID    string
	Capability string
	Digest     string
	AttrsJSON  string
	CreatedAt  time.Time
}

// LookupDependency reads the durable binding before provider discovery.  A
// missing row is represented by (zero,false,nil), allowing the coordinator to
// recover an orphaned task via LookupTaskByIdempotency after a crash between
// Submit and BindDependency.
func (s *Store) LookupDependency(parent, semantic string) (Dependency, bool, error) {
	var d Dependency
	var created int64
	err := s.r.QueryRow(`SELECT parent_task_id, semantic_key, child_task_id,
		capability, request_digest, attrs_json, created_at
		FROM task_dependencies WHERE parent_task_id=? AND semantic_key=?`, parent, semantic).
		Scan(&d.ParentID, &d.Semantic, &d.ChildID, &d.Capability, &d.Digest, &d.AttrsJSON, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Dependency{}, false, nil
	}
	if err != nil {
		return Dependency{}, false, err
	}
	d.CreatedAt = time.UnixMilli(created)
	return d, true, nil
}

// LookupTaskByIdempotency is the crash-gap recovery path for a child inserted
// before its dependency row.  It intentionally scopes the lookup to the
// parent's queue, matching tasks' uniqueness constraint.
func (s *Store) LookupTaskByIdempotency(queue, key string) (*Task, error) {
	var id string
	err := s.r.QueryRow(`SELECT task_id FROM tasks WHERE queue_id=? AND idempotency_key=?`, queue, key).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s.Get(id)
}

// BindDependency inserts the immutable relation, or verifies an existing
// relation on replay. The parent/semantic primary key is enforced by schema;
// the explicit read gives callers a typed digest conflict instead of an opaque
// SQLite constraint error. A child may intentionally have multiple parents.
func (s *Store) BindDependency(now time.Time, d Dependency) (Dependency, error) {
	if d.ParentID == "" || d.Semantic == "" || d.ChildID == "" || d.Capability == "" || d.Digest == "" {
		return Dependency{}, errors.New("fabric/store: incomplete dependency binding")
	}
	if d.AttrsJSON == "" {
		d.AttrsJSON = "{}"
	}
	tx, err := s.begin()
	if err != nil {
		return Dependency{}, err
	}
	defer tx.Rollback()
	var existing Dependency
	var created int64
	err = tx.QueryRow(`SELECT parent_task_id, semantic_key, child_task_id,
		capability, request_digest, attrs_json, created_at
		FROM task_dependencies WHERE parent_task_id=? AND semantic_key=?`, d.ParentID, d.Semantic).
		Scan(&existing.ParentID, &existing.Semantic, &existing.ChildID, &existing.Capability,
			&existing.Digest, &existing.AttrsJSON, &created)
	if err == nil {
		existing.CreatedAt = time.UnixMilli(created)
		if existing.ChildID != d.ChildID || existing.Digest != d.Digest || existing.Capability != d.Capability || existing.AttrsJSON != d.AttrsJSON {
			return Dependency{}, &DependencyConflict{ParentID: d.ParentID, Semantic: d.Semantic,
				ChildID: existing.ChildID, Existing: existing.Digest, Requested: d.Digest}
		}
		if err := tx.Commit(); err != nil {
			return Dependency{}, err
		}
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Dependency{}, err
	}
	if _, err := tx.Exec(`INSERT INTO task_dependencies
		(parent_task_id, semantic_key, child_task_id, capability, request_digest, attrs_json, created_at)
		VALUES (?,?,?,?,?,?,?)`, d.ParentID, d.Semantic, d.ChildID, d.Capability, d.Digest, d.AttrsJSON, ms(now)); err != nil {
		return Dependency{}, err
	}
	if err := tx.Commit(); err != nil {
		return Dependency{}, err
	}
	d.CreatedAt = now
	return d, nil
}

// DependenciesForChild is used after a child reaches a terminal state to
// wake all parents waiting on that exact child.
func (s *Store) DependenciesForChild(child string) ([]Dependency, error) {
	rows, err := s.r.Query(`SELECT parent_task_id, semantic_key, child_task_id,
		capability, request_digest, attrs_json, created_at
		FROM task_dependencies WHERE child_task_id=? ORDER BY parent_task_id, semantic_key`, child)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Dependency
	for rows.Next() {
		var d Dependency
		var created int64
		if err := rows.Scan(&d.ParentID, &d.Semantic, &d.ChildID, &d.Capability, &d.Digest, &d.AttrsJSON, &created); err != nil {
			return nil, err
		}
		d.CreatedAt = time.UnixMilli(created)
		out = append(out, d)
	}
	return out, rows.Err()
}

// SuspendDependency releases a parent's reservation using the same lease
// fence as Block, but gives the wake-up path a collision-free reason/event
// namespace.  The parent resumes when the child terminal event is observed.
func (s *Store) SuspendDependency(now time.Time, id string, epoch uint64, worker, child string) error {
	if child == "" {
		return errors.New("fabric/store: dependency child is required")
	}
	reason := "dependency:" + child
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists int
	err = tx.QueryRow(`SELECT 1 FROM task_dependencies
		WHERE parent_task_id=? AND child_task_id=?`, id, child).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrDependencyNotFound
	}
	if err != nil {
		return err
	}
	var attempt int64
	err = tx.QueryRow(`UPDATE tasks SET state='blocked', block_reason=?, lease_owner=NULL,
		lease_node='', lease_until=NULL, reserved_json=NULL, updated_at=?
		WHERE task_id=? AND lease_epoch=? AND lease_owner=?
		AND state IN ('leased','running') AND lease_until>? RETURNING attempt`,
		reason, ms(now), id, epoch, worker, ms(now)).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if err := appendEvent(tx, id, now, epoch, "BLOCKED", canonObj("reason", reason),
		"dependency-req:"+id+":"+child+":"+fmt.Sprint(attempt)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

// ResumeDependency wakes a parent only while it is blocked for this child.
// It is intentionally not the human-authorized Resume operation: the child
// terminal transition is the authority, and no external principal is involved.
// A dependency park is a continuation checkpoint, not a failed attempt. The
// lease that follows will increment attempt again, so remove the park's lease
// increment here to keep max_attempts reserved for actual retries/failures.
func (s *Store) ResumeDependency(now time.Time, parent, child string) (bool, error) {
	reason := "dependency:" + child
	tx, err := s.begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var epoch, attempt uint64
	err = tx.QueryRow(`UPDATE tasks SET state=CASE WHEN lease_epoch=0 THEN 'pending' ELSE 'eligible' END,
		block_reason=NULL, error_json=NULL,
		attempt=CASE WHEN attempt>0 THEN attempt-1 ELSE 0 END, updated_at=?
		WHERE task_id=? AND state='blocked' AND block_reason=?
		  AND EXISTS (SELECT 1 FROM tasks WHERE task_id=? AND state IN ('succeeded','failed','cancelled'))
		RETURNING lease_epoch, attempt`, ms(now), parent, reason, child).Scan(&epoch, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := appendEvent(tx, parent, now, epoch, "RESUMED", canonObj("dependency", child),
		"dependency-resume:"+parent+":"+child+":"+fmt.Sprint(attempt)); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.notify()
	return true, nil
}

// WakeDependencies is idempotent; it is safe to call after a duplicate
// terminal completion because ResumeDependency's state predicate is the fence.
func (s *Store) WakeDependencies(now time.Time, child string) ([]string, error) {
	deps, err := s.DependenciesForChild(child)
	if err != nil {
		return nil, err
	}
	var woken []string
	for _, d := range deps {
		ok, err := s.ResumeDependency(now, d.ParentID, child)
		if err != nil {
			return woken, err
		}
		if ok {
			woken = append(woken, d.ParentID)
		}
	}
	return woken, nil
}

// WakeReadyDependencies repairs the crash window between a child's terminal
// commit and the coordinator's wake call. It is deliberately a small query
// over blocked parents, so a restart cannot strand a dependency forever.
func (s *Store) WakeReadyDependencies(now time.Time) ([]string, error) {
	rows, err := s.r.Query(`SELECT d.parent_task_id, d.child_task_id
		FROM task_dependencies d
		JOIN tasks p ON p.task_id=d.parent_task_id AND p.state='blocked'
		JOIN tasks c ON c.task_id=d.child_task_id AND c.state IN ('succeeded','failed','cancelled')
		WHERE p.block_reason='dependency:' || d.child_task_id
		ORDER BY d.parent_task_id, d.child_task_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var woken []string
	for rows.Next() {
		var parent, child string
		if err := rows.Scan(&parent, &child); err != nil {
			return woken, err
		}
		ok, err := s.ResumeDependency(now, parent, child)
		if err != nil {
			return woken, err
		}
		if ok {
			woken = append(woken, parent)
		}
	}
	return woken, rows.Err()
}
