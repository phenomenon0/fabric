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
	"strings"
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

// §5 owned-descendant cancellation vocabulary (contract draft Task and
// SemanticChildBinding). TaskPolicyDetach and TaskPolicyOwnedDescendants are
// what tasks.cancellation_policy stores; the binding columns use the other
// four.
const (
	// TaskPolicyDetach leaves a task's delegated children running when the
	// task is cancelled: the cancelled parent's wait ends, the child runs on.
	// This is the default and the pre-ownership behaviour.
	TaskPolicyDetach = "detach"
	// TaskPolicyOwnedDescendants makes a task own the children it delegated:
	// when the task is cancelled and a child has no other live parent, the
	// child is cancelled too.
	TaskPolicyOwnedDescendants = "owned_descendants"

	// BindingOwnershipOwned marks the binding whose parent created/owns the
	// child (the only producer today). BindingOwnershipShared is what a second
	// parent binding an existing child will record.
	BindingOwnershipOwned  = "owned"
	BindingOwnershipShared = "shared"

	// BindingCancelWhenUnreferenced cancels the child when its parent is
	// cancelled and no other live parent depends on it.
	BindingCancelWhenUnreferenced = "cancel_when_unreferenced"
	// BindingLeaveRunning leaves the child running under the same conditions.
	BindingLeaveRunning = "leave_running"
)

// DependencyBlockPrefix is the canonical block_reason format for a dependency
// park ("dependency:<child_task_id>"). One exported constant is the single
// source of truth for the writer of the durable reason (SuspendDependency,
// which canonicalises it), the worker's Block hint, and every reader
// (fabric.Await, the coordinator's onBlock, WakeReadyDependencies). The prefix
// doubles as the kind discriminator: any other block_reason is a human gate,
// not a continuation (FNDW4-05).
const DependencyBlockPrefix = "dependency:"

// DependencyBlockReason builds the canonical dependency block reason for a
// child. Writers must use it so a rewording of the format cannot silently
// change Await or wake behaviour.
func DependencyBlockReason(child string) string { return DependencyBlockPrefix + child }

// ParseDependencyBlockReason returns the child id when reason is a dependency
// park in the canonical format, and ok=false otherwise. Readers branch on this
// rather than on raw prefix text.
func ParseDependencyBlockReason(reason string) (string, bool) {
	child, ok := strings.CutPrefix(reason, DependencyBlockPrefix)
	if !ok || child == "" {
		return "", false
	}
	return child, true
}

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
// Ownership and CancelPolicy are §5's binding semantics: Ownership records
// whether this parent owns the child or shares it, CancelPolicy decides what
// happens to the child when this parent's cancellation leaves it unreferenced.
type Dependency struct {
	ParentID     string
	Semantic     string
	ChildID      string
	Capability   string
	Digest       string
	AttrsJSON    string
	Ownership    string
	CancelPolicy string
	CreatedAt    time.Time
}

// depCols is the SELECT column list every dependency read shares; keep it in
// sync with the scans below and with BindDependency's INSERT.
const depCols = `parent_task_id, semantic_key, child_task_id, capability, request_digest,
	attrs_json, ownership, cancel_policy, created_at`

// normalizeDependency fills the default binding semantics for callers that
// predate §5 ownership: pre-ownership bindings own their child and leave it
// running, which is exactly the pre-ownership cancellation behaviour.
func normalizeDependency(d Dependency) Dependency {
	if d.Ownership == "" {
		d.Ownership = BindingOwnershipOwned
	}
	if d.CancelPolicy == "" {
		d.CancelPolicy = BindingLeaveRunning
	}
	return d
}

// LookupDependency reads the durable binding before provider discovery.  A
// missing row is represented by (zero,false,nil), allowing the coordinator to
// recover an orphaned task via LookupTaskByIdempotency after a crash between
// Submit and BindDependency.
func (s *Store) LookupDependency(parent, semantic string) (Dependency, bool, error) {
	var d Dependency
	var created int64
	err := s.r.QueryRow(`SELECT `+depCols+`
		FROM task_dependencies WHERE parent_task_id=? AND semantic_key=?`, parent, semantic).
		Scan(&d.ParentID, &d.Semantic, &d.ChildID, &d.Capability, &d.Digest, &d.AttrsJSON,
			&d.Ownership, &d.CancelPolicy, &created)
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
	d = normalizeDependency(d)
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
	err = tx.QueryRow(`SELECT `+depCols+`
		FROM task_dependencies WHERE parent_task_id=? AND semantic_key=?`, d.ParentID, d.Semantic).
		Scan(&existing.ParentID, &existing.Semantic, &existing.ChildID, &existing.Capability,
			&existing.Digest, &existing.AttrsJSON, &existing.Ownership, &existing.CancelPolicy, &created)
	if err == nil {
		existing.CreatedAt = time.UnixMilli(created)
		if existing.ChildID != d.ChildID || existing.Digest != d.Digest || existing.Capability != d.Capability ||
			existing.AttrsJSON != d.AttrsJSON || existing.Ownership != d.Ownership || existing.CancelPolicy != d.CancelPolicy {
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
		(parent_task_id, semantic_key, child_task_id, capability, request_digest, attrs_json,
		 ownership, cancel_policy, created_at)
		VALUES (?,?,?,?,?,?,?,?,?)`, d.ParentID, d.Semantic, d.ChildID, d.Capability, d.Digest, d.AttrsJSON,
		d.Ownership, d.CancelPolicy, ms(now)); err != nil {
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
	rows, err := s.r.Query(`SELECT `+depCols+`
		FROM task_dependencies WHERE child_task_id=? ORDER BY parent_task_id, semantic_key`, child)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDependencies(rows)
}

// DependenciesForParent lists every child one parent has durably delegated.
// It is the parent-side view the owned-descendant cascade and an operator
// inspection need (the child-side index alone cannot answer "what did this
// parent create").
func (s *Store) DependenciesForParent(parent string) ([]Dependency, error) {
	rows, err := s.r.Query(`SELECT `+depCols+`
		FROM task_dependencies WHERE parent_task_id=? ORDER BY child_task_id, semantic_key`, parent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDependencies(rows)
}

func scanDependencies(rows *sql.Rows) ([]Dependency, error) {
	var out []Dependency
	for rows.Next() {
		var d Dependency
		var created int64
		if err := rows.Scan(&d.ParentID, &d.Semantic, &d.ChildID, &d.Capability, &d.Digest, &d.AttrsJSON,
			&d.Ownership, &d.CancelPolicy, &created); err != nil {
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
	reason := DependencyBlockReason(child)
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
	reason := DependencyBlockReason(child)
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
		WHERE p.block_reason='` + DependencyBlockPrefix + `' || d.child_task_id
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

// CanceledDependent is one task the owned-descendant cascade moved to
// cancelled. Owner/Epoch let the caller tell the worker that held the child's
// lease to let go, exactly as a user Cancel does.
type CanceledDependent struct {
	TaskID string
	Owner  string
	Epoch  uint64
	Parent string
	Reason string
}

// CascadeCanceledOwners is §5's owned-descendant cancellation pass. It finds
// every child that
//
//   - is bound by a parent task that is already cancelled (state='cancelled')
//     whose binding says cancel_when_unreferenced, and
//   - has no other LIVE parent (a parent in pending/eligible/leased/running/
//     blocked still depends on it; a shared child survives one parent's
//     cancellation exactly because of this predicate), and
//   - is not claimed by a cancelled co-parent with a later finalized_at whose
//     binding leaves it running — the final dependent's own policy decides,
//
// and cancels that child. The pass loops to a fixpoint, so a cancelled child
// that itself owned descendants cascades one level deeper, and it is
// idempotent: a row already cancelled is never selected and a second run finds
// nothing. Each cancellation is journal-atomic against the live-parent rule
// (CancelIfUnreferenced), so a BindDependency racing the pass cannot leave a
// live parent whose child was cancelled underneath it; two concurrent passes
// fence each other on the cancel write's state predicate. That makes it safe
// to call both eagerly (root fabric.Cancel) and periodically (the coordinator
// cycle), which is what repairs a crash in the middle of a cascade without
// double-cancelling or stranding a child.
//
// Only user cancels and deadline expiry ever land a parent row in state
// 'cancelled' (store.Cancel, store.ExpireDeadlines). Attempt loss re-queues
// and approval rejection fails, so neither can cascade here; approval and
// dependency waits are states, not cancellations, and are not selected.
func (s *Store) CascadeCanceledOwners(now time.Time) ([]CanceledDependent, error) {
	// live is the parent-state set whose members still depend on a child.
	// It appears bare after IN (not wrapped in another paren pair): wrapping it
	// would build a single row-value and SQLite would refuse it.
	const live = `('pending','eligible','leased','running','blocked')`
	var out []CanceledDependent
	// Each pass selects children whose cancelled owner is the only dependent.
	// LIMIT keeps one pass bounded; the outer loop repeats until no row moves.
	for {
		// A child may have several cancelled parents. Rule (c) of §5: the
		// FINAL dependent decides — the parent cancelled last (largest
		// finalized_at; parent id breaks the same-millisecond tie). So a
		// cancel_when_unreferenced binding fires only when no cancelled
		// co-parent with a later finalized_at left the child running; the
		// last-cancelled leave_running binding is honoured exactly as if that
		// parent had been the child's only dependent.
		rows, err := s.r.Query(`SELECT DISTINCT d.child_task_id, d.parent_task_id, d.cancel_policy
			FROM task_dependencies d
			JOIN tasks p ON p.task_id=d.parent_task_id
			  AND p.state='cancelled' AND p.cancellation_policy='owned_descendants'
			JOIN tasks c ON c.task_id=d.child_task_id
			  AND c.state IN ` + live + `
			WHERE d.cancel_policy='cancel_when_unreferenced'
			  AND NOT EXISTS (
				SELECT 1 FROM task_dependencies x
				JOIN tasks px ON px.task_id=x.parent_task_id
				WHERE x.child_task_id=d.child_task_id
				  AND px.state IN ` + live + `)
			  -- Belt-and-braces (FNDW4-03): a child recorded 'shared' with a
			  -- live co-parent is never cascaded under a single parent's
			  -- cancel, even if the live-parent rule above were ever bypassed.
			  -- ownership is audit + belt; the live-parent predicate is the
			  -- source of truth.
			  AND NOT EXISTS (
				SELECT 1 FROM task_dependencies z
				JOIN tasks pz ON pz.task_id=z.parent_task_id
				WHERE z.child_task_id=d.child_task_id
				  AND z.ownership='shared' AND pz.state IN ` + live + `)
			  AND NOT EXISTS (
				SELECT 1 FROM task_dependencies y
				JOIN tasks py ON py.task_id=y.parent_task_id AND py.state='cancelled'
				WHERE y.child_task_id=d.child_task_id
				  AND y.cancel_policy='leave_running'
				  AND (py.finalized_at > p.finalized_at
				       OR (py.finalized_at = p.finalized_at AND y.parent_task_id > d.parent_task_id)))
			LIMIT 256`)
		if err != nil {
			return out, err
		}
		type candidate struct {
			child, parent string
		}
		var cands []candidate
		for rows.Next() {
			var c candidate
			var policy string
			if err := rows.Scan(&c.child, &c.parent, &policy); err != nil {
				rows.Close()
				return out, err
			}
			cands = append(cands, c)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return out, rowsErr
		}
		if len(cands) == 0 {
			return out, nil
		}
		// Cancel each unreferenced child with the journal-atomic expectation
		// (FNDW4-02): no OTHER live parent may bind the child between this
		// pass's read and the cancel write. CancelIfUnreferenced re-checks the
		// live-parent predicate inside the same transaction as the cancel, so a
		// racing BindDependency either lands first — the cancel is refused and
		// the shared child survives — or lands after, on an already-cancelled
		// row. moved=false covers that race and the already-terminal case; this
		// pass simply stops cascading that child.
		for _, c := range cands {
			moved, owner, epoch, err := s.CancelIfUnreferenced(now, c.child, "cancelled with its only parent "+c.parent)
			if err != nil {
				return out, err
			}
			if !moved {
				continue
			}
			out = append(out, CanceledDependent{
				TaskID: c.child, Owner: owner, Epoch: epoch, Parent: c.parent,
				Reason: "cancelled with its only parent " + c.parent,
			})
		}
	}
}
