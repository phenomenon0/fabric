package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/phenomenon0/fabric/internal/identity"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Task is one row of §5.2's tasks table.
type Task struct {
	ID                  string
	Queue               string
	Capability          string
	Scope               string
	Attrs               map[string]string
	Requires            map[string]int64
	RequestFP           []byte
	RequestType         string
	ReplyFP             []byte
	ReplyType           string
	ContractFP          []byte
	CapabilityTimeoutMS uint32
	Request             []byte
	RequestRef          string
	Inputs              []string
	IdempotencyKey      string
	Idempotent          bool
	Priority            int64
	EstCostMicro        int64
	CostMicro           *int64
	State               string
	BlockReason         string
	Attempt             int64
	MaxAttempts         int64
	LeaseOwner          string
	LeaseNode           string
	LeaseEpoch          uint64
	LeaseUntil          time.Time
	Reserved            map[string]int64
	NotBefore           time.Time
	Deadline            time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
	FinalizedAt         time.Time
	Result              []byte
	ResultRef           string
	Error               *fabricv0.Error
	// Trace is §10's OTel carrier as the submitter left it. It rides the row
	// rather than the wire because Submit and Assign are minutes apart: the
	// caller's span context has to survive in the ledger for placement to put
	// it back on the Envelope the worker receives.
	Trace map[string]string
	// Principal is §B.3.2's submitter identity, and RunToken is §B.3.1's
	// ValueHash of the run claim. Both are written once, at Submit, and never
	// change for the life of the row (B.3.4: the token dies with the run).
	Principal string
	RunToken  string
	// Parent is §13.2's delegation handle: "<cell>/<task_id>" of the task that
	// caused this one to be minted, empty for a locally submitted task. One
	// hop, not a chain (D4).
	Parent string
	// CancellationPolicy is §5's owned-descendant rule for this task (declared
	// by the capability at Submit): 'detach' (default) or 'owned_descendants'.
	CancellationPolicy string
}

// Submission is what Submit inserts. The coordinator fills Requires, Idempotent
// and EstCostMicro from the capability's advert before calling.
type Submission struct {
	Queue               string
	Capability          string
	Scope               string
	Attrs               map[string]string
	Requires            map[string]int64
	RequestFP           []byte
	RequestType         string
	ReplyFP             []byte
	ReplyType           string
	ContractFP          []byte
	CapabilityTimeoutMS uint32
	Request             []byte
	RequestRef          string
	Inputs              []string
	IdempotencyKey      string
	Idempotent          bool
	Priority            int64
	EstCostMicro        int64
	MaxAttempts         int64
	NotBefore           time.Time
	Deadline            time.Time
	// Trace is the caller's OTel carrier at Submit (§10), nil when untraced.
	Trace map[string]string
	// SubmitterPrincipal is §B.3.2's submitter identity: the coordinator's own
	// caller for an in-process Submit, or — once Tier 1 lands and a remote
	// submit subject exists — the authenticated connection identity of the
	// submitting client. Empty means PrincipalCoordinator.
	SubmitterPrincipal string
	// CoordEpoch is §13.1's coordinator epoch this task is minted under. It is
	// the claim's minted_by (§B.3.1): a standby that takes over mints new runs
	// at its own epoch, while the row keeps the epoch it was born with.
	CoordEpoch uint64
	// BlockReason non-empty submits the task straight into `blocked` instead
	// of `pending`: §14's approval gate, which is a decision about the task
	// before anything runs. It is a column and not a separate statement
	// because the alternative — insert pending, then move it — is a window in
	// which the admission cycle can admit and place a task a human has not
	// approved yet.
	BlockReason string
	// Parent is §13.2's delegation handle: "<cell>/<task_id>" of the task that
	// caused this one to be minted, set by the relay handler on a cross-cell
	// delegate and left empty by every local Submit.
	Parent string
	// CancellationPolicy is §5's owned-descendant rule for this task: 'detach'
	// (default) or 'owned_descendants'. Filled by the submitter from the
	// capability's declaration, exactly like Idempotent and MaxAttempts.
	CancellationPolicy string
}

// MaxPendingError is an atomic Submit refusal. The count and INSERT are read
// under the same BEGIN IMMEDIATE transaction, so concurrent callers cannot all
// observe the last free slot and then overfill it.
type MaxPendingError struct {
	Queue   string
	Pending int64
	Max     int64
}

func (e *MaxPendingError) Error() string {
	return fmt.Sprintf("fabric/store: queue %s already has %d pending (max_pending %d)", e.Queue, e.Pending, e.Max)
}

// PrincipalCoordinator is §B.3.2's default submitter identity and §B.3.3's v0
// operator: the coordinator process and the `fabric approve|reject -db` CLI
// both act as "coordinator" until Tier 1 gives a caller a real authenticated
// identity (the submitting client's connection nkey). The operator set is
// configuration, not code — this constant is the v0 default that configuration
// replaces.
const PrincipalCoordinator = "coordinator"

// RunClaim is §B.3.1's run workload identity: the canonical JSON
// {run_id, capability, scope, queue, submitter_principal, idempotent,
// minted_by, minted_at_ms}. Its digest is identity.ValueHash over the
// canonical bytes — no JWT machinery, no crypto; the token is an
// audit/authorization label whose integrity comes from the ledger row it
// lives in (B.3.4). Same value ⇒ same token across nodes and binaries.
type RunClaim struct {
	RunID              string `json:"run_id"`
	Capability         string `json:"capability"`
	Scope              string `json:"scope"`
	Queue              string `json:"queue"`
	SubmitterPrincipal string `json:"submitter_principal"`
	Idempotent         bool   `json:"idempotent"`
	MintedBy           uint64 `json:"minted_by"`
	MintedAtMS         int64  `json:"minted_at_ms"`
}

// RunToken returns the claim's digest: identity.ValueHash over the canonical
// JSON of the claim. Two marshallings of the same logical claim — different
// key order, whitespace, number spelling — hash identically, which is the
// cross-binary stability B.3.1's token needs.
func (c RunClaim) RunToken() (string, error) {
	js, err := CanonJSON(c)
	if err != nil {
		return "", err
	}
	return identity.ValueHash([]byte(js))
}

// claimOf builds the claim a Submit is about to mint, mirroring the row: the
// claim is the row's run identity, so every field must equal what the INSERT
// writes (run_id = the minted task id, minted_at_ms = created_at).
func (sub Submission) claimOf(id string, now time.Time) RunClaim {
	principal := sub.SubmitterPrincipal
	if principal == "" {
		principal = PrincipalCoordinator
	}
	return RunClaim{
		RunID:              id,
		Capability:         sub.Capability,
		Scope:              sub.Scope,
		Queue:              sub.Queue,
		SubmitterPrincipal: principal,
		Idempotent:         sub.Idempotent,
		MintedBy:           sub.CoordEpoch,
		MintedAtMS:         ms(now),
	}
}

const taskCols = `task_id, queue_id, capability, scope, attrs_json, requires_json, request_fp, request_type,
		reply_fp, reply_type, contract_fp, capability_timeout_ms, request,
		request_ref, inputs_json, idempotency_key, idempotent, priority, est_cost_micro, cost_micro, state,
	block_reason, attempt, max_attempts, lease_owner, lease_node, lease_epoch, lease_until, reserved_json, not_before,
	deadline, created_at, updated_at, finalized_at, result, result_ref, error_json, trace_json, principal, run_token, parent, cancellation_policy`

type scanner interface{ Scan(...any) error }

func scanTask(row scanner) (*Task, error) {
	var t Task
	var attrs, requires, inputs, trace string
	var reqRef, idem, block, owner, leaseNode, resRef, reserved, errJSON, principal, runToken, parent, cancelPolicy sql.NullString
	var leaseUntil, notBefore, deadline, finalized sql.NullInt64
	var created, updated int64
	var capabilityTimeoutMS int64
	var idempotent int
	err := row.Scan(&t.ID, &t.Queue, &t.Capability, &t.Scope, &attrs, &requires, &t.RequestFP, &t.RequestType,
		&t.ReplyFP, &t.ReplyType, &t.ContractFP, &capabilityTimeoutMS, &t.Request,
		&reqRef, &inputs, &idem, &idempotent, &t.Priority, &t.EstCostMicro, &t.CostMicro, &t.State,
		&block, &t.Attempt, &t.MaxAttempts, &owner, &leaseNode, &t.LeaseEpoch, &leaseUntil, &reserved, &notBefore,
		&deadline, &created, &updated, &finalized, &t.Result, &resRef, &errJSON, &trace, &principal, &runToken, &parent, &cancelPolicy)
	if err != nil {
		return nil, err
	}
	if capabilityTimeoutMS < 0 || capabilityTimeoutMS > int64(^uint32(0)) {
		return nil, fmt.Errorf("fabric/store: invalid capability timeout %d for task %s", capabilityTimeoutMS, t.ID)
	}
	t.CapabilityTimeoutMS = uint32(capabilityTimeoutMS)
	if err := json.Unmarshal([]byte(attrs), &t.Attrs); err != nil {
		return nil, err
	}
	if t.Requires, err = unmarshalRes(requires); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(inputs), &t.Inputs); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(trace), &t.Trace); err != nil {
		return nil, err
	}
	if reserved.Valid {
		if t.Reserved, err = unmarshalRes(reserved.String); err != nil {
			return nil, err
		}
	}
	if errJSON.Valid && errJSON.String != "" {
		t.Error = &fabricv0.Error{}
		// DiscardUnknown: error_json is also written by REAP's set-based SQL as
		// a json_object, and a future column there must not make a task
		// unreadable.
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(errJSON.String), t.Error); err != nil {
			return nil, err
		}
	}
	t.RequestRef, t.IdempotencyKey, t.BlockReason = reqRef.String, idem.String, block.String
	t.LeaseOwner, t.LeaseNode, t.ResultRef, t.Idempotent = owner.String, leaseNode.String, resRef.String, idempotent == 1
	t.Principal, t.RunToken = principal.String, runToken.String
	t.Parent = parent.String
	t.CancellationPolicy = cancelPolicy.String
	if t.CancellationPolicy == "" {
		t.CancellationPolicy = TaskPolicyDetach
	}
	t.LeaseUntil, t.NotBefore = tm(leaseUntil), tm(notBefore)
	t.Deadline, t.FinalizedAt = tm(deadline), tm(finalized)
	t.CreatedAt, t.UpdatedAt = time.UnixMilli(created), time.UnixMilli(updated)
	return &t, nil
}

func tm(v sql.NullInt64) time.Time {
	if !v.Valid {
		return time.Time{}
	}
	return time.UnixMilli(v.Int64)
}

func msOrNil(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixMilli()
}

func strOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func bytesOrEmpty(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// Get reads one task. It uses the read pool, so Await and the HTTP surface
// never wait on the scheduler's write transaction.
func (s *Store) Get(id string) (*Task, error) {
	t, err := scanTask(s.r.QueryRow(`SELECT `+taskCols+` FROM tasks WHERE task_id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return t, err
}

// Submit inserts a task in state pending (§5.4). A duplicate idempotency key in
// the same queue returns the existing id and existing=true: the partial unique
// index is the whole mechanism, so two racing Submits cannot both create work.
//
// The stride catch-up of §7 runs first, in the same transaction: a queue that
// had no pending or eligible work banks no credit while idle, so its pass is
// pulled up to the minimum over the queues that were actually competing. Doing
// it before the INSERT is what makes "had no work" true — after, the queue is
// its own evidence of activity.
func (s *Store) Submit(now time.Time, sub Submission) (id string, existing bool, err error) {
	if sub.Queue == "" || sub.Capability == "" || sub.EstCostMicro < 0 || sub.MaxAttempts < 0 {
		return "", false, errors.New("fabric/store: submission has an invalid queue, capability, cost, or attempts")
	}
	// §5: the owned-descendant policy is a frozen part of the task's contract,
	// declared by the capability. An unknown value fails closed at Submit, not
	// at Cancel time.
	if sub.CancellationPolicy == "" {
		sub.CancellationPolicy = TaskPolicyDetach
	}
	if sub.CancellationPolicy != TaskPolicyDetach && sub.CancellationPolicy != TaskPolicyOwnedDescendants {
		return "", false, fmt.Errorf("fabric/store: submission declares unknown cancellation policy %q", sub.CancellationPolicy)
	}
	attrs, err := json.Marshal(orEmptyAttrs(sub.Attrs))
	if err != nil {
		return "", false, err
	}
	requires, err := marshalRes(sub.Requires)
	if err != nil {
		return "", false, err
	}
	inputs, err := json.Marshal(orEmptyStrings(sub.Inputs))
	if err != nil {
		return "", false, err
	}
	// '{}' and not NULL for an untraced submit: the column is NOT NULL, and
	// scanTask unmarshals it unconditionally.
	trace := "{}"
	if len(sub.Trace) > 0 {
		b, err := json.Marshal(sub.Trace)
		if err != nil {
			return "", false, err
		}
		trace = string(b)
	}
	maxAttempts := sub.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	idempotent := 0
	if sub.Idempotent {
		idempotent = 1
	}
	newID := NewID(now)
	// §B.3.1/§B.3.2: mint the run claim before the row is written. The token
	// is the ValueHash of the claim's canonical JSON — stored as run_token
	// beside the submitter principal, informational for the life of the row
	// (B.3.4: it dies with the run).
	claim := sub.claimOf(newID, now)
	runToken, err := claim.RunToken()
	if err != nil {
		return "", false, err
	}

	tx, err := s.begin()
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()

	// Idempotency is resolved before capacity. Retrying work that already exists
	// consumes no pending slot and must keep returning its stable id even while
	// the queue is full.
	if sub.IdempotencyKey != "" {
		err = tx.QueryRow(`SELECT task_id FROM tasks WHERE queue_id=? AND idempotency_key=?`,
			sub.Queue, sub.IdempotencyKey).Scan(&id)
		switch {
		case err == nil:
			if err = tx.Commit(); err != nil {
				return "", false, err
			}
			return id, true, nil
		case !errors.Is(err, sql.ErrNoRows):
			return "", false, err
		}
	}

	var maxPending sql.NullInt64
	if err = tx.QueryRow(`SELECT max_pending FROM queues WHERE queue_id=?`, sub.Queue).Scan(&maxPending); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, ErrNotFound
		}
		return "", false, err
	}
	if maxPending.Valid {
		var pending int64
		if err = tx.QueryRow(`SELECT COUNT(*) FROM tasks WHERE queue_id=? AND state IN ('pending','eligible','blocked')`, sub.Queue).Scan(&pending); err != nil {
			return "", false, err
		}
		if pending >= maxPending.Int64 {
			return "", false, &MaxPendingError{Queue: sub.Queue, Pending: pending, Max: maxPending.Int64}
		}
	}

	if _, err = tx.Exec(`UPDATE queues SET pass = MAX(pass, COALESCE((SELECT MIN(pass) FROM queues q2
		  WHERE EXISTS (SELECT 1 FROM tasks WHERE queue_id=q2.queue_id AND state IN ('pending','eligible'))), pass))
		WHERE queue_id=? AND NOT EXISTS (SELECT 1 FROM tasks WHERE queue_id=? AND state IN ('pending','eligible'))`,
		sub.Queue, sub.Queue); err != nil {
		return "", false, err
	}

	state := "pending"
	if sub.BlockReason != "" {
		state = "blocked"
	}
	row := tx.QueryRow(`INSERT INTO tasks
		  (task_id, queue_id, capability, scope, attrs_json, requires_json, request_fp, request_type,
		   reply_fp, reply_type, contract_fp, capability_timeout_ms, request, request_ref,
		   inputs_json, idempotency_key, idempotent, priority, est_cost_micro, state, block_reason, attempt,
		   max_attempts, not_before, deadline, created_at, updated_at, trace_json, principal, run_token, parent,
		   cancellation_policy)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(queue_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING task_id`,
		newID, sub.Queue, sub.Capability, sub.Scope, string(attrs), requires, bytesOrEmpty(sub.RequestFP), sub.RequestType,
		bytesOrEmpty(sub.ReplyFP), sub.ReplyType, bytesOrEmpty(sub.ContractFP), sub.CapabilityTimeoutMS, sub.Request,
		strOrNil(sub.RequestRef), string(inputs), strOrNil(sub.IdempotencyKey), idempotent, sub.Priority,
		sub.EstCostMicro, state, strOrNil(sub.BlockReason), maxAttempts,
		msOrNil(sub.NotBefore), msOrNil(sub.Deadline), ms(now), ms(now), trace,
		claim.SubmitterPrincipal, runToken, strOrNil(sub.Parent), sub.CancellationPolicy)
	err = row.Scan(&id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// The key already exists: return the id that won.
		if err = tx.QueryRow(`SELECT task_id FROM tasks WHERE queue_id=? AND idempotency_key=?`,
			sub.Queue, sub.IdempotencyKey).Scan(&id); err != nil {
			return "", false, err
		}
		existing = true
	case err != nil:
		return "", false, err
	default:
		if err = appendEvent(tx, id, now, 0, "SUBMITTED", "", ""); err != nil {
			return "", false, err
		}
		if sub.BlockReason != "" {
			// §14's key, on attempt rather than epoch: the approval is asked
			// for once per attempt of this task, and a task blocked before it
			// ever ran has no epoch to name.
			if err = appendEvent(tx, id, now, 0, "BLOCKED",
				canonObj("reason", sub.BlockReason), "approval-req:"+id+":0"); err != nil {
				return "", false, err
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return "", false, err
	}
	s.notify()
	return id, existing, nil
}

func orEmptyAttrs(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func orEmptyStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// ---- §5.3, the seven statements -----------------------------------------
//
// Each runs in its own BEGIN IMMEDIATE, `now` is always a parameter (so tests
// are deterministic and the process clock is the DB clock), and every
// worker-driven one carries both lease_epoch and lease_owner. RowsAffected()==1
// is the only success signal.

// Admit is pending → eligible. It clears error_json because a task that was
// held back by a rejection (§7, §8.5) and is now admitted must not carry the
// stale reason into its next attempt.
// It reports whether the row moved rather than returning ErrLeaseLost on 0
// rows: admission is not a fenced write. The candidate list is read at the top
// of a cycle and a task can legitimately be cancelled, deadline-expired or
// admitted by nothing at all in between, and treating that as a lost lease
// aborted the whole admission pass — every later queue in the cycle stopped
// being admitted because one task in an earlier one went away.
func (s *Store) Admit(now time.Time, id string) (bool, error) {
	tx, err := s.begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	r, err := tx.Exec(`UPDATE tasks SET state='eligible', error_json=NULL, updated_at=?
		WHERE task_id=? AND state='pending' AND (not_before IS NULL OR not_before<=?)`,
		ms(now), id, ms(now))
	if err != nil {
		return false, err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, nil
	}
	if err := appendEvent(tx, id, now, 0, "ADMITTED", "", ""); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.notify()
	return true, nil
}

// Lease is eligible → leased, and it is what mints the epoch. It runs only
// after the worker ACKed the reservation (§8): the ACK is the reservation, and
// the epoch returned here is the one the worker was told.
func (s *Store) Lease(now time.Time, id, worker string, until time.Time, reserved map[string]int64) (uint64, error) {
	return s.LeaseAt(now, id, worker, worker, until, reserved)
}

// LeaseAt is Lease with the physical node persisted separately from the worker
// identity. Worker ids are boot-scoped and can disappear while a lease remains
// active; retaining the node lets quota accounting continue to charge the
// correct physical host during that interval. An empty node falls back to the
// worker id for old callers and deterministic diagnostics.
func (s *Store) LeaseAt(now time.Time, id, worker, node string, until time.Time, reserved map[string]int64) (uint64, error) {
	if node == "" {
		node = worker
	}
	res, err := marshalRes(reserved)
	if err != nil {
		return 0, err
	}
	tx, err := s.begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var epoch uint64
	err = tx.QueryRow(`UPDATE tasks
		SET state='leased', lease_owner=?, lease_node=?, lease_epoch=lease_epoch+1, lease_until=?, error_json=NULL,
		    attempt=attempt+1, reserved_json=?, updated_at=?
		WHERE task_id=? AND state='eligible'
		RETURNING lease_epoch`, worker, node, ms(until), res, ms(now), id).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrLeaseLost
	}
	if err != nil {
		return 0, err
	}
	if err := appendEvent(tx, id, now, epoch, "ASSIGNED", canonObj("worker", worker), ""); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	s.notify()
	return epoch, nil
}

// Start is leased → running, fenced. The worker sends it when the handler
// actually begins.
func (s *Store) Start(now time.Time, id string, epoch uint64, worker string) error {
	return s.fenced(now, id, epoch, "STARTED", "", "", func(tx sqlTransaction) (sql.Result, error) {
		return tx.Exec(`UPDATE tasks SET state='running', updated_at=?
			WHERE task_id=? AND lease_epoch=? AND lease_owner=? AND state='leased' AND lease_until>?`,
			ms(now), id, epoch, worker, ms(now))
	})
}

// LeaseRef is one lease a worker claims to hold: §10's LeaseRef, in Go.
type LeaseRef struct {
	TaskID string
	Epoch  uint64
}

// Renew is per worker, not per task (§5.3). One call carries every lease the
// worker holds and runs the fenced UPDATE once per lease inside ONE
// BEGIN IMMEDIATE — one fsync per worker per tick instead of one per running
// task, which is what stops a ledger of thousands of running tasks from being
// a write storm.
//
// It returns the task ids whose UPDATE hit 0 rows. Those are the leases this
// worker has lost: it must cancel their contexts now, which is Temporal's rule
// that the token is checked on heartbeat, so nobody finishes work that is going
// to be rejected. A lost lease is not an error — the other leases in the same
// batch were renewed in the same transaction and are still live.
//
// The RENEWED event is deduped per epoch: a 30 s lease renewed every 10 s would
// otherwise write three journal rows a minute per running task, and the journal
// is what Watch replays.
func (s *Store) Renew(now time.Time, worker string, leases []LeaseRef, until time.Time) ([]string, error) {
	if len(leases) == 0 {
		return nil, nil
	}
	tx, err := s.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var lost []string
	for _, l := range leases {
		r, err := tx.Exec(`UPDATE tasks SET lease_until=?, updated_at=?
			WHERE task_id=? AND lease_epoch=? AND lease_owner=? AND state IN ('leased','running') AND lease_until>?`,
			ms(until), ms(now), l.TaskID, l.Epoch, worker, ms(now))
		if err != nil {
			return nil, err
		}
		n, err := r.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			lost = append(lost, l.TaskID)
			continue
		}
		if err := appendEvent(tx, l.TaskID, now, l.Epoch, "RENEWED", "",
			dedupe("renew", l.TaskID, l.Epoch)); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.notify()
	return lost, nil
}

// Progress is PROGRESS's journal row under the same predicate as RENEW: an
// unfenced progress report is a stale worker writing into a live task's journal.
func (s *Store) Progress(now time.Time, id string, epoch uint64, worker string, payload string) error {
	return s.fenced(now, id, epoch, "PROGRESS", payload, "", func(tx sqlTransaction) (sql.Result, error) {
		return tx.Exec(`UPDATE tasks SET updated_at=?
			WHERE task_id=? AND lease_epoch=? AND lease_owner=? AND state IN ('leased','running') AND lease_until>?`,
			ms(now), id, epoch, worker, ms(now))
	})
}

// Commit is the fenced success. Zero rows means LEASE_LOST and the result is
// discarded — the case the red-team test exists for.
//
// cost is §8.5's actual: nil means the adapter reported nothing, which leaves
// the queue's spend at the estimate rather than correcting it to zero.
func (s *Store) Commit(now time.Time, id string, epoch uint64, worker string, result []byte, ref string, cost *int64) error {
	return s.fenced(now, id, epoch, "COMPLETED", "", dedupe("complete", id, epoch), func(tx sqlTransaction) (sql.Result, error) {
		r, err := tx.Exec(`UPDATE tasks
			SET state='succeeded', finalized_at=?, result=?, result_ref=?, cost_micro=?,
			    lease_owner=NULL, lease_node='', lease_until=NULL, reserved_json=NULL, updated_at=?
			WHERE task_id=? AND lease_epoch=? AND lease_owner=? AND state IN ('leased','running') AND lease_until>?`,
			ms(now), result, strOrNil(ref), cost, ms(now), id, epoch, worker, ms(now))
		if err != nil {
			return nil, err
		}
		n, err := r.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 && cost != nil {
			// Correct the window counter from the actual (§8.5). The estimate
			// was added at admission; only the difference moves, and only while
			// that exact charged window is still current. A task that outlives
			// its window must not credit or debit the next window.
			if err := correctCostTx(tx, id, *cost); err != nil {
				return nil, err
			}
		}
		return r, nil
	})
}

// Fail is the fenced failure. retry is computed by the caller from
// Error.Retryable; a retry re-enters through pending so backoff and admission
// both apply again (§5.1), and a bare requeue is a crash loop with a 5 s period.
func (s *Store) Fail(now time.Time, id string, epoch uint64, worker string, werr *fabricv0.Error, retry bool, backoff time.Duration) error {
	js, err := errJSON(werr)
	if err != nil {
		return err
	}
	typ := "FAILED"
	return s.fenced(now, id, epoch, typ, "", dedupe("fail", id, epoch), func(tx sqlTransaction) (sql.Result, error) {
		return tx.Exec(`UPDATE tasks
			SET state        = CASE WHEN ?1 AND attempt < max_attempts THEN 'pending' ELSE 'failed' END,
			    not_before   = CASE WHEN ?1 AND attempt < max_attempts THEN ?2 + ?3 END,
			    finalized_at = CASE WHEN ?1 AND attempt < max_attempts THEN NULL ELSE ?2 END,
			    error_json=?4, lease_owner=NULL, lease_node='', lease_until=NULL, reserved_json=NULL, updated_at=?2
			WHERE task_id=?5 AND lease_epoch=?6 AND lease_owner=?7 AND state IN ('leased','running') AND lease_until>?8`,
			retry, ms(now), backoff.Milliseconds(), js, id, epoch, worker, ms(now))
	})
}

// Backoff is River's curve: attempt⁴ seconds ± 10 %. The jitter is what keeps a
// batch of tasks that failed together from retrying together.
func Backoff(attempt int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := float64(attempt*attempt*attempt*attempt) * float64(time.Second)
	return time.Duration(base * (0.9 + 0.2*rand.Float64()))
}

// Reaped is one task the reaper acted on, so the caller can log or trace it.
type Reaped struct {
	ID      string
	Epoch   uint64
	State   string
	Attempt int64
	// Node is the machine that held the lease when it expired, read before the
	// statement below cleared it. It comes off tasks.lease_node — the physical
	// node frozen on the row at lease time — rather than off the worker id,
	// because that column is the fabric's authoritative answer to "where did
	// this run" and survives the worker row being pruned. Empty only for a row
	// leased before the column existed.
	//
	// It is the only expiry the fabric can attribute: everything else the
	// reaper writes is about the task, and "this machine stopped answering" is
	// a fact about the node.
	Node string
}

// expiredLeases is the reaper's predicate, written once because Reap needs it
// twice: the UPDATE that acts on those rows, and the SELECT that has to read
// lease_owner before the UPDATE nulls it. Two copies of a WHERE that must agree
// is a WHERE that will not.
const expiredLeases = `state IN ('leased','running') AND lease_until <= ?1`

// Reap is §5.3's set-based expiry, run every 5 s. The epoch is NOT reset, so a
// late COMMIT from the dead owner still fails the fence — that is the whole
// point of the statement. A non-idempotent capability goes to blocked, never
// back to pending: agentd's needs_review rule, and what makes crash-resume safe
// for system.reboot and social.post (Invariant XII).
func (s *Store) Reap(now time.Time) ([]Reaped, error) {
	tx, err := s.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// One statement decides and writes. The earlier version ran the same
	// three-way branch twice — once in Go over a SELECT, once as a SQL CASE —
	// and two copies of a rule that must agree is a rule that will not: a fix
	// to one is silently a bug in the other, and the Go copy is what the caller
	// is told happened.
	// Which machine held each of these leases, asked before the UPDATE below
	// answers "none". SQLite's RETURNING yields the row as it exists *after*
	// the statement and lease_node is one of the columns the statement clears,
	// so reading it first is the only way to attribute the expiry. Same
	// transaction and the same predicate, so the two see the same set.
	nodes := map[string]string{}
	orows, err := tx.Query(`SELECT task_id, lease_node FROM tasks WHERE `+expiredLeases, ms(now))
	if err != nil {
		return nil, err
	}
	for orows.Next() {
		var id, node string
		if err := orows.Scan(&id, &node); err != nil {
			orows.Close()
			return nil, err
		}
		nodes[id] = node
	}
	orows.Close()
	if err := orows.Err(); err != nil {
		return nil, err
	}

	rows, err := tx.Query(`UPDATE tasks
		SET state = CASE
		      WHEN idempotent=0            THEN 'blocked'
		      WHEN attempt >= max_attempts THEN 'failed'
		      ELSE 'pending' END,
		    -- ± 10 %, per §5.1's curve. §5.3's snippet writes the bare
		    -- attempt⁴ and Backoff() (the FAIL path to the same pending state)
		    -- writes the jitter; of the two, §5.1 is the rule and the one the
		    -- jitter exists for. random() is evaluated per row, so a hundred
		    -- tasks reaped off one dead worker no longer all become admissible
		    -- in the same cycle.
		    not_before   = CASE WHEN idempotent=1 AND attempt < max_attempts
		                        THEN ?1 + attempt*attempt*attempt*attempt*1000*(90+abs(random()%21))/100 END,
		    finalized_at = CASE WHEN idempotent=1 AND attempt >= max_attempts THEN ?1 END,
		    block_reason = CASE WHEN idempotent=0 THEN 'INTERRUPTED_NON_IDEMPOTENT' END,
		    -- json('false'), not the literal 0 §5.3 writes: json_object would
		    -- store the number 0, which protojson rejects as a bool, and the
		    -- row would be unreadable on exactly the branch that has to tell a
		    -- client not to resubmit.
		    error_json   = CASE WHEN idempotent=1 AND attempt >= max_attempts
		                        THEN json_object('code','WORKER_LOST','retryable',json('false'),'message','lease expired after max attempts')
		                        END,
		    lease_owner=NULL, lease_node='', lease_until=NULL, reserved_json=NULL, updated_at=?1
		WHERE `+expiredLeases+`
		RETURNING task_id, lease_epoch, state, attempt`, ms(now))
	if err != nil {
		return nil, err
	}
	var expired []Reaped
	for rows.Next() {
		var r Reaped
		if err := rows.Scan(&r.ID, &r.Epoch, &r.State, &r.Attempt); err != nil {
			rows.Close()
			return nil, err
		}
		r.Node = nodes[r.ID]
		expired = append(expired, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(expired) == 0 {
		return nil, nil
	}

	for _, r := range expired {
		if err := appendEvent(tx, r.ID, now, r.Epoch, "LEASE_EXPIRED", "", dedupe("expired", r.ID, r.Epoch)); err != nil {
			return nil, err
		}
		switch r.State {
		case "blocked":
			if err := appendEvent(tx, r.ID, now, r.Epoch, "BLOCKED",
				`{"reason":"INTERRUPTED_NON_IDEMPOTENT"}`, dedupe("blocked", r.ID, r.Epoch)); err != nil {
				return nil, err
			}
		case "failed":
			if err := appendEvent(tx, r.ID, now, r.Epoch, "FAILED",
				`{"code":"WORKER_LOST"}`, dedupe("fail", r.ID, r.Epoch)); err != nil {
				return nil, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.notify()
	return expired, nil
}

// Cancel is authoritative in the store and best-effort at the worker (§5.1).
// It is not fenced on the epoch: the caller is the human or the API, not the
// lease holder, and cancelling exactly the attempt that happens to be current
// would leave a task running after a cancel that reported success.
//
// It returns the lease this cancel actually took away — the owner and epoch as
// they were inside this transaction — because that is who has to be told to
// stop. Reading them from a Get before the call is a different question asked
// at a different time: the placement pass runs concurrently with every caller,
// so a task that was eligible when the caller looked can be leased by the time
// the row is cancelled, and the worker that got it would never hear the Cancel
// at all. The owner is read here rather than through RETURNING because the same
// statement clears lease_owner, and RETURNING reports the row after the update.
func (s *Store) Cancel(now time.Time, id, reason string) (owner string, epoch uint64, err error) {
	moved, owner, epoch, err := s.cancelWhere(now, id, reason, "")
	if err != nil {
		return "", 0, err
	}
	if !moved {
		// Either unknown or already terminal; the caller distinguishes with Get.
		return "", 0, ErrNotFound
	}
	return owner, epoch, nil
}

// CancelIfUnreferenced is the cascade's journal-atomic cancel: it cancels a
// child ONLY if, inside the same transaction as the cancel write, the child
// still has no other LIVE parent binding (FNDW4-02). CascadeCanceledOwners
// first reads the unreferenced set on the read pool; between that read and
// this write a coordinator delegate() may have durably bound a new live
// parent. Plain store.Cancel's fence (state not terminal) would then cancel
// the child underneath that live parent — the CT07 violation. This variant
// re-checks the live-parent predicate in the same BEGIN IMMEDIATE as the
// UPDATE, so a racing bind either commits before this transaction and the
// cancel is refused (moved=false, the child survives), or after it and the
// already-cancelled child is what the new parent binds. moved=false is also
// what an already-terminal child returns; callers treat both as "nothing to
// cancel". Plain store.Cancel semantics for user-initiated cancels are
// unchanged.
func (s *Store) CancelIfUnreferenced(now time.Time, id, reason string) (moved bool, owner string, epoch uint64, err error) {
	// The live-parent predicate, evaluated inside the cancel transaction. The
	// cancelled parent driving the cascade is not live (its state is
	// 'cancelled'), so its own binding does not suppress the cancel; any live
	// parent — whatever its recorded ownership — suppresses it. The parent id
	// is deliberately not part of the check: a child with ANY live parent must
	// survive, and that is the CT07 guarantee.
	const live = `('pending','eligible','leased','running','blocked')`
	extra := ` AND NOT EXISTS (
			SELECT 1 FROM task_dependencies x
			JOIN tasks px ON px.task_id = x.parent_task_id
			WHERE x.child_task_id = ? AND px.state IN ` + live + `)`
	return s.cancelWhere(now, id, reason, extra, id)
}

// cancelWhere is Cancel's shared transaction with an optional extra predicate
// appended to the cancel UPDATE (positional placeholders after the task id).
func (s *Store) cancelWhere(now time.Time, id, reason, extra string, extraArgs ...any) (moved bool, owner string, epoch uint64, err error) {
	js, err := errJSON(&fabricv0.Error{Code: "CANCELLED", Message: reason})
	if err != nil {
		return false, "", 0, err
	}
	tx, err := s.begin()
	if err != nil {
		return false, "", 0, err
	}
	defer tx.Rollback()
	var held sql.NullString
	if err = tx.QueryRow(`SELECT lease_owner FROM tasks WHERE task_id=?`, id).Scan(&held); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return false, "", 0, err
	}
	// Refund first, while the row still says what it was. A task charged at
	// admission (§8.5, once, on attempt 0) that is cancelled before anything
	// ran is money the queue never spent, and leaving it on the counter means
	// the window eventually refuses tasks it has the budget for. `eligible AND
	// attempt=0` is exactly "charged, and no attempt has started": a pending
	// task was never charged, and attempt>0 means a worker did run it.
	if _, err = tx.Exec(`UPDATE queues
		SET spent_micro = MAX(0, spent_micro - (SELECT est_cost_micro FROM tasks WHERE task_id=?1))
		WHERE queue_id = (SELECT queue_id FROM tasks WHERE task_id=?1
		                  AND state IN ('pending','eligible') AND attempt=0)
		  AND window_started_at = (SELECT charged_window_at FROM tasks WHERE task_id=?1)
		  AND (SELECT charged_window_at FROM tasks WHERE task_id=?1) IS NOT NULL`,
		id); err != nil {
		return false, "", 0, err
	}
	args := append([]any{ms(now), js, ms(now), id}, extraArgs...)
	err = tx.QueryRow(`UPDATE tasks
		SET state='cancelled', finalized_at=?, error_json=?, lease_owner=NULL, lease_node='', lease_until=NULL,
		    reserved_json=NULL, charged_window_at=NULL, updated_at=?
		WHERE task_id=? AND state NOT IN ('succeeded','failed','cancelled')`+extra+`
		RETURNING lease_epoch`, args...).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		// Either unknown, already terminal, or (CancelIfUnreferenced) a live
		// parent bound between the cascade's read and here. The callers
		// distinguish with Get when they must; the cascade treats !moved as
		// "the shared child survived — stop cascading it".
		return false, "", 0, nil
	}
	if err != nil {
		return false, "", 0, err
	}
	if err := appendEvent(tx, id, now, epoch, "CANCELLED", "", dedupe("cancel", id, epoch)); err != nil {
		return false, "", 0, err
	}
	if err := tx.Commit(); err != nil {
		return false, "", 0, err
	}
	s.notify()
	return true, held.String, epoch, nil
}

// Hold records an admission refusal on a task that stays pending (§7, §8.5).
// It is Invariant VIII on the admission path: the reason is on the row, so
// Watch and Get show why a task is not moving instead of it silently sitting
// there. ADMIT clears error_json when the task finally goes through.
//
// The write is conditional on the reason being new. Admission runs every 5 s
// and a queue at max_running refuses the same backlog every cycle, so the
// unconditional UPDATE this replaces rewrote error_json and bumped updated_at
// on every held task twelve times a minute for as long as the queue was full —
// a write storm, and an updated_at that says a task changed when nothing did.
//
// The HELD event is what makes §7's "the refusal is visible in Watch" true: a
// caller blocked on Await for a task held by the budget got no journal row at
// all and had nothing to wake on. It is deduped per complete reason per
// attempt, so a refusal that persists is one event and not one per cycle.
func (s *Store) Hold(now time.Time, id string, werr *fabricv0.Error) error {
	js, err := errJSON(werr)
	if err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var attempt int64
	// Deduped on the whole reason, not on the code. max_running and an
	// exhausted quota are both ADMISSION_REJECTED, so on the code alone a task
	// held first because the queue was full kept "at max_running" forever once
	// the quota became the real blocker — an operator raises max_running,
	// nothing changes, and the row still says why it did not. The message is
	// stable while the world is (it names the quota and what is reserved
	// against it), so this is not the per-cycle write storm the code-only
	// predicate replaced.
	err = tx.QueryRow(`UPDATE tasks SET error_json=?1, updated_at=?2
		WHERE task_id=?3 AND state='pending'
		  AND (error_json IS NULL OR error_json IS NOT ?1)
		RETURNING attempt`, js, ms(now), id).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		// Not pending any more, or already carrying this exact refusal.
		return nil
	}
	if err != nil {
		return err
	}
	if err := appendEvent(tx, id, now, 0, "HELD", canonObj("code", werr.GetCode()),
		holdDedupe("hold", id, attempt, js)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

// HoldEligible records a placement-time refusal without moving an admitted
// task backwards. Admission and placement both use a per-node quota view, but
// the world can change between their snapshots. Lease clears the reason when a
// candidate later fits.
func (s *Store) HoldEligible(now time.Time, id string, werr *fabricv0.Error) error {
	js, err := errJSON(werr)
	if err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var attempt int64
	err = tx.QueryRow(`UPDATE tasks SET error_json=?1, updated_at=?2
		WHERE task_id=?3 AND state='eligible'
		  AND (error_json IS NULL OR error_json IS NOT ?1)
		RETURNING attempt`, js, ms(now), id).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := appendEvent(tx, id, now, 0, "HELD", canonObj("code", werr.GetCode()),
		holdDedupe("place-hold", id, attempt, js)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

// AppendRunEvent is §17 row 5's journal seam (NORTHSTAR.md, single truth):
// the fenced append an agent runtime (agentd on fabric) uses to write a run's
// semantic events into its task's ledger. It is the same one-tx discipline as
// every other statement — the row is touched only by the lease holder at its
// current epoch, then the event lands with gapless SQL-assigned seq and an
// idempotent dedupe key — so agentd's vocabulary (RUN_STARTED,
// LLM_CALL_COMPLETED, TOOL_CALL_*, CONFIRMATION_*) and per-run keys
// (llm:<step>, tool:<step>:<id>, approval:<requestID>) ride task_events
// unmodified. The per-run key scoping is the point: a resume after a node
// change is a new attempt at a new epoch, and the successor must replay (and
// dedupe against) the rows the predecessor wrote — an approval decision keyed
// by the agentd requestID survives the epoch change, where fabric's own
// per-attempt keys would not.
func (s *Store) AppendRunEvent(now time.Time, id string, epoch uint64, worker, typ, payload, dedupeKey string) error {
	return s.fenced(now, id, epoch, typ, payload, dedupeKey, func(tx sqlTransaction) (sql.Result, error) {
		return tx.Exec(`UPDATE tasks SET updated_at=?
			WHERE task_id=? AND lease_epoch=? AND lease_owner=? AND state IN ('leased','running') AND lease_until>?`,
			ms(now), id, epoch, worker, ms(now))
	})
}

// Block is §14's approval gate at handler level: leased|running → blocked,
// fenced on {task_id, lease_epoch, lease_owner} like every other worker-driven
// statement. A handler that discovers mid-run that *this* call needs a human
// (fabric.RequireApproval) is taking its own task out of the running set, and
// only the lease holder may.
//
// It releases the reservation: §14's "nothing holds VRAM while a human thinks".
// The release is the state change — Reserved() sums reserved_json over
// state IN ('leased','running') only, so a blocked row stops counting the
// moment it moves. Nulling the column and the lease alongside it is what every
// other release path does (COMMIT, FAIL, REAP, CANCEL) and it is why the reaper
// cannot later find this row expired and park it a second time.
//
// attempt is NOT advanced. The human is being asked about the attempt that ran,
// and Resume sends the row back to eligible for a fresh lease; charging an
// attempt for a question would spend max_attempts on approvals.
//
// The journal row carries §14's own key, "approval-req:<task>:<attempt>", the
// same one the Submit-time gate writes — so Resume's answer ("approval:<id>:
// <attempt>", §21) matches the question whichever gate asked it, and a handler
// that calls RequireApproval twice in one attempt parks once.
func (s *Store) Block(now time.Time, id string, epoch uint64, worker, reason string) error {
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var attempt int64
	err = tx.QueryRow(`UPDATE tasks
		SET state='blocked', block_reason=?4,
		    lease_owner=NULL, lease_node='', lease_until=NULL, reserved_json=NULL, updated_at=?1
		WHERE task_id=?2 AND lease_epoch=?3 AND lease_owner=?5
		  AND state IN ('leased','running') AND lease_until>?1
		RETURNING attempt`, ms(now), id, epoch, reason, worker).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if err := appendEvent(tx, id, now, epoch, "BLOCKED", canonObj("reason", reason),
		"approval-req:"+id+":"+strconv.FormatInt(attempt, 10)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

// Resume is §5.1's blocked --approve/resume--> eligible edge, and §14's
// approval answer. Without it `blocked` is a hole in the state machine: the
// reaper parks every interrupted non-idempotent task there and nothing in the
// process can ever take one out again, so "a human can still resume it" was a
// comment rather than a code path.
//
// A task that has already been leased goes straight to eligible, as §5.1 draws
// it, not back through pending: the queue admitted it and charged its estimate
// already, and a human saying "yes, run it" is a decision about this task, not
// a request to re-argue the queue's admission for it.
//
// A task that has never been leased has never been through admission either —
// that is §14's approval gate, which blocks at Submit — so it goes to pending
// and is admitted like any other. lease_epoch is what tells the two apart: it
// is minted by LEASE and never reset, so 0 means "no attempt of this task has
// ever run". Sending an approval-gated task straight to eligible would let a
// human's yes carry it past the queue's quota and its budget, which are limits
// on the fabric's capacity, not on the human's authority.
//
// Not fenced on the lease: the lease that produced the block is gone by
// definition. The state predicate is the fence — two approvals of the same
// task move it once, and the second gets ErrNotFound.
//
// §B.3.3's decision-time principal check is optional and parameter-passed:
// caller, when given, is the Tier-1 identity of whoever invoked this decision
// (until Tier 1 exists, the store/CLI caller states who it is). A caller that
// is neither the task's principal (tasks.principal) nor an operator is refused
// ErrUnauthorized and the denial is journaled as an UNAUTHORIZED task_events
// row carrying the run principal. No caller means PrincipalCoordinator, the v0
// operator: today's principal-less verb, unchanged.
func (s *Store) Resume(now time.Time, id string, caller ...string) error {
	return s.unblock(now, id, callerOrCoordinator(caller), "resume", `UPDATE tasks
		SET state = CASE WHEN lease_epoch=0 THEN 'pending' ELSE 'eligible' END,
		    block_reason=NULL, error_json=NULL, updated_at=?1
		WHERE task_id=?2 AND state='blocked' RETURNING lease_epoch, attempt`,
		"RESUMED", "", "approval:"+id, ms(now), id)
}

// Reject is §5.1's blocked --reject--> failed edge: the human said no. The
// recorded code is CANCELLED — §4.2 has no "a person refused it" member, and of
// the thirteen that is the one that means a decision, not a fault, ended this
// task. The state is failed rather than cancelled because §5.1 says so:
// cancelled is the caller withdrawing, this is the approval being denied.
//
// caller is §B.3.3's optional principal, as on Resume.
func (s *Store) Reject(now time.Time, id, reason string, caller ...string) error {
	js, err := errJSON(&fabricv0.Error{Code: "CANCELLED", Message: "rejected: " + reason})
	if err != nil {
		return err
	}
	return s.unblock(now, id, callerOrCoordinator(caller), "reject", `UPDATE tasks SET state='failed', finalized_at=?1, error_json=?3,
		block_reason=NULL, updated_at=?1 WHERE task_id=?2 AND state='blocked' RETURNING lease_epoch, attempt`,
		"FAILED", `{"code":"CANCELLED","reason":"rejected"}`, "reject:"+id, ms(now), id, js)
}

// callerOrCoordinator resolves Resume/Reject's optional caller argument: absent
// (or empty) means the caller did not state an identity, which is the v0
// operator acting on its own ledger — PrincipalCoordinator.
func callerOrCoordinator(caller []string) string {
	if len(caller) > 0 && caller[0] != "" {
		return caller[0]
	}
	return PrincipalCoordinator
}

// authorizeDecision is §B.3.3's decision-time principal check, run before a
// blocked task is moved. caller must be the task's principal or an operator;
// anything else is refused ErrUnauthorized, with the denial journaled as an
// UNAUTHORIZED row carrying the run principal (the C1 journal records the
// probe, which is the §9.4 point). The check reads the row off the read pool
// and never touches state: principal is written once at Submit and immutable,
// so there is nothing to race — the state guard inside unblock stays the fence
// for the move itself.
func (s *Store) authorizeDecision(now time.Time, id, op, caller string) error {
	var (
		principal string
		epoch     uint64
	)
	err := s.r.QueryRow(`SELECT COALESCE(principal,''), lease_epoch FROM tasks WHERE task_id=?`, id).
		Scan(&principal, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if caller == principal || caller == PrincipalCoordinator {
		return nil
	}
	payload, err := CanonJSON(map[string]string{
		"op":               op,
		"caller_principal": caller,
		"run_principal":    principal,
	})
	if err != nil {
		return err
	}
	// The journal write is the point: an intruder's probe must leave a row
	// even though nothing moved. Its failure is louder than the refusal it
	// accompanies — the C1 journal just lost the evidence — so it surfaces.
	if err := s.AppendUnauthorized(now, id, epoch, payload); err != nil {
		return err
	}
	return ErrUnauthorized
}

// unblock is the shared body of Resume and Reject: the §B.3.3 principal check,
// one UPDATE guarded on state='blocked', its journal row, and ErrNotFound when
// the row was not blocked. Two copies of that would be two places for the guard
// to drift.
//
// stmt must RETURNING lease_epoch, attempt, and keyPrefix is completed with
// that attempt. A task can be blocked more than once — the reaper parks every
// interrupted non-idempotent attempt (§5.3) — so a key of "approval:<id>"
// alone made the second human decision on the same task a no-op against the
// ON CONFLICT DO NOTHING in appendEvent: the row moved and nothing in Watch
// ever said so. §14's own request key is already scoped this way
// ("approval-req:<id>:<attempt>"), and the answer has to match the question.
func (s *Store) unblock(now time.Time, id, caller, op, stmt, evType, payload, keyPrefix string, args ...any) error {
	if err := s.authorizeDecision(now, id, op, caller); err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch uint64
	var attempt int64
	err = tx.QueryRow(stmt, args...).Scan(&epoch, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if err := appendEvent(tx, id, now, epoch, evType, payload,
		keyPrefix+":"+strconv.FormatInt(attempt, 10)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

// ---- §7 queue mechanics --------------------------------------------------

// stride is Temporal's constant; pass advances by stride*cost/weight per
// dispatch, so the queue with the lowest pass is the one least served relative
// to its weight.
const stride = 1 << 20

// Pick is the live, under-limit queue with the smallest pass. It returns "" when
// nothing is dispatchable.
//
// "Under limit" is max_running counted over leased+running, evaluated in SQL so
// the count and the choice cannot disagree. The quota check is the caller's
// (§8's cycle derives free capacity from reserved_json), because a Resources
// comparison is not expressible here.
func (s *Store) Pick(skip map[string]bool) (string, error) {
	rows, err := s.r.Query(`SELECT queue_id FROM queues q
		WHERE EXISTS (SELECT 1 FROM tasks WHERE queue_id=q.queue_id AND state='eligible')
		  AND (q.max_running IS NULL OR
		       (SELECT COUNT(*) FROM tasks WHERE queue_id=q.queue_id AND state IN ('leased','running')) < q.max_running)
		ORDER BY pass, queue_id`)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return "", err
		}
		if !skip[id] {
			return id, nil
		}
	}
	return "", rows.Err()
}

// Promote advances a queue's pass after a dispatch.
//
// ponytail: cost = 1 (count-weighted), per §7. Set cost = reserved vram_bytes /
// GiB when batch starves agents off the GPU; that is dominant-resource fairness
// with no new column.
func (s *Store) Promote(queue string, cost float64) error {
	_, err := s.exec(`UPDATE queues SET pass = pass + (?*?)/weight WHERE queue_id=?`, float64(stride), cost, queue)
	return err
}

// Counts returns leased+running, eligible and pending for one queue (§7).
//
// eligible is counted because admission has to charge it against max_running:
// an already-eligible task is a dispatch the very next cycle will make, and
// admitting against running alone would move the whole backlog to eligible on
// the first cycle and make the quota and budget checks meaningless.
func (s *Store) Counts(queue string) (active, eligible, pending int64, err error) {
	err = s.r.QueryRow(`SELECT
		  (SELECT COUNT(*) FROM tasks WHERE queue_id=?1 AND state IN ('leased','running')),
		  (SELECT COUNT(*) FROM tasks WHERE queue_id=?1 AND state='eligible'),
		  (SELECT COUNT(*) FROM tasks WHERE queue_id=?1 AND state='pending')`, queue).Scan(&active, &eligible, &pending)
	return
}

// RunningByWorker counts leased+running tasks per worker, for §8's load term.
func (s *Store) RunningByWorker() (map[string]int64, error) {
	rows, err := s.r.Query(`SELECT lease_owner, COUNT(*) FROM tasks
		WHERE state IN ('leased','running') AND lease_owner IS NOT NULL GROUP BY lease_owner`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var w string
		var n int64
		if err := rows.Scan(&w, &n); err != nil {
			return nil, err
		}
		out[w] = n
	}
	return out, rows.Err()
}

// RunningByNode is RunningByWorker's answer to the question placement and the
// scrape surface actually ask. It counts on lease_node — the physical machine
// frozen on the row at lease time — rather than on lease_owner, because a
// worker id is <node>.<boot_id> and a machine that restarts mid-batch would
// otherwise appear as two. A row leased before the column existed falls back
// to the owner rather than being dropped: it reads as a worker id for the one
// lease TTL it takes such a row to finalize or expire.
func (s *Store) RunningByNode() (map[string]int64, error) {
	rows, err := s.r.Query(`SELECT COALESCE(NULLIF(lease_node,''), lease_owner), COUNT(*)
		FROM tasks WHERE state IN ('leased','running') AND lease_owner IS NOT NULL GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var node string
		var n int64
		if err := rows.Scan(&node, &n); err != nil {
			return nil, err
		}
		out[node] = n
	}
	return out, rows.Err()
}

// TasksByQueueState is the whole ledger in one GROUP BY: outer key queue, inner
// key state. One query rather than Counts per queue because the scrape wants
// every state, including the three Counts does not return (blocked, and the
// finalized pair), and because both label sets are bounded by the schema —
// queues are seeded and state carries a CHECK — so this cannot grow a series
// count no matter what is submitted.
func (s *Store) TasksByQueueState() (map[string]map[string]int64, error) {
	rows, err := s.r.Query(`SELECT queue_id, state, COUNT(*) FROM tasks GROUP BY queue_id, state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var q, st string
		var n int64
		if err := rows.Scan(&q, &st, &n); err != nil {
			return nil, err
		}
		if out[q] == nil {
			out[q] = map[string]int64{}
		}
		out[q][st] = n
	}
	return out, rows.Err()
}

// Reserved sums reserved_json over every leased/running task in the cell, not
// just one queue's. It is recomputed every cycle and never cached: an in-memory
// "assumed" reservation with its own expiry is the Kubernetes bug (#106361)
// that double-booked nodes.
//
// This aggregate remains useful for diagnostics. Scheduling quotas are checked
// per candidate node via ReservedByWorker: `vram_bytes: 24 GB` describes one
// physical card, not an imaginary 24 GB shared across every card in the cell.
func (s *Store) Reserved() (map[string]int64, error) {
	return s.sum("reserved_json", `WHERE state IN ('leased','running') AND reserved_json IS NOT NULL`)
}

// EligibleRequires sums requires_json over EVERY eligible row. §7's quota is
// charged against admitted-but-unplaced work too — an eligible task is a
// dispatch already committed to — and summing only the page admission happens
// to read would let a backlog longer than one batch admit past the quota,
// silently, on exactly the queues busy enough to have one. Scheduling now
// seeds bounded eligible rows into a per-node view; this aggregate remains a
// diagnostic compatibility helper.
func (s *Store) EligibleRequires() (map[string]int64, error) {
	return s.sum("requires_json", `WHERE state='eligible'`)
}

// ReservedByWorker is the same sum per worker: the coordinator's view of what
// each worker's ledger holds. The worker's own ledger is still authoritative
// (§8.3) — this may be one heartbeat stale, which is why the ACK is the
// reservation and not this.
func (s *Store) ReservedByWorker() (map[string]map[string]int64, error) {
	rows, err := s.r.Query(`SELECT lease_owner, reserved_json FROM tasks
		WHERE state IN ('leased','running') AND lease_owner IS NOT NULL AND reserved_json IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var owner, js string
		if err := rows.Scan(&owner, &js); err != nil {
			return nil, err
		}
		r, err := unmarshalRes(js)
		if err != nil {
			return nil, err
		}
		if out[owner] == nil {
			out[owner] = map[string]int64{}
		}
		for k, v := range r {
			if out[owner][k] < 0 || v < 0 || v > int64(^uint64(0)>>1)-out[owner][k] {
				return nil, fmt.Errorf("fabric/store: reserved resource %q overflows int64", k)
			}
			out[owner][k] += v
		}
	}
	return out, rows.Err()
}

// ReservedByNode is the physical-host view of active reservations. Prefer the
// node frozen at lease time; if an older row has no lease_node, use the live
// worker advert, and finally the worker id as a conservative diagnostic key.
// The first term is what keeps a worker-row deletion from making a live lease
// disappear from node quota accounting.
func (s *Store) ReservedByNode() (map[string]map[string]int64, error) {
	rows, err := s.r.Query(`SELECT COALESCE(NULLIF(t.lease_node,''), NULLIF(w.node,''), t.lease_owner), t.reserved_json
		FROM tasks t LEFT JOIN workers w ON w.worker_id=t.lease_owner
		WHERE t.state IN ('leased','running') AND t.lease_owner IS NOT NULL AND t.reserved_json IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var node, js string
		if err := rows.Scan(&node, &js); err != nil {
			return nil, err
		}
		r, err := unmarshalRes(js)
		if err != nil {
			return nil, err
		}
		if out[node] == nil {
			out[node] = map[string]int64{}
		}
		for k, v := range r {
			if out[node][k] < 0 || v < 0 || v > int64(^uint64(0)>>1)-out[node][k] {
				return nil, fmt.Errorf("fabric/store: reserved resource %q overflows int64", k)
			}
			out[node][k] += v
		}
	}
	return out, rows.Err()
}

// sum adds up one Resources column over the rows a predicate selects. col is
// this package's own literal, never caller input.
func (s *Store) sum(col, where string, args ...any) (map[string]int64, error) {
	rows, err := s.r.Query(`SELECT `+col+` FROM tasks `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var js string
		if err := rows.Scan(&js); err != nil {
			return nil, err
		}
		r, err := unmarshalRes(js)
		if err != nil {
			return nil, err
		}
		for k, v := range r {
			if out[k] < 0 || v < 0 || v > int64(^uint64(0)>>1)-out[k] {
				return nil, fmt.Errorf("fabric/store: resource sum %q overflows int64", k)
			}
			out[k] += v
		}
	}
	return out, rows.Err()
}

// Spend is §8.5's budget window: it rolls the window when it has elapsed, then
// admits the estimate if it fits. ok=false leaves the counter untouched and
// reports how long until the window resets, which is BUDGET_EXCEEDED's
// RetryAfter.
func (s *Store) Spend(now time.Time, queue string, micro int64) (ok bool, retryAfter time.Duration, err error) {
	if micro < 0 {
		return false, 0, errors.New("fabric/store: budget spend cannot be negative")
	}
	tx, err := s.begin()
	if err != nil {
		return false, 0, err
	}
	defer tx.Rollback()
	ok, retryAfter, _, err = spendTx(tx, now, queue, micro)
	if err != nil {
		return false, 0, err
	}
	return ok, retryAfter, tx.Commit()
}

// SpendTask atomically charges the exact budget window a pending task enters.
// Repeated calls are idempotent, and a task that has already moved is treated
// as uncharged so the following Admit can simply observe that it lost the race.
func (s *Store) SpendTask(now time.Time, id string) (ok bool, retryAfter time.Duration, err error) {
	tx, err := s.begin()
	if err != nil {
		return false, 0, err
	}
	defer tx.Rollback()
	var queue, state string
	var estimate, attempt int64
	var charged sql.NullInt64
	if err = tx.QueryRow(`SELECT queue_id, state, est_cost_micro, attempt, charged_window_at
		FROM tasks WHERE task_id=?`, id).Scan(&queue, &state, &estimate, &attempt, &charged); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, 0, ErrNotFound
		}
		return false, 0, err
	}
	if state != "pending" || attempt != 0 || charged.Valid {
		return true, 0, tx.Commit()
	}
	ok, retryAfter, windowStart, err := spendTx(tx, now, queue, estimate)
	if err != nil || !ok {
		if err != nil {
			return false, 0, err
		}
		return false, retryAfter, tx.Commit()
	}
	if windowStart.Valid {
		if _, err = tx.Exec(`UPDATE tasks SET charged_window_at=? WHERE task_id=? AND state='pending' AND attempt=0`,
			windowStart.Int64, id); err != nil {
			return false, 0, err
		}
	}
	return true, 0, tx.Commit()
}

// spendTx updates one queue inside the caller's write transaction and returns
// the identity of the budget window that received the charge. A queue without
// a budget has no window identity and is always accepted.
func spendTx(tx sqlTransaction, now time.Time, queue string, micro int64) (ok bool, retryAfter time.Duration, windowStart sql.NullInt64, err error) {
	if micro < 0 {
		return false, 0, windowStart, errors.New("fabric/store: budget spend cannot be negative")
	}
	var budget, window, started sql.NullInt64
	var spent int64
	if err = tx.QueryRow(`SELECT budget_micro, budget_window_ms, spent_micro, window_started_at
		FROM queues WHERE queue_id=?`, queue).Scan(&budget, &window, &spent, &started); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, 0, windowStart, ErrNotFound
		}
		return false, 0, windowStart, err
	}
	if !budget.Valid {
		return true, 0, windowStart, nil
	}
	// Roll the window. ponytail: one counter per queue, reset when the window
	// elapses. A sliding window is for the day a burst at the window edge shows
	// up in the bill.
	nowMS := ms(now)
	if window.Valid && (!started.Valid || budgetWindowElapsed(nowMS, started.Int64, window.Int64)) {
		spent, started = 0, sql.NullInt64{Int64: ms(now), Valid: true}
	}
	if !started.Valid {
		started = sql.NullInt64{Int64: ms(now), Valid: true}
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if spent < 0 || budget.Int64 < 0 || micro > maxInt64-spent {
		return false, 0, windowStart, errors.New("fabric/store: budget counter is negative or overflows int64")
	}
	next := spent + micro
	if next > budget.Int64 {
		if window.Valid && started.Valid {
			retryAfter = budgetRetryAfter(nowMS, started.Int64, window.Int64)
		}
		// The roll still commits: the window moved even though this task did
		// not fit, and losing that would restart the window on the next call.
		if _, err = tx.Exec(`UPDATE queues SET spent_micro=?, window_started_at=? WHERE queue_id=?`,
			spent, started, queue); err != nil {
			return false, 0, windowStart, err
		}
		return false, retryAfter, started, nil
	}
	if _, err = tx.Exec(`UPDATE queues SET spent_micro=?, window_started_at=? WHERE queue_id=?`,
		next, started, queue); err != nil {
		return false, 0, windowStart, err
	}
	return true, 0, started, nil
}

func budgetWindowElapsed(nowMS, startedMS, windowMS int64) bool {
	if windowMS <= 0 || nowMS < startedMS {
		return false
	}
	// Unsigned subtraction is exact for ordered int64 operands even when the
	// mathematical difference is larger than MaxInt64.
	return uint64(nowMS)-uint64(startedMS) >= uint64(windowMS)
}

func budgetRetryAfter(nowMS, startedMS, windowMS int64) time.Duration {
	if windowMS <= 0 || budgetWindowElapsed(nowMS, startedMS, windowMS) {
		return 0
	}
	remaining := uint64(windowMS)
	if nowMS >= startedMS {
		remaining -= uint64(nowMS) - uint64(startedMS)
	}
	if remaining > uint64(MaxBudgetWindowMS) {
		remaining = uint64(MaxBudgetWindowMS)
	}
	return time.Duration(remaining) * time.Millisecond
}

// correctCostTx replaces one task's estimate with the reported actual in the
// same budget window. The CASE orders subtraction before addition and checks
// the remaining headroom, so two valid int64 operands cannot make SQLite
// promote an overflowing sum to REAL and poison the integer counter.
func correctCostTx(tx sqlTransaction, id string, cost int64) error {
	if cost < 0 {
		return errors.New("fabric/store: actual task cost cannot be negative")
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	_, err := tx.Exec(`UPDATE queues SET spent_micro = CASE
		WHEN spent_micro <= (SELECT est_cost_micro FROM tasks WHERE task_id=?2) THEN ?1
		WHEN ?1 > ?3 - (spent_micro - (SELECT est_cost_micro FROM tasks WHERE task_id=?2)) THEN ?3
		ELSE spent_micro - (SELECT est_cost_micro FROM tasks WHERE task_id=?2) + ?1 END
		WHERE queue_id = (SELECT queue_id FROM tasks WHERE task_id=?2)
		  AND window_started_at = (SELECT charged_window_at FROM tasks WHERE task_id=?2)
		  AND (SELECT charged_window_at FROM tasks WHERE task_id=?2) IS NOT NULL`,
		cost, id, maxInt64)
	return err
}

// RefundTask returns a never-started task's estimate only to the same budget
// window that was charged. If that window has already rolled, the old charge
// has already disappeared and the current window must not receive a credit.
func (s *Store) RefundTask(id string) error {
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`UPDATE queues SET spent_micro=MAX(0, spent_micro-
		(SELECT est_cost_micro FROM tasks WHERE task_id=?1))
		WHERE queue_id=(SELECT queue_id FROM tasks WHERE task_id=?1 AND attempt=0)
		  AND window_started_at=(SELECT charged_window_at FROM tasks WHERE task_id=?1)
		  AND (SELECT charged_window_at FROM tasks WHERE task_id=?1) IS NOT NULL`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE tasks SET charged_window_at=NULL WHERE task_id=? AND attempt=0`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// Refund gives an estimate back to the window. Spend is charged before ADMIT
// because a task must not become eligible on a budget it did not get, and the
// ADMIT can still fail — a cancel that landed in between. Without this the
// queue is billed for work that never ran, and after enough of them the window
// refuses tasks it has the money for.
func (s *Store) Refund(queue string, micro int64) error {
	if micro < 0 {
		return errors.New("fabric/store: budget refund cannot be negative")
	}
	if micro == 0 {
		return nil
	}
	_, err := s.exec(`UPDATE queues SET spent_micro=MAX(0, spent_micro-?) WHERE queue_id=?`, micro, queue)
	return err
}

// ExpireDeadlines finalizes tasks whose §4 Deadline passed before they ran.
// Without it a deadline is a field nothing reads: the task sits pending
// forever, holds its queue's max_pending, and its caller waits out its own
// context instead of being told the fabric gave up.
//
// `blocked` is in the set with pending and eligible. A task parked by §14's
// gate is waiting for a human, and a human who has not answered by the
// deadline is exactly the case a deadline exists for — leaving it out meant a
// dangerous verb with a two-minute deadline waited for an approval forever.
// Nothing is refunded for it: the refund below is for tasks admission charged,
// and an approval-gated task is blocked before it is ever admitted.
//
// ponytail: only non-running states. A deadline that passes mid-flight is left
// to the lease — killing a running attempt needs the cancel round trip, and
// §5.1 already has one owner for that (Cancel).
func (s *Store) ExpireDeadlines(now time.Time) ([]string, error) {
	tx, err := s.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	js, err := errJSON(&fabricv0.Error{
		Code: "TIMEOUT", Message: "deadline passed before the task ran",
		Hint: "raise Deadline or the queue's throughput",
	})
	if err != nil {
		return nil, err
	}
	// Same refund as Cancel, for the same reason and on the same predicate:
	// every eligible, never-started task about to be finalized here was charged
	// at admission and will not run.
	if _, err = tx.Exec(`UPDATE queues SET spent_micro = MAX(0, spent_micro - COALESCE(
		  (SELECT SUM(est_cost_micro) FROM tasks WHERE queue_id=queues.queue_id
		   AND deadline IS NOT NULL AND deadline < ?1 AND state IN ('pending','eligible') AND attempt=0
		   AND charged_window_at=queues.window_started_at), 0))`,
		ms(now)); err != nil {
		return nil, err
	}
	rows, err := tx.Query(`UPDATE tasks
		SET state='cancelled', finalized_at=?1, error_json=?2, lease_owner=NULL, lease_node='', lease_until=NULL,
		    reserved_json=NULL, charged_window_at=NULL, updated_at=?1
		WHERE deadline IS NOT NULL AND deadline < ?1 AND state IN ('pending','eligible','blocked')
		RETURNING task_id, lease_epoch`, ms(now), js)
	if err != nil {
		return nil, err
	}
	type row struct {
		id    string
		epoch uint64
	}
	var expired []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.epoch); err != nil {
			rows.Close()
			return nil, err
		}
		expired = append(expired, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(expired) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(expired))
	for _, r := range expired {
		if err := appendEvent(tx, r.id, now, r.epoch, "CANCELLED",
			`{"code":"TIMEOUT","reason":"deadline"}`, dedupe("deadline", r.id, r.epoch)); err != nil {
			return nil, err
		}
		ids = append(ids, r.id)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.notify()
	return ids, nil
}

// ---- selection -----------------------------------------------------------

// Pending returns admission candidates for a queue, in §7's order:
// priority DESC, not_before, created_at — strict priority tiers first.
func (s *Store) Pending(now time.Time, queue string, limit int) ([]*Task, error) {
	return s.list(`WHERE state='pending' AND queue_id=? AND (not_before IS NULL OR not_before<=?)
		ORDER BY priority DESC, not_before, created_at LIMIT ?`, queue, ms(now), limit)
}

// Eligible returns placement candidates for a queue, same order.
func (s *Store) Eligible(queue string, limit int) ([]*Task, error) {
	return s.list(`WHERE state='eligible' AND queue_id=? ORDER BY priority DESC, not_before, created_at LIMIT ?`,
		queue, limit)
}

// Blocked returns the tasks waiting on a human (§14), oldest first — the queue
// an operator actually works through. Ordered by creation rather than priority
// because an approval is answered in the order it was asked for, not in the
// order the scheduler would have run them.
func (s *Store) Blocked(limit int) ([]*Task, error) {
	return s.list(`WHERE state='blocked' ORDER BY created_at LIMIT ?`, limit)
}

// Finalized returns tasks that reached a terminal state after the cursor
// (finalizedMS, afterID), oldest first. It exists for the tape forwarder, which
// needs a total order it can resume from: finalized_at alone is milliseconds and
// two tasks finishing in the same millisecond is ordinary, so the task id breaks
// the tie and the pair is the cursor. Ordering by anything mutable — updated_at,
// state — would let a row move behind a cursor that had already passed it.
//
// Terminal means finalized_at is set, which §5.2's CHECK ties to exactly
// succeeded, failed and cancelled. `blocked` is deliberately absent: it has
// finalized_at NULL because a human can still release it, and a forwarder that
// treated it as an outcome would report a task as over while it is waiting.
func (s *Store) Finalized(finalizedMS int64, afterID string, limit int) ([]*Task, error) {
	return s.list(`WHERE finalized_at IS NOT NULL AND (finalized_at>? OR (finalized_at=? AND task_id>?))
		ORDER BY finalized_at, task_id LIMIT ?`, finalizedMS, finalizedMS, afterID, limit)
}

func (s *Store) list(where string, args ...any) ([]*Task, error) {
	rows, err := s.r.Query(`SELECT `+taskCols+` FROM tasks `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ---- plumbing ------------------------------------------------------------

// fenced runs one of §5.3's UPDATEs plus its journal row in a single
// transaction, and turns "not exactly one row" into ErrLeaseLost. Nothing else
// in this package decides what the fence means.
func (s *Store) fenced(now time.Time, id string, epoch uint64, evType, payload, dedupeKey string,
	stmt func(sqlTransaction) (sql.Result, error)) error {
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := stmt(tx)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLeaseLost
	}
	if err := appendEvent(tx, id, now, epoch, evType, payload, dedupeKey); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}

func errJSON(e *fabricv0.Error) (any, error) {
	if e == nil {
		return nil, nil
	}
	c, err := CanonJSON(e)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func dedupe(kind, id string, epoch uint64) string {
	return kind + ":" + id + ":" + strconv.FormatUint(epoch, 10)
}

// holdDedupe keys one refusal by a bounded digest of its complete persisted
// error, not just its code. Error messages carry the changing admission fact
// (for example the node and reservation that made a quota unavailable), while
// the fixed-size digest keeps untrusted reason text from overflowing the event
// metadata bound.
func holdDedupe(kind, id string, attempt int64, reason any) string {
	text, _ := reason.(string)
	sum := blake3.Sum256([]byte(text))
	return kind + ":" + id + ":" + strconv.FormatInt(attempt, 10) + ":" + fmt.Sprintf("%x", sum[:16])
}
