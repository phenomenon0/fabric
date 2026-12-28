package sched

// On-node session binding (journey-7A seed; grand-plan §5 Phase 6 amended
// scope, contracts node-job-manifest + stream-session fixtures): an on-node
// inference job binds the camera feed of its source node. This module is the
// coordinator-level half of that binding: a durable session manifest naming
// the job, the required source node/generation, the compute reservation and
// every bound I/O consumer; fenced leases per bound resource issued through
// the store authority (schema rev 3) BEFORE the job may start; a Start gate
// that refuses partial activation; teardown that releases every hold; and the
// inference-rights scope rule (consuming a feed never implies raw export /
// persist / broadcast). Camera feeds are fakes in tests; no device I/O here.

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// Manifest journal event types appended to the job task's run journal (open
// type column; read-only store usage via the fenced AppendRunEvent seam once
// the job holds a lease).
const (
	OnNodeManifestEvent = "ONNODE.MANIFEST"
	OnNodeTeardownEvent = "ONNODE.TEARDOWN"
	OnNodeRejectedEvent = "ONNODE.REJECTED"
	OnNodePhaseEvent    = "ONNODE.PHASE"
	// OnNodeRestoreEvent is the best-effort audit note a coordinator writes
	// when it restores a bound session from the journaled manifest at start
	// and finds the binding set already incomplete (FNDW10-01): some required
	// binding lease is gone or no longer held. The session is registered all
	// the same so the on-Start gate refuses its job and teardown can finish
	// cleanup; this row records why.
	OnNodeRestoreEvent = "ONNODE.RESTORE"
	onNodeDedupePrefix = "onnode:"
)

var (
	// ErrOnNodeIncomplete is the Start gate's refusal: a declared I/O binding
	// has no live fenced lease, so the job must not activate (partial
	// activation never happens; any holds already taken are released by
	// teardown).
	ErrOnNodeIncomplete = errors.New("fabric/sched: on-node session bindings are incomplete (a declared I/O binding has no fenced lease)")
	// ErrInferenceImpliesExport refuses a session whose consume-only inference
	// scope also claims raw export / persist / broadcast rights (fixture
	// ss-invalid-inference-implies-export, reason inference-implies-export):
	// those are separate graph edges and grants, never implied by consume.
	ErrInferenceImpliesExport = errors.New("fabric/sched: inference-implies-export: a consume-scoped on-node inference binding never authorizes raw export/persist/broadcast")
	// ErrOnNodeStaleGeneration invalidates a session whose source generation
	// changed: each phase re-verifies the current source generation against
	// the manifest before it may act.
	ErrOnNodeStaleGeneration = errors.New("fabric/sched: source generation changed; the on-node session is invalid")
	ErrOnNodeNotBound        = errors.New("fabric/sched: task is not an on-node session")
	// ErrOnNodeBindingConflict refuses a bind whose lease id collides with a
	// live lease this session did not itself issue (FNDW10-02), or a re-bind
	// of an already-bound session id with a different manifest than the one
	// journaled. Lease ids are exclusive per session and one manifest per
	// session id is durable (journal dedupe key), so neither collision may be
	// tolerated as "binding verified": a foreign held lease must never stand
	// in for this binding's own fence, and silently overwriting the registered
	// manifest would diverge the in-memory gate from the journaled record.
	ErrOnNodeBindingConflict = errors.New("fabric/sched: on-node binding conflicts with a live lease another binding holds, or with an already-bound different manifest")
	// ErrOnNodeSessionNotEstablished is the fail-closed refusal of a Start (or
	// a bind) when a possibly-bound session cannot be restored: the run
	// journal read failed, or a journaled ONNODE.MANIFEST row does not decode
	// / does not validate and no TEARDOWN proves the session closed (FNDW11-02).
	// Distinct from ErrOnNodeIncomplete: every binding lease may still be
	// held, but the session itself could not be established, so starting
	// unguarded is refused rather than silently allowed past a no-op gate.
	ErrOnNodeSessionNotEstablished = errors.New("fabric/sched: on-node session could not be established (restore failed)")
)

// OnNodeRole is the role of one bound resource.
type OnNodeRole string

const (
	OnNodeRoleCompute  OnNodeRole = "compute"
	OnNodeRoleCapture  OnNodeRole = "capture"
	OnNodeRoleConsumer OnNodeRole = "consumer"
)

// OnNodeBinding is one declared I/O binding of the session: a bound resource
// (camera capture feed, the compute reservation, the inference consumer) that
// must hold a fenced lease before the job starts and is released at teardown.
type OnNodeBinding struct {
	BindingID    string     `json:"binding_id"`
	Role         OnNodeRole `json:"role"`
	EntityID     string     `json:"entity_id"`
	CapabilityID string     `json:"capability_id"`
	LeaseID      string     `json:"lease_id"`
	Required     bool       `json:"required"`
	GrantIDs     []string   `json:"grant_ids,omitempty"`
}

// OnNodeManifest is the durable session manifest (journaled onto the job's run
// journal once the job is leased). Ops is the consumer-rights scope; implied
// export/persist/broadcast is rejected at validation.
type OnNodeManifest struct {
	SessionID        string   `json:"session_id"`
	JobID            string   `json:"job_id"`
	SourceNode       string   `json:"source_node"`
	SourceEntity     string   `json:"source_entity"`
	SourceGeneration string   `json:"source_generation"`
	ExpiresAtMS      int64    `json:"expires_at_ms"`
	Ops              []string `json:"ops"`
	// ImpliedRights mirrors the fixture consumers[].implied_rights: rights a
	// manifest claims without a separate grant edge. Consume-scoped inference
	// may never imply raw_export / persist / broadcast (CT05/CT25).
	ImpliedRights []string        `json:"implied_rights,omitempty"`
	Bindings      []OnNodeBinding `json:"bindings"`
	// RestoreFailed, when non-empty, carries why a journaled session could not
	// be restored (run-journal read failure, or a MANIFEST row that does not
	// decode/validate; FNDW11-02). Internal only: never serialized
	// (json "-"), never a bind input — the Start gate checks it first and
	// refuses with ErrOnNodeSessionNotEstablished instead of silently starting
	// unguarded past a no-op gate.
	RestoreFailed string `json:"-"`
}

// ValidateOnNodeManifest checks the manifest's frozen invariants without any
// store access: the binding set must be complete and node-coherent, and the
// consumer scope may never imply raw export / persist / broadcast.
func ValidateOnNodeManifest(m OnNodeManifest) error {
	if m.SessionID == "" || m.JobID == "" || m.SourceNode == "" || m.SourceEntity == "" ||
		m.SourceGeneration == "" || m.ExpiresAtMS <= 0 {
		return fmt.Errorf("%w: manifest requires session, job, source node/entity/generation and an expiry", ErrOnNodeIncomplete)
	}
	seen := map[string]bool{}
	for _, b := range m.Bindings {
		if !b.Required {
			continue // optional bindings may be absent; required ones decide activation
		}
		if b.BindingID == "" || b.LeaseID == "" || b.EntityID == "" || b.CapabilityID == "" {
			return fmt.Errorf("%w: required binding %q is missing id/lease/entity/capability", ErrOnNodeIncomplete, b.BindingID)
		}
		if seen[b.BindingID] {
			return fmt.Errorf("%w: duplicate binding %q", ErrOnNodeIncomplete, b.BindingID)
		}
		seen[b.BindingID] = true
		switch b.Role {
		case OnNodeRoleCapture:
			// The captured feed must live on the source node (hard pin;
			// mirrors the placement required-node fence).
			if !strings.HasPrefix(b.EntityID, m.SourceNode+".") && b.EntityID != m.SourceNode {
				return fmt.Errorf("%w: capture binding %q (%s) is not on the source node %s",
					ErrOnNodeIncomplete, b.BindingID, b.EntityID, m.SourceNode)
			}
		case OnNodeRoleCompute, OnNodeRoleConsumer:
		default:
			return fmt.Errorf("%w: binding %q has unknown role %q", ErrOnNodeIncomplete, b.BindingID, b.Role)
		}
	}
	// Inference rights: consume is the only op a feed-consumer binding carries;
	// raw export / persist / broadcast are never implied — neither as a claimed
	// op nor as an implied right (fixture ss-invalid-inference-implies-export).
	claimed := append([]string{}, m.Ops...)
	claimed = append(claimed, m.ImpliedRights...)
	for _, op := range claimed {
		if op == "raw_export" || op == "persist" || op == "broadcast" {
			return ErrInferenceImpliesExport
		}
	}
	return nil
}

// onNodeSession is the coordinator's live view of one bound session.
type onNodeSession struct {
	manifest OnNodeManifest
	// job holds the job's durable identity; the worker/epoch that fence the
	// journal appends come from the job row's current lease at append time.
	jobTaskID string
}

// onNodeSessions is coordinator state guarded by the coordinator's own
// lifecycle (all mutations are serialized on the coordinator goroutine via the
// serial lane). restored records that the eager boot restore (rev-5 seams:
// ListOnNodeSessions + ScanOnNodeSessionsFromJournal) has run once for this
// coordinator lifetime, so pre-restart sessions are in the registry from the
// first registry read onward without needing a Start. restoreMu serializes the
// once-restore across the entry points that can race on it (operator surface,
// status and the serialized cycle lane).
type onNodeSessions struct {
	mu        sync.Mutex
	sessions  map[string]*onNodeSession
	restoreMu sync.Mutex
	restored  bool
}

func (o *onNodeSessions) get(id string) (*onNodeSession, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, ok := o.sessions[id]
	return s, ok
}

func (o *onNodeSessions) put(id string, s *onNodeSession) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sessions == nil {
		o.sessions = map[string]*onNodeSession{}
	}
	o.sessions[id] = s
}

func (o *onNodeSessions) drop(id string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.sessions, id)
}

// BindOnNodeSession validates a manifest and, when issue holds, durably issues
// a fenced lease per REQUIRED binding through the store authority (each lease
// is a journaled row; a later Start re-verifies every binding is still held).
// It then journals the manifest onto the job's run journal (the job must
// already hold a lease so the fenced append lands), records the (task,
// session) state row as bound (rev-5 seams) and registers the session with the
// coordinator's Start gate.
//
// Idempotency is conditional (FNDW10-02). A session this coordinator already
// holds — bound here or restored from the journaled state rows / manifest at
// start — may only be re-bound with the identical manifest: that re-bind
// re-verifies every binding still holds and journals nothing new (the manifest
// row, its dedupe key and the bound state row already exist). A lease-id
// collision while the session is NOT already bound is decided row-based from
// the colliding lease (GetLease): a live row this session itself issued in a
// crashed partial bind (holder/capability/entity match) resumes the bind,
// while a live row held by any other binding is refused with
// ErrOnNodeBindingConflict; a released/revoked/expired row can never be
// re-verified and fails the held check below with the same ErrOnNodeIncomplete
// a torn-down session's re-bind gets. A terminal (torn-down/closed) state row
// under the session id is an internal invariant violation: the id may never be
// re-bound, and the refusal releases whatever this bind had just issued.
func (c *Coordinator) BindOnNodeSession(now time.Time, m OnNodeManifest, issue bool) error {
	if err := ValidateOnNodeManifest(m); err != nil {
		return err
	}
	// A drained node takes NO new work, and a session binding is new work on
	// that node even when the job lease predates the drain: the binding set is
	// exactly the resources the drain is closing. Refuse before any lease is
	// issued so a drain can never be lengthened by an after-the-fence bind.
	if c.drainingNode(m.SourceNode) {
		return fmt.Errorf("%w: source node %s is drained (Phase-8 drain); no new on-node sessions may bind to it", ErrOnNodeNotBound, m.SourceNode)
	}
	// Register every durable bound/restored session once per lifetime first
	// (rev-5 seams), then refresh this job's journal, so the idempotency rule
	// sees sessions bound before this coordinator started. A job journal that
	// cannot be read/established fails the bind closed (FNDW11-02): without it
	// the bind could not tell an existing identical session from a fresh one.
	c.ensureRestored(now)
	if err := c.rebuildSessionsForTask(now, m.JobID); err != nil {
		return fmt.Errorf("%w: %v", ErrOnNodeSessionNotEstablished, err)
	}
	if handled, err := c.rebindIfKnown(now, m); handled || err != nil {
		return err
	}
	// Issue each required binding's lease once. issued tracks the leases this
	// bind actually created, so a later invariant-violation refusal (a state
	// row that says this session id is terminal) can release them again
	// instead of leaking holds.
	var issued []string
	for _, b := range m.Bindings {
		if !b.Required {
			continue
		}
		if issue {
			want := store.Lease{
				LeaseID: b.LeaseID, EntityID: b.EntityID, CapabilityID: b.CapabilityID,
				HolderPrincipalID: "coordinator:" + m.SessionID, GrantIDs: b.GrantIDs,
				AuthorityTerm: 1, ResourceEpoch: 1, ExpiresAtMS: m.ExpiresAtMS,
			}
			err := c.st.IssueLease(now, want)
			if err != nil && !errors.Is(err, store.ErrLeaseConflict) {
				return fmt.Errorf("issue binding lease %s: %w", b.LeaseID, err)
			}
			if err == nil {
				issued = append(issued, b.LeaseID)
			}
			if errors.Is(err, store.ErrLeaseConflict) {
				// FNDW10-02: the tolerance is conditional — this session is not
				// registered (checked above), so a row already under the lease
				// id was not issued by this bind; the row-based compare
				// decides whether it is this session's own prior issuance
				// (crashed partial bind — resume) or a foreign holder's
				// (refuse).
				if rerr := c.conflictingLease(now, m, b, want); rerr != nil {
					return rerr
				}
			}
		}
		// Verify the binding's lease is actually held (fence before start).
		if _, _, held, err := c.st.ResolveLease(now, b.LeaseID); err != nil {
			return fmt.Errorf("resolve binding lease %s: %w", b.LeaseID, err)
		} else if !held {
			return fmt.Errorf("%w: binding %s lease %s is not held", ErrOnNodeIncomplete, b.BindingID, b.LeaseID)
		}
	}
	// Journal the manifest onto the job's run journal. The job must currently
	// hold a lease (its worker/epoch fence the append); before placement this
	// is the caller's ordering obligation, enforced here.
	job, err := c.st.Get(m.JobID)
	if err != nil {
		return fmt.Errorf("on-node session job: %w", err)
	}
	if job.LeaseOwner == "" || job.LeaseEpoch == 0 {
		return fmt.Errorf("%w: job %s is not leased; bind it after placement", ErrOnNodeIncomplete, m.JobID)
	}
	payload, err := store.CanonJSON(m)
	if err != nil {
		return err
	}
	dedupe := onNodeDedupePrefix + "manifest:" + m.SessionID
	if err := c.st.AppendRunEvent(now, m.JobID, job.LeaseEpoch, job.LeaseOwner,
		OnNodeManifestEvent, payload, dedupe); err != nil {
		return fmt.Errorf("journal on-node manifest: %w", err)
	}
	// Row-authoritative lifecycle (rev-5): the (task, session) row moves to
	// bound alongside the journaled manifest. A terminal row under this
	// session id means the id was already torn down/closed and is being
	// reused — an internal invariant violation: nothing may re-bind a
	// terminal session id. Release the leases this bind just issued so the
	// refusal leaves no held holds behind, and do not register the session.
	if err := c.st.RecordOnNodeSession(now, m.JobID, m.SessionID, store.OnNodeStateBound); err != nil {
		if errors.Is(err, store.ErrOnNodeSessionTransition) {
			c.releaseIssuedLeases(now, issued)
			return fmt.Errorf("%w: session %s is terminal in the store; a torn-down/closed session id may not be re-bound: %v",
				ErrOnNodeIncomplete, m.SessionID, err)
		}
		c.releaseIssuedLeases(now, issued)
		return fmt.Errorf("record on-node session bound: %w", err)
	}
	c.onnode.put(m.SessionID, &onNodeSession{manifest: m, jobTaskID: m.JobID})
	return nil
}

// releaseIssuedLeases releases the leases one bind created, best-effort, after
// the bind is refused post-issuance: already-released rows are terminal and
// skipped by the store, so this is exactly-once.
func (c *Coordinator) releaseIssuedLeases(now time.Time, leaseIDs []string) {
	for _, id := range leaseIDs {
		if err := c.st.ReleaseLease(now, id); err != nil {
			c.log.Error("fabric/sched: release leases after refused bind", "lease", id, "err", err)
		}
	}
}

// rebindIfKnown applies the FNDW10-02 idempotency rule when a session with
// m.SessionID is already known to this coordinator (registered in process or
// restored from the journaled manifest). handled reports whether the session
// was known: the identical manifest is an idempotent re-bind — re-verify every
// required binding still holds (never re-issue, never re-journal — the durable
// rows already exist) and continue as bound; a different manifest or a
// different job under the same session id is refused with
// ErrOnNodeBindingConflict (one manifest per session id is durable, so
// overwriting the registered view would silently diverge the in-memory gate
// from the journaled record).
func (c *Coordinator) rebindIfKnown(now time.Time, m OnNodeManifest) (handled bool, err error) {
	prev, ok := c.onnode.get(m.SessionID)
	if !ok {
		return false, nil
	}
	if prev.jobTaskID != m.JobID {
		return true, fmt.Errorf("%w: session %s is already bound to job %s, not %s",
			ErrOnNodeBindingConflict, m.SessionID, prev.jobTaskID, m.JobID)
	}
	prevJSON, err := store.CanonJSON(prev.manifest)
	if err != nil {
		return true, err
	}
	newJSON, err := store.CanonJSON(m)
	if err != nil {
		return true, err
	}
	if prevJSON != newJSON {
		return true, fmt.Errorf("%w: session %s is already bound with a different manifest than the one journaled",
			ErrOnNodeBindingConflict, m.SessionID)
	}
	if err := c.verifyBindingsHeld(now, m); err != nil {
		return true, err
	}
	return true, nil
}

// conflictingLease decides whether an ErrLeaseConflict during BindOnNodeSession
// may be tolerated. The session being bound is NOT yet registered (the caller
// checked), so a row already under the requested lease id was not issued by
// this bind; the full stored row (rev-5 GetLease: holder/capability/entity are
// columns) decides whose it is:
//
//   - not active or already expired → tolerated only so the caller's held
//     re-check refuses with ErrOnNodeIncomplete — a terminal lease can never
//     satisfy a re-verify, exactly like re-binding a torn-down session;
//   - active but entity/capability/holder differs from this binding, or its
//     fence is older than the lease this bind would issue → refused with
//     ErrOnNodeBindingConflict (a foreign held lease must never stand in for
//     this binding's own fence);
//   - active and this binding's own identity (entity, capability, holder
//     "coordinator:<session>" and fence all match) → tolerated: that row is
//     this session's own prior issuance from a bind that crashed between
//     issuing leases and journaling the manifest, so the bind resumes it.
//
// If the row is somehow absent (ErrLeaseNotFound), the read surface falls back
// to resolve + registry inference: a held row under an unregistered session
// can never be this binding's own, so it is refused.
func (c *Coordinator) conflictingLease(now time.Time, m OnNodeManifest, b OnNodeBinding, want store.Lease) error {
	row, err := c.st.GetLease(b.LeaseID)
	if err != nil {
		if !errors.Is(err, store.ErrLeaseNotFound) {
			return fmt.Errorf("resolve conflicting binding lease %s: %w", b.LeaseID, err)
		}
		// Row absent although IssueLease reported a conflict: fall back to the
		// term/epoch/held read and registry inference (fail closed — an
		// unregistered session never owns a live lease).
		_, _, held, rerr := c.st.ResolveLease(now, b.LeaseID)
		if rerr != nil {
			return fmt.Errorf("resolve conflicting binding lease %s: %w", b.LeaseID, rerr)
		}
		if !held {
			return nil // terminal/expired: the caller's held re-check refuses
		}
		return fmt.Errorf("%w: lease %s is held by a binding this session did not issue (lease ids are exclusive per session); nothing is bound",
			ErrOnNodeBindingConflict, b.LeaseID)
	}
	active := row.State == store.LeaseActive && now.UnixMilli() < row.ExpiresAtMS
	if !active {
		// Released/revoked/expired: the held re-check in the caller refuses.
		return nil
	}
	if row.EntityID != b.EntityID {
		return fmt.Errorf("%w: lease %s is live on %s, but binding %s binds %s",
			ErrOnNodeBindingConflict, b.LeaseID, row.EntityID, b.BindingID, b.EntityID)
	}
	if row.CapabilityID != b.CapabilityID {
		return fmt.Errorf("%w: lease %s is live for capability %s, but binding %s requires %s",
			ErrOnNodeBindingConflict, b.LeaseID, row.CapabilityID, b.BindingID, b.CapabilityID)
	}
	if row.HolderPrincipalID != "coordinator:"+m.SessionID {
		return fmt.Errorf("%w: lease %s is held by %s, not by this session (%s); lease ids are exclusive per session",
			ErrOnNodeBindingConflict, b.LeaseID, row.HolderPrincipalID, "coordinator:"+m.SessionID)
	}
	// Fence adequacy: the held row must be at least as fresh as the lease this
	// bind would issue; a stale fence can never stand in for a live binding.
	if row.AuthorityTerm < want.AuthorityTerm || row.ResourceEpoch < want.ResourceEpoch {
		return fmt.Errorf("%w: lease %s fence (term %d epoch %d) is older than the requested binding fence (term %d epoch %d)",
			ErrOnNodeBindingConflict, b.LeaseID, row.AuthorityTerm, row.ResourceEpoch,
			want.AuthorityTerm, want.ResourceEpoch)
	}
	// This session's own prior issuance: tolerate so the bind resumes (the
	// held re-check below passes and the manifest + bound row are written).
	return nil
}

// ensureRestored runs the rev-5 eager boot restore once per coordinator
// lifetime: every durable bound/restored session (ListOnNodeSessions) plus the
// legacy rows derived from ONNODE.* journal rows written by a prior store
// handle that never recorded state rows (ScanOnNodeSessionsFromJournal) is
// registered before the first registry read answers. It is invoked from every
// entry point that consults the registry (sessionFor, allSessions, bind,
// teardown, phase verify), so a restarted coordinator that never sees a Start
// still has its pre-restart sessions present for teardown, phase verify and
// drain closure. restoreMu makes the once-guard atomic against concurrent
// operator/status access; the demand-driven per-task rebuild remains as the
// fallback for sessions whose rows were written after the boot restore ran.
func (c *Coordinator) ensureRestored(now time.Time) {
	c.onnode.restoreMu.Lock()
	defer c.onnode.restoreMu.Unlock()
	if c.onnode.restored {
		return
	}
	c.restoreOnNodeSessions(now)
	c.onnode.restored = true
}

// restoreOnNodeSessions registers every journaled bound/restored session row
// and every legacy row the boot scan derives from ONNODE.* task_events rows.
// Rows are authoritative (rev 5); the derived scan covers sessions bound by a
// pre-rev-5 handle that never called RecordOnNodeSession. Best effort: on a
// store error it logs and returns — the demand-driven per-task fallback still
// restores sessions whose Start/teardown is attempted.
func (c *Coordinator) restoreOnNodeSessions(now time.Time) {
	rows, err := c.listSessionRows()
	if err != nil {
		c.log.Error("fabric/sched: eager on-node restore: list session rows", "err", err)
		return
	}
	seen := map[string]bool{}
	for _, r := range rows {
		seen[onNodeRowKey(r.TaskID, r.SessionID)] = true
		c.restoreSessionRow(now, r)
	}
	legacy, err := c.st.ScanOnNodeSessionsFromJournal([]string{store.OnNodeStateBound, store.OnNodeStateRestored})
	if err != nil {
		c.log.Error("fabric/sched: eager on-node restore: boot scan of journal", "err", err)
		return
	}
	for _, r := range legacy {
		if seen[onNodeRowKey(r.TaskID, r.SessionID)] {
			continue
		}
		c.restoreSessionRow(now, r)
	}
}

func onNodeRowKey(task, session string) string { return task + "\x00" + session }

// listSessionRows pages every bound/restored journaled session row.
func (c *Coordinator) listSessionRows() ([]store.OnNodeSessionRow, error) {
	var out []store.OnNodeSessionRow
	var cursor *store.OnNodeSessionKey
	for {
		page, err := c.st.ListOnNodeSessions([]string{store.OnNodeStateBound, store.OnNodeStateRestored}, cursor, 256)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Rows...)
		if !page.More || page.Next == nil {
			return out, nil
		}
		cursor = page.Next
	}
}

// restoreSessionRow registers one bound/restored session row into the live
// registry, resolving its manifest from the task journal (bounded per-task
// EventsByType read). Registration happens whether or not every required
// binding lease still holds: the on-Start gate is the single enforcement
// point, so a job whose binding was released/revoked/expired meanwhile is
// refused Start rather than silently allowed, and teardown can still release
// whatever survived. A restore that finds a required binding lease already
// gone or not held journals the best-effort ONNODE.RESTORE note and moves the
// state row to restored.
func (c *Coordinator) restoreSessionRow(now time.Time, row store.OnNodeSessionRow) {
	if _, ok := c.onnode.get(row.SessionID); ok {
		return
	}
	m, tornDown, err := c.manifestForSession(row.TaskID, row.SessionID)
	if err != nil {
		c.log.Error("fabric/sched: restore on-node session: read manifest", "task", row.TaskID, "session", row.SessionID, "err", err)
		return
	}
	if tornDown {
		return // the journal says this session was torn down; the row/scan must not resurrect it
	}
	if m.SessionID == "" {
		// A bound/restored row with no establishable manifest is abnormal
		// (corrupt MANIFEST payload, or the task journal was pruned while the
		// row stayed). Surfaced loudly here; the Start gate additionally fails
		// closed on the per-task read (FNDW11-02).
		c.log.Error("fabric/sched: restore on-node session: bound row without an establishable manifest",
			"task", row.TaskID, "session", row.SessionID)
		return
	}
	if err := ValidateOnNodeManifest(m); err != nil {
		c.log.Error("fabric/sched: restore on-node session: journaled manifest invalid", "task", row.TaskID, "session", row.SessionID, "err", err)
		return
	}
	missing := c.incompleteBindingsAt(now, m)
	c.onnode.put(row.SessionID, &onNodeSession{manifest: m, jobTaskID: row.TaskID})
	if len(missing) > 0 {
		c.markRestoredDegraded(now, row.TaskID, row.SessionID, missing)
	}
}

// onnodeTaskEvents pages one task's ONNODE.* journal rows through the store's
// by-type seam — a bounded indexed read, never a full-journal materialization.
func (c *Coordinator) onnodeTaskEvents(task string) ([]store.TypedEvent, error) {
	var out []store.TypedEvent
	var after *store.EventCursor
	for {
		page, more, err := c.st.EventsByType(&task, "ONNODE.", after, 256)
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if !more || len(page) == 0 {
			return out, nil
		}
		last := page[len(page)-1]
		after = &store.EventCursor{TaskID: last.TaskID, Seq: last.Seq}
	}
}

// manifestForSession loads the journaled manifest for one (task, session)
// pair, plus whether a TEARDOWN row for that session exists (torn-down).
func (c *Coordinator) manifestForSession(task, sessionID string) (m OnNodeManifest, tornDown bool, err error) {
	evs, err := c.onnodeTaskEvents(task)
	if err != nil {
		return OnNodeManifest{}, false, err
	}
	var found *OnNodeManifest
	for _, e := range evs {
		switch e.Type {
		case OnNodeManifestEvent:
			var mm OnNodeManifest
			if json.Unmarshal([]byte(e.Payload), &mm) == nil && mm.SessionID == sessionID {
				cp := mm
				found = &cp
			}
		case OnNodeTeardownEvent:
			var note struct {
				SessionID string `json:"session_id"`
			}
			if json.Unmarshal([]byte(e.Payload), &note) == nil && note.SessionID == sessionID {
				tornDown = true
			}
		}
	}
	if found == nil {
		return OnNodeManifest{}, false, nil
	}
	return *found, tornDown, nil
}

// findSessionRow pages the journaled bound/restored rows for one session id —
// the durable answer to "is this pre-restart session still live, and which
// task owns it" that lets teardown/phase-verify address a session that never
// saw a Start in this coordinator lifetime.
func (c *Coordinator) findSessionRow(sessionID string) (store.OnNodeSessionRow, bool) {
	var cursor *store.OnNodeSessionKey
	for {
		page, err := c.st.ListOnNodeSessions([]string{store.OnNodeStateBound, store.OnNodeStateRestored}, cursor, 256)
		if err != nil {
			c.log.Error("fabric/sched: resolve on-node session by id", "session", sessionID, "err", err)
			return store.OnNodeSessionRow{}, false
		}
		for _, r := range page.Rows {
			if r.SessionID == sessionID {
				return r, true
			}
		}
		if !page.More || page.Next == nil {
			return store.OnNodeSessionRow{}, false
		}
		cursor = page.Next
	}
}

// resolveSessionForID registers a pre-restart session by its id when a
// bound/restored row exists but the registry does not yet hold it — the
// session-id addressing path (rev-5 seams) for teardown and phase verify.
func (c *Coordinator) resolveSessionForID(now time.Time, sessionID string) (*onNodeSession, bool) {
	row, ok := c.findSessionRow(sessionID)
	if !ok {
		return nil, false
	}
	c.restoreSessionRow(now, row)
	return c.onnode.get(sessionID)
}

// markRestoredDegraded records a degraded restore: the best-effort
// ONNODE.RESTORE audit event plus the state row's move to restored. A state
// row that already says restored (this exact restore was recorded before, e.g.
// a second boot over the same rows) makes RecordOnNodeSession refuse the
// transition; that is the idempotent repeat, not a fault, and is only logged.
func (c *Coordinator) markRestoredDegraded(now time.Time, task, sessionID string, missing []string) {
	c.journalRestoreNote(now, task, sessionID, missing)
	if err := c.st.RecordOnNodeSession(now, task, sessionID, store.OnNodeStateRestored); err != nil &&
		!errors.Is(err, store.ErrOnNodeSessionTransition) {
		c.log.Error("fabric/sched: record on-node restored state", "task", task, "session", sessionID, "err", err)
	}
}

// sessionFor returns the bound session whose job is task, if any. The eager
// boot restore runs first (rev-5 seams); when the registry still holds no
// session for the task, this coordinator may have started after the session
// was bound or the session rows may have been written after the boot restore,
// so the task's journal is consulted on demand as a fallback. Either way the
// on-Start binding gate stays live across a coordinator restart — a job bound
// before the crash is refused Start unless every required binding lease still
// holds, exactly as if the same process had never died. The fallback fails
// closed (FNDW11-02): if the journal cannot be read or a journaled MANIFEST
// row cannot be established, sessionFor returns a restore-failed session so
// the gate refuses Start instead of silently no-op'ing on a task that may be
// bound.
func (c *Coordinator) sessionFor(task string) (*onNodeSession, bool) {
	c.ensureRestored(c.now())
	if s := c.sessionForRegistered(task); s != nil {
		return s, true
	}
	if err := c.rebuildSessionsForTask(c.now(), task); err != nil {
		c.log.Error("fabric/sched: on-node session restore failed; Start refused", "task", task, "err", err)
		return c.restoreFailedSession(task, err), true
	}
	if s := c.sessionForRegistered(task); s != nil {
		return s, true
	}
	return nil, false
}

func (c *Coordinator) sessionForRegistered(task string) *onNodeSession {
	for _, s := range c.allSessions() {
		if s.jobTaskID == task {
			return s
		}
	}
	return nil
}

func (c *Coordinator) allSessions() []*onNodeSession {
	// First registry-wide read after a restart triggers the eager restore, so
	// drain closure, status and the Start gate all see pre-restart sessions.
	c.ensureRestored(c.now())
	c.onnode.mu.Lock()
	defer c.onnode.mu.Unlock()
	out := make([]*onNodeSession, 0, len(c.onnode.sessions))
	for _, s := range c.onnode.sessions {
		out = append(out, s)
	}
	return out
}

// verifyBindingsHeld re-checks every required binding's fenced lease is still
// held at the moment the job is about to start (partial activation never
// happens: a binding whose lease was released, revoked or expired refuses the
// start). A manifest marked RestoreFailed refuses first (FNDW11-02): the
// session could not be established, so the job must not start unguarded —
// distinct from a binding that is merely not held.
func (c *Coordinator) verifyBindingsHeld(now time.Time, m OnNodeManifest) error {
	if m.RestoreFailed != "" {
		return fmt.Errorf("%w: %s", ErrOnNodeSessionNotEstablished, m.RestoreFailed)
	}
	for _, b := range m.Bindings {
		if !b.Required {
			continue
		}
		_, _, held, err := c.st.ResolveLease(now, b.LeaseID)
		if err != nil {
			return fmt.Errorf("resolve binding lease %s: %w", b.LeaseID, err)
		}
		if !held {
			return fmt.Errorf("%w: binding %s lease %s is no longer held", ErrOnNodeIncomplete, b.BindingID, b.LeaseID)
		}
	}
	return nil
}

// restoreFailedSession is the fail-closed answer the on-Start gate sees when a
// task's bound-ness cannot be established: its journal could not be read or a
// journaled MANIFEST row is corrupt, so the task may be bound and must not
// start unguarded. verifyBindingsHeld refuses it with
// ErrOnNodeSessionNotEstablished, onStart journals ONNODE.REJECTED (best
// effort) and the job stays leased. It is returned, never registered: there is
// no session identity or binding set to act on.
func (c *Coordinator) restoreFailedSession(task string, cause error) *onNodeSession {
	return &onNodeSession{
		jobTaskID: task,
		manifest: OnNodeManifest{
			SessionID: "",
			JobID:     task,
			RestoreFailed: fmt.Sprintf("bound on-node session for task %s could not be restored: %v",
				task, cause),
		},
	}
}

// rebuildSessionsForTask restores, from one task's run journal, every session
// the journal records as bound but not yet torn down (FNDW10-01 demand-driven
// fallback, kept for the window after the eager boot restore ran): the
// ONNODE.MANIFEST rows BindOnNodeSession writes, minus sessions whose journal
// also carries a later ONNODE.TEARDOWN row (those were closed and must stay
// forgotten — their Start proceeds ungated exactly as it would have without a
// restart). Each restored session is re-verified against the store's lease
// rows; a degraded restore (a required binding lease gone or no longer held)
// is noted and recorded as restored so the state rows stay authoritative. The
// session itself is registered either way: the on-Start gate re-checks every
// binding at the moment the job starts, so a job whose binding lease was
// released, revoked or expired meanwhile is refused Start rather than silently
// allowed — the partial-activation invariant survives a coordinator restart,
// not just a process lifetime — and teardown can still release whatever the
// restore found held. Reads are bounded per-task by-type journal pages, not a
// full-journal materialization.
//
// The fallback FAILS CLOSED (FNDW11-02): it returns an error when the task's
// bound-ness cannot be established — the journal read failed, or a journaled
// ONNODE.MANIFEST row does not decode or does not validate (a journaled
// manifest that passed validation at bind cannot fail here unless the row is
// corrupt). The caller (sessionFor) turns that error into a restore-failed
// session so the Start gate refuses instead of silently no-op'ing on a task
// that may be bound.
func (c *Coordinator) rebuildSessionsForTask(now time.Time, task string) error {
	evs, err := c.onnodeTaskEvents(task)
	if err != nil {
		return fmt.Errorf("read run journal of task %s: %w", task, err)
	}
	type manifestRow struct {
		manifest OnNodeManifest
		seq      uint64
	}
	var rows []manifestRow
	tornDown := map[string]bool{}
	for _, e := range evs {
		switch e.Type {
		case OnNodeManifestEvent:
			var m OnNodeManifest
			if err := json.Unmarshal([]byte(e.Payload), &m); err != nil {
				return fmt.Errorf("journaled ONNODE.MANIFEST row (seq %d) of task %s does not decode: %w", e.Seq, task, err)
			}
			rows = append(rows, manifestRow{manifest: m, seq: e.Seq})
		case OnNodeTeardownEvent:
			var note struct {
				SessionID string `json:"session_id"`
			}
			if err := json.Unmarshal([]byte(e.Payload), &note); err == nil && note.SessionID != "" {
				tornDown[note.SessionID] = true
			}
		}
	}
	for _, r := range rows {
		m := r.manifest
		if m.SessionID == "" || tornDown[m.SessionID] {
			continue
		}
		if _, ok := c.onnode.get(m.SessionID); ok {
			continue // already registered in this process; the live view wins over the journal restore
		}
		if err := ValidateOnNodeManifest(m); err != nil {
			// A manifest that passed validation before journaling cannot fail
			// here unless the row is corrupt; the session cannot be
			// established, so fail closed.
			return fmt.Errorf("journaled ONNODE.MANIFEST row (seq %d) of task %s is invalid: %w", r.seq, task, err)
		}
		missing := c.incompleteBindingsAt(now, m)
		c.onnode.put(m.SessionID, &onNodeSession{manifest: m, jobTaskID: task})
		if len(missing) > 0 {
			c.markRestoredDegraded(now, task, m.SessionID, missing)
		}
	}
	return nil
}

// incompleteBindingsAt returns the binding ids whose required fenced lease is
// gone (no row) or no longer held at `now` (released, revoked or expired).
func (c *Coordinator) incompleteBindingsAt(now time.Time, m OnNodeManifest) []string {
	var missing []string
	for _, b := range m.Bindings {
		if !b.Required {
			continue
		}
		if _, _, held, err := c.st.ResolveLease(now, b.LeaseID); err != nil || !held {
			missing = append(missing, b.BindingID)
		}
	}
	return missing
}

// journalRestoreNote appends the best-effort ONNODE.RESTORE audit row for a
// session restored with an already-incomplete binding set. Best effort because
// the fence metadata (the job's current lease owner/epoch) may be gone — the
// job may have been reaped or finalized — in which case there is no safe
// journal identity to append under and the in-memory registry alone carries
// the refusal.
func (c *Coordinator) journalRestoreNote(now time.Time, task, sessionID string, missing []string) {
	job, err := c.st.Get(task)
	if err != nil || job.LeaseOwner == "" || job.LeaseEpoch == 0 {
		c.log.Warn("fabric/sched: on-node session restored with incomplete bindings; no job lease to journal the note under",
			"task", task, "session", sessionID, "missing", missing)
		return
	}
	payload, perr := store.CanonJSON(map[string]any{
		"session_id": sessionID, "job_id": task, "state": "restored",
		"missing_bindings": missing,
	})
	if perr != nil {
		return
	}
	if aerr := c.st.AppendRunEvent(now, task, job.LeaseEpoch, job.LeaseOwner,
		OnNodeRestoreEvent, payload, onNodeDedupePrefix+"restore:"+sessionID); aerr != nil {
		c.log.Error("fabric/sched: journal on-node restore note", "task", task, "session", sessionID, "err", aerr)
	}
}

// PhaseVerify re-verifies the source generation at the start of each phase of
// the session: a generation change since the manifest invalidates the session
// before any further step may act (fixture semantics: source generation
// changes invalidate the session; the fake camera feed's current generation is
// supplied by the caller). A session bound before a coordinator restart is
// resolved by id from the journaled rows (rev-5 seams) so a running job's
// phase verify survives the coordinator it never saw Start on.
func (c *Coordinator) PhaseVerify(now time.Time, sessionID, currentGeneration string) error {
	c.ensureRestored(now)
	s, ok := c.onnode.get(sessionID)
	if !ok {
		if resolved, rok := c.resolveSessionForID(now, sessionID); rok {
			s, ok = resolved, true
		}
	}
	if !ok {
		return ErrOnNodeNotBound
	}
	if s.manifest.SourceGeneration != currentGeneration {
		return ErrOnNodeStaleGeneration
	}
	if now.UnixMilli() >= s.manifest.ExpiresAtMS {
		return fmt.Errorf("%w: session expired", ErrOnNodeIncomplete)
	}
	return nil
}

// TeardownOnNodeSession releases every held binding lease exactly once
// (release of an already released/expired lease is a no-op per the store's
// lease state machine), journals a TEARDOWN row, moves the (task, session)
// state row to torn-down (rev-5 seams) and forgets the session. A pre-restart
// session that never saw a Start in this coordinator lifetime is resolved by
// its id from the journaled rows, so an operator or a drain can still close it
// and release its surviving holds. Replaying the journal reconstructs the
// released (terminal) lease rows and the torn-down state row.
func (c *Coordinator) TeardownOnNodeSession(now time.Time, sessionID string) (released int, err error) {
	c.ensureRestored(now)
	s, ok := c.onnode.get(sessionID)
	if !ok {
		if resolved, rok := c.resolveSessionForID(now, sessionID); rok {
			s, ok = resolved, true
		}
	}
	if !ok {
		return 0, ErrOnNodeNotBound
	}
	for _, b := range s.manifest.Bindings {
		if !b.Required {
			continue
		}
		if _, _, held, rerr := c.st.ResolveLease(now, b.LeaseID); rerr != nil {
			return released, rerr
		} else if !held {
			continue // already released/expired: no double release
		}
		if rerr := c.st.ReleaseLease(now, b.LeaseID); rerr != nil {
			return released, rerr
		}
		released++
	}
	if job, jerr := c.st.Get(s.jobTaskID); jerr == nil && job.LeaseOwner != "" && job.LeaseEpoch != 0 {
		payload, perr := store.CanonJSON(map[string]string{
			"session_id": sessionID, "state": "released", "released": fmt.Sprint(released),
		})
		if perr != nil {
			return released, perr
		}
		if aerr := c.st.AppendRunEvent(now, s.jobTaskID, job.LeaseEpoch, job.LeaseOwner,
			OnNodeTeardownEvent, payload, onNodeDedupePrefix+"teardown:"+sessionID); aerr != nil {
			return released, aerr
		}
	}
	// Row-authoritative lifecycle: the row goes terminal even when the job
	// lease is gone and no TEARDOWN event could be fenced. A transition
	// refusal here would mean the row already said torn-down/closed while the
	// session was registered — an internal invariant violation; the releases
	// and the journal row are done, so the error is surfaced on the log and
	// the session is forgotten either way (exactly-once teardown).
	if rerr := c.st.RecordOnNodeSession(now, s.jobTaskID, sessionID, store.OnNodeStateTornDown); rerr != nil {
		c.log.Error("fabric/sched: record on-node torn-down state", "task", s.jobTaskID, "session", sessionID, "err", rerr)
	}
	c.onnode.drop(sessionID)
	return released, nil
}
