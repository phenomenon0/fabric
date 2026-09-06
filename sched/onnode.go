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
// serial lane).
type onNodeSessions struct {
	mu       sync.Mutex
	sessions map[string]*onNodeSession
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
// already hold a lease so the fenced append lands) and registers the session
// with the coordinator's Start gate.
//
// Idempotency is conditional (FNDW10-02). A session this coordinator already
// holds — bound here or restored from the journaled manifest at start — may
// only be re-bound with the identical manifest: that re-bind re-verifies every
// binding still holds and journals nothing new (the manifest row and its
// dedupe key already exist). A lease-id collision while the session is NOT
// already bound is refused unless the colliding row is terminal: a live row
// under a requested lease id belongs to some other holder's binding and must
// never be accepted as this binding's "verified held" fence, while a released/
// revoked/expired row can never be re-verified and fails the held check below
// with the same ErrOnNodeIncomplete a torn-down session's re-bind gets.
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
	// A session already known — registered in this process or restored from the
	// journaled manifest (FNDW10-01, e.g. this coordinator started after the
	// session was bound) — may only be re-bound with the identical manifest.
	// Rebuild first so the idempotency rule sees sessions bound before a
	// restart; the restore is a no-op when the job's journal holds none.
	c.rebuildSessionsForTask(now, m.JobID)
	if handled, err := c.rebindIfKnown(now, m); handled || err != nil {
		return err
	}
	// Issue each required binding's lease once.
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
			if errors.Is(err, store.ErrLeaseConflict) {
				// FNDW10-02: the tolerance is conditional — this session is not
				// registered (checked above), so a row already under the lease
				// id was not issued by this binding's own prior bind.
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
	c.onnode.put(m.SessionID, &onNodeSession{manifest: m, jobTaskID: m.JobID})
	return nil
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
// checked), so the row under this lease id was not issued by this binding's own
// prior bind — accepting it would let a foreign row pass as "binding verified
// held". The store exposes an existing lease row read-only as entity
// (ResolveLeaseEntity) plus term/epoch/held (ResolveLease); holder and
// capability are not directly readable, but the coordinator's registry is the
// record of which session issued which lease id, and this session is absent
// from it, so a HELD row is never this binding's own — refuse with
// ErrOnNodeBindingConflict and a precise object/fence comparison where
// readable. A row that is not held (released/revoked/expired/absent) is
// tolerated only so the caller's held re-check refuses with ErrOnNodeIncomplete
// — a terminal lease can never satisfy a re-verify, exactly like re-binding a
// torn-down session.
func (c *Coordinator) conflictingLease(now time.Time, m OnNodeManifest, b OnNodeBinding, want store.Lease) error {
	term, epoch, held, err := c.st.ResolveLease(now, b.LeaseID)
	if err != nil {
		return fmt.Errorf("resolve conflicting binding lease %s: %w", b.LeaseID, err)
	}
	if !held {
		// Terminal or expired: the held re-check in the caller refuses.
		return nil
	}
	if entity, rerr := c.st.ResolveLeaseEntity(b.LeaseID); rerr == nil {
		if entity != b.EntityID {
			return fmt.Errorf("%w: lease %s is live on %s, but binding %s binds %s",
				ErrOnNodeBindingConflict, b.LeaseID, entity, b.BindingID, b.EntityID)
		}
	} else if !errors.Is(rerr, store.ErrLeaseNotFound) {
		return fmt.Errorf("resolve conflicting binding lease %s entity: %w", b.LeaseID, rerr)
	}
	// Fence adequacy: the held row must be at least as fresh as the lease this
	// bind would issue; a stale fence can never stand in for a live binding.
	if term < want.AuthorityTerm || epoch < want.ResourceEpoch {
		return fmt.Errorf("%w: lease %s fence (term %d epoch %d) is older than the requested binding fence (term %d epoch %d)",
			ErrOnNodeBindingConflict, b.LeaseID, term, epoch, want.AuthorityTerm, want.ResourceEpoch)
	}
	return fmt.Errorf("%w: lease %s is held by a binding this session did not issue (lease ids are exclusive per session); nothing is bound",
		ErrOnNodeBindingConflict, b.LeaseID)
}

// sessionFor returns the bound session whose job is task, if any. When the
// registry holds no session for the task, this coordinator may have started
// after the session was bound (FNDW10-01): the durable ONNODE.MANIFEST row is
// on the task's run journal, so the registry is rebuilt from it on demand
// before the answer is given. That keeps the on-Start binding gate live across
// a coordinator restart — a job bound before the crash is refused Start unless
// every required binding lease still holds, exactly as if the same process had
// never died.
func (c *Coordinator) sessionFor(task string) (*onNodeSession, bool) {
	if s := c.sessionForRegistered(task); s != nil {
		return s, true
	}
	c.rebuildSessionsForTask(c.now(), task)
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
// start).
func (c *Coordinator) verifyBindingsHeld(now time.Time, m OnNodeManifest) error {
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

// rebuildSessionsForTask restores, from one task's run journal, every session
// the journal records as bound but not yet torn down (FNDW10-01): the
// ONNODE.MANIFEST rows BindOnNodeSession writes, minus sessions whose journal
// also carries a later ONNODE.TEARDOWN row (those were closed and must stay
// forgotten — their Start proceeds ungated exactly as it would have without a
// restart). Each restored session is re-verified against the store's lease
// rows: when a required binding's lease is gone or no longer held at restore,
// a best-effort ONNODE.RESTORE note is journaled so the audit trail records
// that the binding set was found incomplete. The session itself is registered
// either way: the on-Start gate re-checks every binding at the moment the job
// starts, so a job whose binding lease was released, revoked or expired
// meanwhile is refused Start rather than silently allowed — the
// partial-activation invariant survives a coordinator restart, not just a
// process lifetime — and teardown can still release whatever the restore found
// held. Reading the run journal happens on a missed lookup (a Start of a task
// with no registered session, or a bind whose job journal is being consulted)
// and is one bounded indexed query over that task's rows; a successful restore
// registers the session so later lookups hit the registry, and a task with no
// manifest rows simply finds none.
func (c *Coordinator) rebuildSessionsForTask(now time.Time, task string) {
	evs, err := c.st.Events(task, 0)
	if err != nil {
		c.log.Error("fabric/sched: restore on-node sessions: read run journal", "task", task, "err", err)
		return
	}
	type manifestRow struct {
		manifest OnNodeManifest
	}
	var rows []manifestRow
	tornDown := map[string]bool{}
	for _, e := range evs {
		switch e.Type {
		case OnNodeManifestEvent:
			var m OnNodeManifest
			if err := json.Unmarshal([]byte(e.Payload), &m); err != nil {
				c.log.Error("fabric/sched: restore on-node session: decode manifest", "task", task, "err", err)
				continue
			}
			rows = append(rows, manifestRow{manifest: m})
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
			// here unless the row is corrupt; do not register a corrupt shape.
			c.log.Error("fabric/sched: restore on-node session: journaled manifest invalid", "task", task, "session", m.SessionID, "err", err)
			continue
		}
		missing := c.incompleteBindingsAt(now, m)
		c.onnode.put(m.SessionID, &onNodeSession{manifest: m, jobTaskID: task})
		if len(missing) > 0 {
			c.journalRestoreNote(now, task, m.SessionID, missing)
		}
	}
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
// supplied by the caller).
func (c *Coordinator) PhaseVerify(now time.Time, sessionID, currentGeneration string) error {
	s, ok := c.onnode.get(sessionID)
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
// lease state machine), journals a TEARDOWN row and forgets the session.
// Replaying the journal reconstructs the released (terminal) lease rows.
func (c *Coordinator) TeardownOnNodeSession(now time.Time, sessionID string) (released int, err error) {
	s, ok := c.onnode.get(sessionID)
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
	c.onnode.drop(sessionID)
	return released, nil
}
