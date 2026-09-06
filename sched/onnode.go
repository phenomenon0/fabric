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
	onNodeDedupePrefix  = "onnode:"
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
func (c *Coordinator) BindOnNodeSession(now time.Time, m OnNodeManifest, issue bool) error {
	if err := ValidateOnNodeManifest(m); err != nil {
		return err
	}
	// Issue each required binding's lease once (idempotent when the lease
	// already exists: a pre-existing held lease is re-verified, not doubled).
	for _, b := range m.Bindings {
		if !b.Required {
			continue
		}
		if issue {
			err := c.st.IssueLease(now, store.Lease{
				LeaseID: b.LeaseID, EntityID: b.EntityID, CapabilityID: b.CapabilityID,
				HolderPrincipalID: "coordinator:" + m.SessionID, GrantIDs: b.GrantIDs,
				AuthorityTerm: 1, ResourceEpoch: 1, ExpiresAtMS: m.ExpiresAtMS,
			})
			if err != nil && !errors.Is(err, store.ErrLeaseConflict) {
				return fmt.Errorf("issue binding lease %s: %w", b.LeaseID, err)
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

// sessionFor returns the bound session whose job is task, if any.
func (c *Coordinator) sessionFor(task string) (*onNodeSession, bool) {
	for _, s := range c.allSessions() {
		if s.jobTaskID == task {
			return s, true
		}
	}
	return nil, false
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
