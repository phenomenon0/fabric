package halgw

// Phase-6 camera/stream session layer at the gateway boundary (grand-plan §5
// Phase 6; docs/fixtures/phase1-freeze/stream-sessions.json as the executable
// semantics reference).
//
// Streams never ride the pooled request/reply lane: a session has its own
// bounded data-plane state (buffers, consumers, recording sub-state) modelled
// here with fakes — no live camera. The manager enforces, at the boundary,
// the fixture vocabulary: dedicated transport only; view/infer never implies
// persist; recording requires a persist grant plus a storage binding and
// duration/retention bounds; the stop watchdog is enforcer-owned and
// independent of the requester; command expiry only limits when recording may
// START and is never a stop timer; a stopped recording needs finalized-artifact
// evidence before a stop-observed claim; source-generation replacement
// invalidates the session (registry Verify at open and per send); and a slow or
// failed consumer is cleaned up without leaking holds or inventing an
// observation (CT23/CT24/CT25/F07).
//
// Grant/lease and registry verification reuse this package's own surfaces
// (GrantAuthority incl. LeaseBound, the registry Store Verify) so the session
// layer and the send-boundary seam read the same authority.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/registry"
)

// Session reason codes are the fixture vocabulary (stream-sessions.json
// reason_code values) plus the enforced extensions that have no fixture row.
const (
	SessionReasonPooledLane            = "pooled-lane-stream"
	SessionReasonPersistNoStorage      = "persist-without-storage-binding"
	SessionReasonPersistNoGrant        = "persist-without-grant"
	SessionReasonExpiryAsStopTimer     = "expiry-as-stop-timer"
	SessionReasonConsumerFailureUnsafe = "consumer-failure-unsafe"
	SessionReasonStaleSourceGeneration = "stale-source-generation"
	SessionReasonInferenceImpliesExp   = "inference-implies-export"
	SessionReasonNoFinalizedArtifact   = "missing-finalized-artifact-evidence"

	// Enforced extensions (not fixture rows, required by the packet semantics).
	SessionReasonWatchdogNotIndependent = "recording-watchdog-not-independent"
	SessionReasonMissingWatchdog        = "missing-recording-watchdog"
	SessionReasonMissingPersistLimits   = "missing-persist-limits"
	SessionReasonInferenceOffSource     = "inference-off-source-host"
	SessionReasonInvalidBuffering       = "invalid-buffering"
	SessionReasonStartWindowClosed      = "recording-start-window-closed"
	SessionReasonNotRecording           = "not-recording"
	SessionReasonUnknownConsumer        = "unknown-consumer"
	SessionReasonNotOpen                = "session-not-open"
	SessionReasonConsumerInactive       = "consumer-inactive"
	SessionReasonExpired                = "session-expired"
	SessionReasonGrantSourceMismatch    = "grant-source-mismatch"
	SessionReasonSessionLimit           = "session-limit-reached"
)

// SessionDenial is a fail-closed session refusal carrying the fixture reason.
type SessionDenial struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

func (d *SessionDenial) Error() string {
	return "fabric/halgw session: " + d.Message + " (" + d.Reason + ")"
}

// sessionErrorCode maps a session denial reason onto §4.2 vocabulary for the
// adapter boundary: structural/schema failures are SCHEMA_MISMATCH, authority
// failures (grants, watchdog, persist) are UNAUTHORIZED, and fence/state
// failures (stale generation, expiry, not-open, unknown consumer) are
// LEASE_LOST.
func sessionErrorCode(reason string) string {
	switch reason {
	case SessionReasonPooledLane, SessionReasonExpiryAsStopTimer, SessionReasonInvalidBuffering:
		return fabric.ErrSchemaMismatch.Code
	case SessionReasonGrantSourceMismatch, SessionReasonPersistNoStorage,
		SessionReasonPersistNoGrant, SessionReasonConsumerFailureUnsafe,
		SessionReasonInferenceImpliesExp, SessionReasonNoFinalizedArtifact,
		SessionReasonWatchdogNotIndependent, SessionReasonMissingWatchdog,
		SessionReasonMissingPersistLimits, SessionReasonSessionLimit:
		return fabric.ErrUnauthorized.Code
	default:
		return fabric.ErrLeaseLost.Code
	}
}

// fabricError converts a session denial into a fabric.Error the composed
// adapter surface returns to callers.
func (d *SessionDenial) fabricError() *fabric.Error {
	return &fabric.Error{Code: sessionErrorCode(d.Reason),
		Message: "fabric/halgw session: " + d.Message + " (" + d.Reason + ")",
		Hint:    "session reason: " + d.Reason, Retryable: false}
}

// sessionFabricError maps a session manager error onto fabric.Error when it is
// a SessionDenial; other errors pass through unchanged.
func sessionFabricError(err error) error {
	if d, ok := err.(*SessionDenial); ok {
		return d.fabricError()
	}
	return err
}

// Registry returns the projection the manager rechecks source generations
// against (nil when probe-only). Compositions assert it is the adapter's own
// store (single-projection discipline).
func (m *SessionManager) Registry() *registry.Store { return m.reg }

func sessionDenial(reason, format string, args ...any) *SessionDenial {
	return &SessionDenial{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// SessionState mirrors StreamSession.state (contracts-v0.1 §6).
type SessionState string

const (
	SessionStatePrepared     SessionState = "prepared"
	SessionStateOpening      SessionState = "opening"
	SessionStateActive       SessionState = "active"
	SessionStateStopping     SessionState = "stopping"
	SessionStateClosed       SessionState = "closed"
	SessionStateDisconnected SessionState = "disconnected"
	SessionStateUncertain    SessionState = "uncertain"
)

var sessionStates = []SessionState{
	SessionStatePrepared, SessionStateOpening, SessionStateActive,
	SessionStateStopping, SessionStateClosed, SessionStateDisconnected,
	SessionStateUncertain,
}

// MediaFormat is the minimal format subset the fixtures carry.
type MediaFormat struct {
	Media    string `json:"media"` // audio | video | image | inference_result
	Encoding string `json:"encoding"`
	Channels int    `json:"channels"`
	WidthPX  int    `json:"widthPX"`
	HeightPX int    `json:"heightPX"`
}

// SessionTransport is the dedicated data-plane transport descriptor. lane
// defaults to "dedicated"; "pooled" is invalid (CT24).
type SessionTransport struct {
	ProfileID     string `json:"profileID"`
	EndpointRef   string `json:"endpointRef"`
	CredentialRef string `json:"credentialRef"`
	Lane          string `json:"lane"` // "" / "dedicated" valid; "pooled" invalid
}

// SessionBuffering is the bounded-buffer policy (CT24).
type SessionBuffering struct {
	MaxFrames int    `json:"maxFrames"`
	MaxBytes  int    `json:"maxBytes"`
	MaxAgeMS  int64  `json:"maxAgeMS"`
	Overflow  string `json:"overflow"` // drop_oldest | reject_consumer
}

// PersistLimits bound recording/persistence (CT25).
type PersistLimits struct {
	MaxDurationMS     int64  `json:"maxDurationMS"`
	RetentionMS       int64  `json:"retentionMS"`
	StorageResourceID string `json:"storageResourceID"`
}

// FailurePolicy declares consumer-failure cleanup; the unsafe combination
// (leak holds or claim an observation) is refused (CT23/F07).
type FailurePolicy struct {
	ReleaseHolds     bool `json:"releaseHolds"`
	ClaimObservation bool `json:"claimObservation"`
}

// SessionConsumer is one authorized consumer of the session.
type SessionConsumer struct {
	ConsumerID         string         `json:"consumerID"`
	BindingID          string         `json:"bindingID"`
	PrincipalID        string         `json:"principalID"`
	Purpose            string         `json:"purpose"` // view | infer | persist | broadcast
	GrantIDs           []string       `json:"grantIDs"`
	LeaseID            string         `json:"leaseID"`
	StorageBindingID   string         `json:"storageBindingID"`
	PersistLimits      *PersistLimits `json:"persistLimits"`
	ExecutionHostID    string         `json:"executionHostID"`
	ComputeReservation string         `json:"computeReservation"`
	FailurePolicy      *FailurePolicy `json:"failurePolicy"`
	ImpliedRights      []string       `json:"impliedRights"` // raw_export/persist etc. — never implied by inference
}

// Watchdog is the enforcer-owned stop watchdog (CT25/F05): its owner must
// differ from the requesting principal.
type Watchdog struct {
	WatchdogID       string `json:"watchdogID"`
	OwnerPrincipalID string `json:"ownerPrincipalID"`
}

// Finalization is the completed-output evidence a stop-observed claim needs.
type Finalization struct {
	StopObserved         bool   `json:"stopObserved"`
	ArtifactRef          string `json:"artifactRef"`
	ArtifactDigest       string `json:"artifactDigest"`
	DeletedAfterFinalize bool   `json:"deletedAfterFinalize"`
}

// SessionSpec is the validated description of one camera/stream session.
// Fields mirror the fixture doc vocabulary (subset needed by the semantics).
type SessionSpec struct {
	SessionID                string            `json:"sessionID"`
	SourceBindingID          string            `json:"sourceBindingID"`
	SourceEntityID           string            `json:"sourceEntityID"`
	SourceGeneration         string            `json:"sourceGeneration"`
	CaptureLeaseID           string            `json:"captureLeaseID"`
	Format                   MediaFormat       `json:"format"`
	Transport                SessionTransport  `json:"transport"`
	Buffering                SessionBuffering  `json:"buffering"`
	ExpiresAtMS              int64             `json:"expiresAtMS"`
	State                    SessionState      `json:"state"`
	CurrentSourceGeneration  string            `json:"currentSourceGeneration"` // registry recheck; must equal SourceGeneration
	SourceHostID             string            `json:"sourceHostID"`
	GrantedOperations        []string          `json:"grantedOperations"`
	RequesterPrincipalID     string            `json:"requesterPrincipalID"`
	RecordingWatchdog        *Watchdog         `json:"recordingWatchdog"`
	CommandExpiryMS          int64             `json:"commandExpiryMS"`
	CommandExpiryIsStopTimer bool              `json:"commandExpiryIsStopTimer"`
	Finalization             *Finalization     `json:"finalization"`
	Consumers                []SessionConsumer `json:"consumers"`
}

// CleanupReceipt is the recorded outcome of a session/consumer cleanup
// (receipts.json kind=cleanup vocabulary): only observed stopped/released
// claims with evidence; unknown outcomes stay unknown.
type CleanupReceipt struct {
	ReceiptID    string        `json:"receiptID"`
	SessionID    string        `json:"sessionID"`
	Kind         string        `json:"kind"`   // cleanup
	Status       string        `json:"status"` // stop_requested | stopped | released | quarantined | unknown
	Reason       string        `json:"reason"`
	AtMS         int64         `json:"atMS"`
	StopObserved bool          `json:"stopObserved"`
	Finalization *Finalization `json:"finalization"`
}

// SessionManager config: optional registry projection (source-generation
// recheck), optional GrantAuthority (permission checks), and an optional
// receipt recorder that durably stores cleanup receipts.
// receiptLogger is the minimal logger the session manager needs for loud
// recorder-failure surfacing (FNDW11-06b).
type receiptLogger interface {
	Error(msg string, args ...any)
}

type SessionManager struct {
	mu       sync.Mutex
	now      func() time.Time
	reg      *registry.Store
	auth     GrantAuthority
	enforcer string // enforcing principal of this gateway (FNDW10-03)
	max      int    // live-session cap; 0 = unbounded (FNDW10-04)
	log      receiptLogger
	record   func(CleanupReceipt) error
	// verifyHook is a test seam for the Frame admission critical section
	// (FNDW10-05); nil means the real registry Verify.
	verifyHook func(context.Context, SessionSpec) error
	sessions   map[string]*streamSession
	seq        int64
}

// SessionManagerConfig is the manager's constructor input.
type SessionManagerConfig struct {
	Now    func() time.Time
	Reg    *registry.Store
	Auth   GrantAuthority
	Record func(CleanupReceipt) error // durable cleanup-receipt sink (e.g. the send ledger)
	// Enforcer is the enforcing principal of this gateway, taken from the
	// adapter/authority context — not from any caller-declared field. When
	// set, the session's recording watchdog must be owned by it and only it
	// may stop recording (FNDW10-03).
	Enforcer string
	// MaxSessions bounds live sessions; when the map would exceed it, Open
	// refuses new sessions instead of growing without bound (FNDW10-04).
	// Zero means unbounded (with expiry reclamation the map normally shrinks).
	MaxSessions int
	// Log receives loud recorder-failure messages (FNDW11-06b); nil is fine.
	Log receiptLogger
}

func NewSessionManager(cfg SessionManagerConfig) *SessionManager {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &SessionManager{now: cfg.Now, reg: cfg.Reg, auth: cfg.Auth, record: cfg.Record,
		enforcer: cfg.Enforcer, max: cfg.MaxSessions, log: cfg.Log,
		sessions: map[string]*streamSession{}}
}

// streamSession is one session's live state.
type streamSession struct {
	spec      SessionSpec
	state     SessionState
	recording bool
	consumers map[string]*frameQueue // per-consumer bounded buffer; presence = hold held
	watchdog  *Watchdog
	invalid   string // non-empty reason once invalidated (stale generation etc.)
}

// recordingRequested reports whether the spec asks for persistence at all.
func recordingRequested(spec SessionSpec) bool {
	for _, c := range spec.Consumers {
		if c.Purpose == "persist" {
			return true
		}
	}
	return spec.RecordingWatchdog != nil
}

// requiredOpFor maps a consumer purpose onto the grant operation that
// authorizes it (scoped-grants §5): consume never implies persist.
func requiredOpFor(purpose string) string {
	if purpose == "persist" {
		return "persist"
	}
	return "consume"
}

// ValidateSession checks the fixture semantics of a session document against
// its own fields (structural rules). Permission checks over grants need the
// manager's authority and happen at Open (authorizeConsumers).
func ValidateSession(spec SessionSpec, now time.Time) error {
	if spec.Transport.Lane == "pooled" {
		return sessionDenial(SessionReasonPooledLane,
			"session %s rides the pooled lane; media needs a dedicated session transport", spec.SessionID)
	}
	if spec.CommandExpiryIsStopTimer {
		return sessionDenial(SessionReasonExpiryAsStopTimer,
			"command expiry limits when recording may start; it is never a stop timer")
	}
	if spec.Buffering.MaxFrames <= 0 || spec.Buffering.MaxBytes <= 0 || spec.Buffering.MaxAgeMS <= 0 {
		return sessionDenial(SessionReasonInvalidBuffering,
			"session %s buffers must be bounded (positive max_frames/max_bytes/max_age_ms)", spec.SessionID)
	}
	if spec.Buffering.Overflow != "drop_oldest" && spec.Buffering.Overflow != "reject_consumer" {
		return sessionDenial(SessionReasonInvalidBuffering,
			"session %s overflow %q is not a declared policy", spec.SessionID, spec.Buffering.Overflow)
	}
	for _, c := range spec.Consumers {
		if c.FailurePolicy != nil && (!c.FailurePolicy.ReleaseHolds || c.FailurePolicy.ClaimObservation) {
			return sessionDenial(SessionReasonConsumerFailureUnsafe,
				"consumer %s failure leaks holds (%v) or invents observation (%v); unsafe cleanup",
				c.ConsumerID, c.FailurePolicy.ReleaseHolds, c.FailurePolicy.ClaimObservation)
		}
		if c.Purpose == "infer" {
			if len(c.ImpliedRights) > 0 {
				return sessionDenial(SessionReasonInferenceImpliesExp,
					"local inference never implies %v; export/storage are separate grants",
					c.ImpliedRights)
			}
			if spec.SourceHostID != "" && c.ExecutionHostID != "" && c.ExecutionHostID != spec.SourceHostID {
				return sessionDenial(SessionReasonInferenceOffSource,
					"inference consumer %s must run on the source host %s, not %s",
					c.ConsumerID, spec.SourceHostID, c.ExecutionHostID)
			}
		}
	}
	if spec.CurrentSourceGeneration != "" && spec.CurrentSourceGeneration != spec.SourceGeneration {
		return sessionDenial(SessionReasonStaleSourceGeneration,
			"session %s source generation %s is stale; source is now %s",
			spec.SessionID, spec.SourceGeneration, spec.CurrentSourceGeneration)
	}
	if recordingRequested(spec) {
		if err := validateRecording(spec); err != nil {
			return err
		}
	}
	if f := spec.Finalization; f != nil && f.StopObserved {
		if f.ArtifactRef == "" || !ValidDigest(f.ArtifactDigest) {
			return sessionDenial(SessionReasonNoFinalizedArtifact,
				"session %s claims a stopped recording without finalized-artifact evidence", spec.SessionID)
		}
	}
	if !slices.Contains(sessionStates, spec.State) {
		return sessionDenial(SessionReasonInvalidBuffering,
			"session %s state %q is not a declared state", spec.SessionID, spec.State)
	}
	return nil
}

func validateRecording(spec SessionSpec) error {
	for _, c := range spec.Consumers {
		if c.Purpose != "persist" {
			continue
		}
		// Storage binding first: archival is a separate contract.
		if c.StorageBindingID == "" {
			return sessionDenial(SessionReasonPersistNoStorage,
				"persist consumer %s has no storage binding", c.ConsumerID)
		}
		if c.PersistLimits == nil || c.PersistLimits.MaxDurationMS <= 0 || c.PersistLimits.RetentionMS <= 0 ||
			c.PersistLimits.StorageResourceID == "" {
			return sessionDenial(SessionReasonMissingPersistLimits,
				"persist consumer %s needs bounded duration, retention and storage resource", c.ConsumerID)
		}
		// Persist authorization: the operation must be granted (op list or the
		// consumer's grants — grants resolve at Open when an authority exists).
		if !slices.Contains(spec.GrantedOperations, "persist") {
			return sessionDenial(SessionReasonPersistNoGrant,
				"recording requested but no grant confers persist (op set %v)", spec.GrantedOperations)
		}
	}
	if spec.RecordingWatchdog == nil {
		return sessionDenial(SessionReasonMissingWatchdog,
			"bounded recording needs an enforcer-owned stop watchdog")
	}
	w := *spec.RecordingWatchdog
	if spec.RequesterPrincipalID != "" && w.OwnerPrincipalID == spec.RequesterPrincipalID {
		return sessionDenial(SessionReasonWatchdogNotIndependent,
			"watchdog %s owner %s is the requester; stop must be enforcer-owned",
			w.WatchdogID, w.OwnerPrincipalID)
	}
	return nil
}

// frameQueue is the bounded per-consumer buffer.
type frameQueue struct {
	consumer            SessionConsumer
	maxFrames, maxBytes int
	maxAgeMS            int64
	overflow            string
	frames              []queuedFrame
	bytes               int
}

type queuedFrame struct {
	size int
	at   time.Time
}

// push enqueues one frame under the buffer policy. reject_consumer returns a
// backpressure denial when the buffer is full; drop_oldest evicts the oldest
// frame first (bounded memory either way).
func (q *frameQueue) push(frame queuedFrame) error {
	if len(q.frames) >= q.maxFrames || q.bytes+frame.size > q.maxBytes {
		if q.overflow == "reject_consumer" {
			return sessionDenial(SessionReasonConsumerInactive,
				"consumer %s buffer full (%d frames/%d bytes); backpressure: reject_consumer",
				q.consumer.ConsumerID, len(q.frames), q.bytes)
		}
		q.popOldest()
	}
	q.frames = append(q.frames, frame)
	q.bytes += frame.size
	return nil
}

func (q *frameQueue) popOldest() {
	if len(q.frames) == 0 {
		return
	}
	q.bytes -= q.frames[0].size
	q.frames = q.frames[1:]
}

// drain delivers all frames not older than the max-age bound, then empties.
func (q *frameQueue) drain(now time.Time) int {
	kept := q.frames[:0]
	for _, f := range q.frames {
		if now.Sub(f.at) <= time.Duration(q.maxAgeMS)*time.Millisecond {
			kept = append(kept, f)
		}
	}
	n := len(kept)
	q.frames = nil
	q.bytes = 0
	return n
}

// Open validates and opens a session: structural fixture rules, per-consumer
// grant authorization (via the authority when installed), registry
// source-generation recheck at open, and the prepared→opening→active
// progression. Recording requires a persist-granted consumer (see
// validateRecording at spec time; authorizeConsumers re-checks grants).
func (m *SessionManager) Open(ctx context.Context, spec SessionSpec) error {
	now := m.now()
	if err := ValidateSession(spec, now); err != nil {
		return err
	}
	if spec.ExpiresAtMS > 0 && !now.Before(time.UnixMilli(spec.ExpiresAtMS)) {
		return sessionDenial(SessionReasonStartWindowClosed,
			"session %s expired at %d; sessions are never opened on expired work", spec.SessionID, spec.ExpiresAtMS)
	}
	if err := m.authorizeConsumers(ctx, spec); err != nil {
		return err
	}
	if err := m.verifySource(ctx, spec); err != nil {
		return err
	}
	if w := spec.RecordingWatchdog; w != nil && m.enforcer != "" &&
		w.OwnerPrincipalID != "" && w.OwnerPrincipalID != m.enforcer {
		// FNDW11-05: the watchdog owner is bound at Open from the composition
		// context (m.enforcer), never from the caller-declared spec field. A
		// declared owner that disagrees with the composition principal is
		// refused; a matching (or absent) declaration is rebound below.
		return sessionDenial(SessionReasonWatchdogNotIndependent,
			"watchdog %s owner %s disagrees with the enforcing principal %s; stop must be enforcer-owned",
			w.WatchdogID, w.OwnerPrincipalID, m.enforcer)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked(m.now()) // expired/terminal sessions never accumulate (FNDW10-04)
	if m.max > 0 && len(m.sessions) >= m.max {
		return sessionDenial(SessionReasonSessionLimit,
			"live session cap %d reached; refusing new session %s", m.max, spec.SessionID)
	}
	if _, exists := m.sessions[spec.SessionID]; exists {
		return sessionDenial(SessionReasonConsumerInactive,
			"session %s already exists; duplicate session ids are refused", spec.SessionID)
	}
	s := &streamSession{spec: spec, state: SessionStateActive,
		consumers: map[string]*frameQueue{}}
	for _, c := range spec.Consumers {
		s.consumers[c.ConsumerID] = &frameQueue{
			consumer:  c,
			maxFrames: spec.Buffering.MaxFrames,
			maxBytes:  spec.Buffering.MaxBytes,
			maxAgeMS:  spec.Buffering.MaxAgeMS,
			overflow:  spec.Buffering.Overflow,
		}
	}
	if spec.RecordingWatchdog != nil {
		w := *spec.RecordingWatchdog
		if m.enforcer != "" {
			// Bind from the composition context; the declared field value is
			// not trusted (FNDW11-05).
			w.OwnerPrincipalID = m.enforcer
		}
		s.watchdog = &w
	}
	m.sessions[spec.SessionID] = s
	return nil
}

// authorizeConsumers checks each consumer's grant set against the purpose's
// required operation through the manager's authority; with no authority
// installed the session's granted_operations are the only check (already done
// structurally for persist; consume consumers then rely on the op list).
func (m *SessionManager) authorizeConsumers(ctx context.Context, spec SessionSpec) error {
	if m.auth == nil {
		return nil
	}
	for _, c := range spec.Consumers {
		op := requiredOpFor(c.Purpose)
		ok := false
		for _, gid := range c.GrantIDs {
			g, err := m.auth.Grant(ctx, gid)
			if err != nil {
				continue
			}
			if g.wildcard {
				ok = true
				continue
			}
			// FNDW10-03: a consumer grant must be bound to the session's
			// registry-verified source object/generation — a consume/persist
			// grant for object A never authorizes a consumer on source B.
			if g.EntityID != "" && g.EntityID != spec.SourceEntityID {
				return sessionDenial(SessionReasonGrantSourceMismatch,
					"grant %s covers object %s, not the session source %s",
					g.GrantID, g.EntityID, spec.SourceEntityID)
			}
			if g.Generation != "" && g.Generation != spec.SourceGeneration {
				return sessionDenial(SessionReasonStaleSourceGeneration,
					"grant %s is pinned to generation %s, not the session source generation %s",
					g.GrantID, g.Generation, spec.SourceGeneration)
			}
			if slices.Contains(g.Operations, op) {
				ok = true
				break
			}
		}
		if !ok {
			code := SessionReasonPersistNoGrant
			if c.Purpose != "persist" {
				code = SessionReasonConsumerInactive
			}
			return sessionDenial(code,
				"consumer %s purpose %s has no grant conferring %s", c.ConsumerID, c.Purpose, op)
		}
	}
	return nil
}

// verifySource rechecks the source generation in the registry projection
// (registry Verify semantics: a returned address never proves the same
// object). Withdrawn or advanced generations refuse the session/access.
func (m *SessionManager) verifySource(ctx context.Context, spec SessionSpec) error {
	if m.reg == nil {
		return nil
	}
	if _, err := m.reg.Verify(ctx, registry.ObjectID(spec.SourceEntityID), spec.SourceGeneration); err != nil {
		if errors.Is(err, registry.ErrUnknownObject) || errors.Is(err, registry.ErrUnavailable) {
			return sessionDenial(SessionReasonStaleSourceGeneration,
				"source %s is unknown/unavailable: %v", spec.SourceEntityID, err)
		}
		return sessionDenial(SessionReasonStaleSourceGeneration,
			"source %s generation %s is stale: %v", spec.SourceEntityID, spec.SourceGeneration, err)
	}
	return nil
}

// look returns the live session under lock, or a denial.
func (m *SessionManager) look(id string) (*streamSession, error) {
	s, ok := m.sessions[id]
	if !ok {
		return nil, sessionDenial(SessionReasonUnknownConsumer, "no session %q", id)
	}
	if s.invalid != "" {
		return nil, sessionDenial(s.invalid, "session %s was invalidated: %s", id, s.invalid)
	}
	return s, nil
}

// expiredLocked reports whether the session's declared lifetime has passed.
func (m *SessionManager) expiredLocked(s *streamSession, now time.Time) bool {
	return s.spec.ExpiresAtMS > 0 && !now.Before(time.UnixMilli(s.spec.ExpiresAtMS))
}

// expireLocked ends an expired session: recording stops (bounded stop — the
// session bound, not a caller timer), state becomes closed, and the row is
// reclaimed so the map cannot grow without bound (FNDW10-04). The cleanup
// receipt is returned for recording after the lock is released.
func (m *SessionManager) expireLocked(id string, s *streamSession) CleanupReceipt {
	s.recording = false
	s.state = SessionStateClosed
	delete(m.sessions, id)
	return CleanupReceipt{
		ReceiptID: fmt.Sprintf("cleanup-%s-%d", id, m.nextSeq()),
		SessionID: id, Kind: "cleanup", Status: "stopped",
		Reason: "session expiry reached; bounded stop enforced (observation not claimed)",
		AtMS:   m.now().UnixMilli(),
	}
}

// reapLocked removes expired and terminal sessions (closed/disconnected/
// uncertain rows) so the live map returns to baseline after expiry-driven
// cleanup. Callers hold m.mu; receipts for sessions expired by the sweep are
// recorded after the lock is released.
func (m *SessionManager) reapLocked(now time.Time) (removed int, receipts []CleanupReceipt) {
	for id, s := range m.sessions {
		switch {
		case m.expiredLocked(s, now):
			receipts = append(receipts, m.expireLocked(id, s))
			removed++
		case s.state == SessionStateClosed || s.state == SessionStateDisconnected || s.state == SessionStateUncertain:
			delete(m.sessions, id)
			removed++
		}
	}
	return removed, receipts
}

// Reap removes expired and terminal sessions, returning how many were
// reclaimed. Open also sweeps, so an idle manager stays bounded.
func (m *SessionManager) Reap() (int, error) {
	m.mu.Lock()
	removed, receipts := m.reapLocked(m.now())
	m.mu.Unlock()
	for _, r := range receipts {
		m.recordReceipt(r)
	}
	return removed, nil
}

// Len returns the number of live sessions (tests/observability).
func (m *SessionManager) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions)
}

// Frame delivers one frame to a consumer under the bounded-buffer policy.
// The source generation is rechecked per send (registry Verify) and the frame
// is admitted in ONE critical section (FNDW11-06a): the generation recheck,
// the stop decision and the enqueue share the manager lock, so a source
// generation advance (or a WatchdogStop) observed before admission can never
// leave a frame queued or delivered under the old generation — the frame is
// refused and dropped. The registry read is local and lock-order safe (the
// registry never takes the manager lock).
func (m *SessionManager) Frame(ctx context.Context, sessionID, consumerID string, size int) error {
	now := m.now()
	m.mu.Lock()
	s, err := m.look(sessionID)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if s.state != SessionStateActive {
		m.mu.Unlock()
		return sessionDenial(SessionReasonNotOpen, "session %s is %s", sessionID, s.state)
	}
	if m.expiredLocked(s, now) {
		r := m.expireLocked(sessionID, s)
		m.mu.Unlock()
		m.recordReceipt(r)
		return sessionDenial(SessionReasonExpired,
			"session %s expired at %d; frames are refused", sessionID, s.spec.ExpiresAtMS)
	}
	if _, ok := s.consumers[consumerID]; !ok {
		m.mu.Unlock()
		return sessionDenial(SessionReasonUnknownConsumer, "consumer %q is not on session %s", consumerID, sessionID)
	}
	// Generation recheck under the same lock that admits the frame: a source
	// advance seen here refuses this frame — there is no verify/admit gap.
	if err := m.verify(ctx, s.spec); err != nil {
		m.mu.Unlock()
		m.invalidate(sessionID, SessionReasonStaleSourceGeneration, "source generation replaced mid-session")
		return err
	}
	q := s.consumers[consumerID]
	err = q.push(queuedFrame{size: size, at: now})
	m.mu.Unlock()
	return err
}

// verify runs the source-generation recheck, or a test seam when installed.
func (m *SessionManager) verify(ctx context.Context, spec SessionSpec) error {
	if m.verifyHook != nil {
		return m.verifyHook(ctx, spec)
	}
	return m.verifySource(ctx, spec)
}

// invalidate marks a session invalid (stale source generation, disconnect) and
// records an unknown-preserving cleanup receipt.
func (m *SessionManager) invalidate(sessionID, reason, why string) {
	m.mu.Lock()
	s, ok := m.sessions[sessionID]
	if ok {
		s.invalid = reason
		s.state = SessionStateDisconnected
	}
	m.mu.Unlock()
	if ok {
		m.recordReceipt(CleanupReceipt{
			ReceiptID: fmt.Sprintf("cleanup-%s-%d", sessionID, m.nextSeq()),
			SessionID: sessionID, Kind: "cleanup", Status: "unknown",
			Reason: reason + ": " + why, AtMS: m.now().UnixMilli(),
		})
	}
}

func (m *SessionManager) nextSeq() int64 {
	m.seq++
	return m.seq
}

// recordReceipt durably records a cleanup receipt. Failures are logged loudly
// and returned, so terminal session ops can surface a broken recorder instead
// of silently dropping the receipt (FNDW11-06b). A nil recorder is a no-op.
func (m *SessionManager) recordReceipt(r CleanupReceipt) error {
	if m.record == nil {
		return nil
	}
	if err := m.record(r); err != nil {
		if m.log != nil {
			m.log.Error("cleanup receipt record failed", "receipt_id", r.ReceiptID,
				"session_id", r.SessionID, "status", r.Status, "err", err)
		}
		return err
	}
	return nil
}

// StartRecording begins the recording sub-state. Command expiry only limits
// when recording may start — it never stops a running recording.
func (m *SessionManager) StartRecording(ctx context.Context, sessionID, principalID string) error {
	now := m.now()
	m.mu.Lock()
	s, err := m.look(sessionID)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if m.expiredLocked(s, now) {
		// The session outlived its declared bound: stop and reclaim it; a
		// recording may never start on an expired session (FNDW10-04).
		r := m.expireLocked(sessionID, s)
		m.mu.Unlock()
		m.recordReceipt(r)
		return sessionDenial(SessionReasonExpired,
			"session %s expired at %d; recording may not start", sessionID, s.spec.ExpiresAtMS)
	}
	if s.state != SessionStateActive || s.recording {
		m.mu.Unlock()
		return sessionDenial(SessionReasonNotRecording, "session %s cannot start recording in state %s", sessionID, s.state)
	}
	if !recordingRequested(s.spec) || s.watchdog == nil {
		m.mu.Unlock()
		return sessionDenial(SessionReasonPersistNoGrant,
			"session %s has no persist-granted recording path", sessionID)
	}
	m.mu.Unlock()

	// Command expiry is a start deadline only.
	if s.spec.CommandExpiryMS > 0 && !now.Before(time.UnixMilli(s.spec.CommandExpiryMS)) {
		return sessionDenial(SessionReasonStartWindowClosed,
			"recording on %s may no longer start (command expiry %d passed)", sessionID, s.spec.CommandExpiryMS)
	}
	if err := m.verifySource(ctx, s.spec); err != nil {
		m.invalidate(sessionID, SessionReasonStaleSourceGeneration, "source generation replaced before recording start")
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.invalid != "" {
		return sessionDenial(s.invalid, "session %s was invalidated", sessionID)
	}
	s.recording = true
	return nil
}

// WatchdogStop stops recording on the enforcer-owned watchdog's authority.
// The stopping identity comes from the enforcing principal configured on the
// manager (the adapter/authority context) — never from a caller-declared
// owner field — so a caller that merely names the owner string cannot stop
// recording (FNDW10-03). Without finalized-artifact evidence the session only
// reaches stopping — the stop is not observed.
func (m *SessionManager) WatchdogStop(sessionID, callerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err := m.look(sessionID)
	if err != nil {
		return err
	}
	enforcer := m.enforcer
	if enforcer == "" {
		// No enforcing principal configured: fall back to the watchdog the
		// composition declared at open (documented legacy/test path).
		if s.watchdog != nil {
			enforcer = s.watchdog.OwnerPrincipalID
		}
	}
	if s.watchdog == nil || enforcer == "" || enforcer != callerID {
		return sessionDenial(SessionReasonWatchdogNotIndependent,
			"stop refused: %q is not the enforcing principal of %s", callerID, sessionID)
	}
	if !s.recording {
		return sessionDenial(SessionReasonNotRecording, "session %s is not recording", sessionID)
	}
	s.recording = false
	s.state = SessionStateStopping
	return nil
}

// FinalizeRecording closes a stopped recording once the finalized artifact is
// evidenced; only then is the stop observed (CT25/F07).
func (m *SessionManager) FinalizeRecording(sessionID, artifactRef, artifactDigest string) (CleanupReceipt, error) {
	m.mu.Lock()
	s, err := m.look(sessionID)
	if err != nil {
		m.mu.Unlock()
		return CleanupReceipt{}, err
	}
	if s.state != SessionStateStopping {
		m.mu.Unlock()
		return CleanupReceipt{}, sessionDenial(SessionReasonNotRecording,
			"session %s is %s; finalize applies to a watchdog-stopped recording", sessionID, s.state)
	}
	if artifactRef == "" || !ValidDigest(artifactDigest) {
		m.mu.Unlock()
		return CleanupReceipt{}, sessionDenial(SessionReasonNoFinalizedArtifact,
			"stop-observed claim on %s needs finalized-artifact evidence", sessionID)
	}
	s.state = SessionStateClosed
	f := &Finalization{StopObserved: true, ArtifactRef: artifactRef, ArtifactDigest: artifactDigest}
	m.mu.Unlock()
	r := CleanupReceipt{
		ReceiptID: fmt.Sprintf("cleanup-%s-%d", sessionID, m.nextSeq()),
		SessionID: sessionID, Kind: "cleanup", Status: "stopped",
		StopObserved: true, Finalization: f, AtMS: m.now().UnixMilli(),
	}
	if err := m.recordReceipt(r); err != nil {
		return CleanupReceipt{}, err
	}
	return r, nil
}

// ConsumerFailed removes a failed consumer: its buffer and holds are released,
// no observation is claimed (failure outcome stays unknown), and the cleanup
// receipt records the release.
func (m *SessionManager) ConsumerFailed(sessionID, consumerID string) (CleanupReceipt, error) {
	m.mu.Lock()
	s, err := m.look(sessionID)
	if err != nil {
		m.mu.Unlock()
		return CleanupReceipt{}, err
	}
	q, ok := s.consumers[consumerID]
	if !ok {
		m.mu.Unlock()
		return CleanupReceipt{}, sessionDenial(SessionReasonUnknownConsumer, "consumer %q is not on session %s", consumerID, sessionID)
	}
	delete(s.consumers, consumerID)
	m.mu.Unlock()
	r := CleanupReceipt{
		ReceiptID: fmt.Sprintf("cleanup-%s-%d", sessionID, m.nextSeq()),
		SessionID: sessionID, Kind: "cleanup", Status: "released",
		Reason: "consumer failure: holds released, no observation claim", AtMS: m.now().UnixMilli(),
	}
	_ = q
	if err := m.recordReceipt(r); err != nil {
		return CleanupReceipt{}, err
	}
	return r, nil
}

// Disconnect models the source dropping mid-session: the outcome is unknown
// and stays unknown in the cleanup receipt (transport acks never observe).
func (m *SessionManager) Disconnect(sessionID string) (CleanupReceipt, error) {
	m.mu.Lock()
	s, err := m.look(sessionID)
	if err != nil {
		m.mu.Unlock()
		return CleanupReceipt{}, err
	}
	recording := s.recording
	s.state = SessionStateDisconnected
	s.recording = false
	if s.invalid == "" {
		s.invalid = "disconnected"
	}
	m.mu.Unlock()
	r := CleanupReceipt{
		ReceiptID: fmt.Sprintf("cleanup-%s-%d", sessionID, m.nextSeq()),
		SessionID: sessionID, Kind: "cleanup", Status: "unknown",
		Reason: "source disconnected; physical outcome unknown", AtMS: m.now().UnixMilli(),
	}
	if recording {
		r.Reason = "recording interrupted by disconnect; finalization unproven"
	}
	if err := m.recordReceipt(r); err != nil {
		return CleanupReceipt{}, err
	}
	return r, nil
}

// Status reports a session's live state.
type SessionStatus struct {
	SessionID string
	State     SessionState
	Recording bool
	Consumers int
}

func (m *SessionManager) Status(sessionID string) (SessionStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return SessionStatus{}, sessionDenial(SessionReasonUnknownConsumer, "no session %q", sessionID)
	}
	return SessionStatus{SessionID: sessionID, State: s.state, Recording: s.recording,
		Consumers: len(s.consumers)}, nil
}
