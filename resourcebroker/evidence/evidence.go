// Package evidence records provider outcome statistics and derives a bounded,
// explainable score adjustment for placement — Phase 7 of the grand plan,
// implemented broker/adapter-locally. Nothing here places work: the engine
// records outcomes, aggregates them into per-(provider, contract) buckets
// without ever seeing prompts, secrets or media, and computes a shadow
// adjustment that a placement consumer may apply only after activation. The
// broker and llamaswap adapter remain the only in-tree consumers of this
// package; sched/place.go keeps its baseline ranking untouched.
//
// Guardrails (policy version 1): an adjustment is derived only when a bucket
// holds at least MinSamples valid (success or failure) outcomes whose newest
// observation is at most MaxAge old, from exponentially weighted statistics
// over the retained observation window. User cancellation, approval waits and
// dependency waits are recorded for audit but never count as provider
// outcomes. Sparse, stale, contradictory or provenance-less evidence is
// neutral: the baseline score is returned unchanged.
package evidence

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/store"
)

var (
	// ErrInvalidKey means a Record or query named an empty provider/model or a
	// field carrying characters that raw payload text would have to be able to
	// appear in. Prompt/secret/media bytes must be structurally unable to
	// enter the store.
	ErrInvalidKey = errors.New("evidence: provider and contract fields must be non-empty printable identifiers without whitespace")
	// ErrNoComparisonWindow means Activate was attempted before a controlled
	// shadow-vs-baseline comparison was recorded.
	ErrNoComparisonWindow = errors.New("evidence: activation requires a recorded shadow-vs-baseline comparison window")
	// ErrOutOfRange means a Reconstruct cursor range is outside the retained
	// observation window of a bucket.
	ErrOutOfRange = errors.New("evidence: cursor range outside the retained window")
)

// OutcomeKind classifies one recorded outcome. Only KindSuccess and
// KindFailure are provider outcomes; the three wait/cancel kinds are recorded
// (for audit and exclusion proofs) but never count toward failure statistics.
type OutcomeKind uint8

const (
	KindSuccess OutcomeKind = iota + 1
	KindFailure
	KindUserCancel
	KindApprovalWait
	KindDependencyWait
)

func (k OutcomeKind) String() string {
	switch k {
	case KindSuccess:
		return "success"
	case KindFailure:
		return "failure"
	case KindUserCancel:
		return "user_cancel"
	case KindApprovalWait:
		return "approval_wait"
	case KindDependencyWait:
		return "dependency_wait"
	default:
		return "unknown"
	}
}

// Valid reports whether the kind is a provider outcome (success or failure).
func (k OutcomeKind) Valid() bool { return k == KindSuccess || k == KindFailure }

// Contract is the compatible contract a provider served: the capability name,
// the model/version it runs, and a canonical descriptor of the relevant
// runtime configuration. A provider version or runtime change is a different
// Contract and therefore a different comparable bucket, so evidence from an
// old version never leaks onto a new one.
type Contract struct {
	Capability string // e.g. "llm.generate"
	Model      string // model name@version, e.g. "qwen3.5-9b@0.2.0"
	Runtime    string // canonical runtime-config descriptor, e.g. "ctx=1024"
}

// Key is one comparable outcome bucket: provider plus contract.
type Key struct {
	Provider string
	Contract Contract
}

func (c Contract) String() string {
	if c.Runtime == "" {
		return c.Capability + ":" + c.Model
	}
	return c.Capability + ":" + c.Model + ":" + c.Runtime
}

func (k Key) String() string { return k.Provider + "/" + k.Contract.String() }

// ModelKey is the ONE canonical provider-outcome key used by BOTH sides of
// placement: the coordinator's decision feed (sched/placement_evidence.go) and
// the worker's outcome recorder (adapters/llamaswap). Provider is the physical
// node the coordinator placed — the advert identity the coordinator's registry
// saw, never the transport URL — so decision rows and outcome rows land in the
// same comparable bucket and decision→outcome comparison windows actually
// join. Contract = capability + model + the canonical ctx runtime descriptor.
// ctx <= 0 leaves the runtime descriptor empty.
func ModelKey(provider, capability, model string, ctx int) Key {
	runtime := ""
	if ctx > 0 {
		runtime = fmt.Sprintf("ctx=%d", ctx)
	}
	return Key{Provider: provider, Contract: Contract{Capability: capability, Model: model, Runtime: runtime}}
}

// RecordInput is one outcome observation. Latency is the provider-serving time
// (queue/startup excluded); Pressure is the fraction of host capacity in use
// while serving (0..1), or NaN when unknown. Code is a short classifier from a
// fixed vocabulary (e.g. "http_5xx", "timeout", "admission") used only for
// diagnostics; raw error strings never enter the store.
type RecordInput struct {
	Key      Key
	Kind     OutcomeKind
	Latency  time.Duration
	Pressure float64
	Code     string
}

// OutcomeRecord is one retained raw observation, used to reconstruct a
// recommendation from its source-cursor provenance.
type OutcomeRecord struct {
	Seq      uint64
	At       time.Time
	Kind     OutcomeKind
	Latency  time.Duration
	Pressure float64
	Code     string
}

// Provenance is the source cursor of a recommendation: the inclusive retained
// observation sequence range whose replay reproduces the adjustment, plus the
// policy version that summarized them.
type Provenance struct {
	FromSeq       uint64
	ToSeq         uint64
	Observations  int
	PolicyVersion int
}

// Summary is the exponentially weighted state of one bucket over its retained
// window, plus the guardrail counters.
type Summary struct {
	Valid        int     // retained success+failure observations feeding EWMA
	TotalValid   int     // all-time valid observations (guardrail floor)
	UserCancel   int     // recorded but never provider outcomes
	Approval     int     // recorded but never provider outcomes
	Dependency   int     // recorded but never provider outcomes
	FailEWMA     float64 // EWMA over failure indicators (0..1)
	LatencyEWMA  time.Duration
	PressureEWMA float64 // NaN when no observation carried pressure
	FirstSeq     uint64
	LastSeq      uint64
	LatestAt     time.Time
}

const (
	// defaultRingCapacity is how many raw observations one bucket retains for
	// EWMA and reconstruction. Older observations decay out of the EWMA but
	// the all-time valid counter (the sparse guardrail) keeps counting.
	defaultRingCapacity = 1024
)

type event struct {
	seq      uint64
	at       time.Time
	kind     OutcomeKind
	latency  time.Duration
	pressure float64
	code     string
}

type bucket struct {
	key        Key
	events     []event // retained window, oldest first; bounded by ring capacity
	totalValid int
	userCancel int
	approval   int
	dependency int
	latestAt   time.Time
	firstSeq   uint64
	lastSeq    uint64
}

func (b *bucket) summarize(p Policy) Summary {
	s := Summary{TotalValid: b.totalValid, UserCancel: b.userCancel, Approval: b.approval, Dependency: b.dependency, FirstSeq: b.firstSeq, LastSeq: b.lastSeq, LatestAt: b.latestAt}
	pressure := math.NaN()
	for _, e := range b.events {
		if !e.kind.Valid() {
			continue
		}
		s.Valid++
		s.FailEWMA = p.ewma(s.FailEWMA, failIndicator(e.kind))
		s.LatencyEWMA = time.Duration(p.ewma(float64(s.LatencyEWMA), float64(e.latency)))
		if !math.IsNaN(e.pressure) {
			if math.IsNaN(pressure) {
				pressure = e.pressure
			} else {
				pressure = p.ewma(pressure, e.pressure)
			}
		}
	}
	s.PressureEWMA = pressure
	return s
}

// failIndicator maps success/failure onto the failure EWMA indicator.
func failIndicator(k OutcomeKind) float64 {
	if k == KindFailure {
		return 1
	}
	return 0
}

// ValidRuntime checks a canonical runtime descriptor: empty, or one or more
// "key=value" pairs joined by ";", where both sides are drawn from a small
// safe alphabet. Arbitrary config text (which could carry secrets) is refused.
var runtimeOK = regexp.MustCompile(`^([A-Za-z0-9_.]+=[A-Za-z0-9_.:+-]+)(;[A-Za-z0-9_.]+=[A-Za-z0-9_.:+-]+)*$`)

func (c Contract) ValidRuntime() bool {
	return c.Runtime == "" || runtimeOK.MatchString(c.Runtime)
}

// Config configures a Store. Clock is primarily for deterministic staleness
// tests; zero uses time.Now. EvidenceStore, when non-nil, durably appends
// every outcome to the store's evidence_events table (schema rev 4) before it
// is applied in memory and supports Rebuild after restart; nil keeps the
// engine purely in-memory. The store must be journal-backed.
type Config struct {
	Policy Policy
	Clock  func() time.Time
	// EvidenceStore is the durable sink. Nil = in-memory only.
	EvidenceStore *store.Store
	// ArmJournal, when non-empty, is a path to an engine-owned append-only
	// arm-state journal (JSON lines, caller-clock recorded_at_ms, fsync per
	// marker). Every operator Activate/Deactivate transition is appended, so a
	// restarted engine can report "armed-before-restart, needs re-arm" instead
	// of silently disarming. Empty keeps the historical in-memory behavior
	// (an arm does not survive this process) — documented in scorer.go.
	ArmJournal string
}

// Store is the broker/adapter-local evidence ledger. All methods are safe for
// concurrent use.
type Store struct {
	mu       sync.Mutex
	policy   Policy
	now      func() time.Time
	seq      uint64
	buckets  map[Key]*bucket
	backend  *store.Store
	active   bool
	revision int
	compares int
	// armPath is the optional arm-state journal; armedBeforeRestart records
	// that a persisted arm marker existed when this engine started but the
	// engine is (necessarily) inactive until a comparison window re-arms it.
	armPath            string
	armedBeforeRestart bool
}

// New creates an empty Store. With EvidenceStore set, the engine resumes its
// local sequence cursor above the durable head so provenance order can never
// collide with previously recorded rows; buckets themselves are populated by
// Rebuild for each key the caller tracks.
func New(cfg Config) *Store {
	now := cfg.Clock
	if now == nil {
		now = time.Now
	}
	p := cfg.Policy
	if p.Version == 0 {
		p = DefaultPolicy()
	}
	st := &Store{policy: p, now: now, buckets: map[Key]*bucket{}, backend: cfg.EvidenceStore, armPath: cfg.ArmJournal}
	if st.backend != nil {
		if head, err := st.backend.EvidenceHead(nil); err == nil {
			st.seq = head
		}
	}
	if st.armPath != "" {
		st.armedBeforeRestart = lastArmMarker(st.armPath) == "arm"
	}
	return st
}

var keyOK = regexp.MustCompile(`^[A-Za-z0-9._:@/+=-]+$`)

func validField(s string) bool {
	if s == "" || len(s) > 256 || strings.ContainsAny(s, " \t\r\n") {
		return false
	}
	return keyOK.MatchString(s)
}

// Record stores one outcome and returns its source cursor sequence number. A
// bucket key whose fields could smuggle payload text is rejected. With a
// durable backend the returned seq is the store's global monotonic sequence:
// the row is appended BEFORE the in-memory apply, so a failed append returns
// an error and changes no in-memory state (memory is never ahead of the
// durable log). Without a backend the engine keeps its own local counter.
func (s *Store) Record(in RecordInput) (uint64, error) {
	if !validField(in.Key.Provider) || !validField(in.Key.Contract.Capability) ||
		!validField(in.Key.Contract.Model) || !validField(in.Key.Contract.Runtime) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidKey, in.Key.String())
	}
	if !in.Key.Contract.ValidRuntime() {
		return 0, fmt.Errorf("%w: runtime descriptor %q", ErrInvalidKey, in.Key.Contract.Runtime)
	}
	if in.Kind == 0 || in.Kind > KindDependencyWait {
		return 0, fmt.Errorf("evidence: unknown outcome kind %d", in.Kind)
	}
	if in.Latency < 0 {
		return 0, fmt.Errorf("evidence: negative latency")
	}
	if !math.IsNaN(in.Pressure) && (in.Pressure < 0 || in.Pressure > 1) {
		return 0, fmt.Errorf("evidence: pressure %v outside 0..1", in.Pressure)
	}
	// Code is a short classifier from a fixed vocabulary; raw error text is
	// not allowed in case it carries payload bytes.
	if in.Code != "" && (len(in.Code) > 32 || !keyOK.MatchString(in.Code)) {
		return 0, fmt.Errorf("evidence: code %q is not a short safe classifier", in.Code)
	}
	at := s.now()
	// One engine lock across durable append AND in-memory apply: two
	// concurrent Records then append to the store serially and apply in the
	// same order, so the in-memory EWMA order always matches the durable
	// sequence order (a rebuild replays the same order). Memory is never
	// ahead of the durable log — a failed append applies nothing.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.backend != nil {
		seq, err := s.backend.AppendEvidenceEvent(s.durableEvent(in, at))
		if err != nil {
			return 0, fmt.Errorf("evidence: durable append failed; outcome not recorded: %w", err)
		}
		s.applyLocked(seq, at, in)
		return seq, nil
	}
	s.seq++
	s.applyLocked(s.seq, at, in)
	return s.seq, nil
}

// apply mutates the in-memory bucket for one outcome under the store lock
// (Rebuild path: apply is not called with the lock already held).
func (s *Store) apply(seq uint64, at time.Time, in RecordInput) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyLocked(seq, at, in)
}

// applyLocked mutates the in-memory bucket for one outcome; s.mu must be held.
func (s *Store) applyLocked(seq uint64, at time.Time, in RecordInput) {
	b := s.buckets[in.Key]
	if b == nil {
		b = &bucket{key: in.Key}
		s.buckets[in.Key] = b
	}
	e := event{seq: seq, at: at, kind: in.Kind, latency: in.Latency, pressure: in.Pressure, code: in.Code}
	b.events = append(b.events, e)
	if len(b.events) > s.policy.RingCapacity {
		// The EWMA is over the retained window only; drop the oldest and let
		// summarize() recompute from what remains.
		b.events = b.events[1:]
	}
	if in.Kind.Valid() {
		b.totalValid++
	} else {
		switch in.Kind {
		case KindUserCancel:
			b.userCancel++
		case KindApprovalWait:
			b.approval++
		case KindDependencyWait:
			b.dependency++
		}
	}
	b.firstSeq = b.events[0].seq
	b.lastSeq = seq
	if at.After(b.latestAt) {
		b.latestAt = at
	}
}

// Summary returns the retained statistics of one bucket. ok is false when the
// bucket has no recorded observations.
func (s *Store) Summary(key Key) (Summary, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[key]
	if b == nil {
		return Summary{}, false
	}
	return b.summarize(s.policy), true
}

// Reconstruct replays the retained raw observations whose sequence numbers lie
// in [from, to]. Re-applying them through a fresh Store (or the policy's own
// summarizer) reproduces the recommendation, which is what makes provenance a
// reconstruction cursor rather than a pointer to an aggregate.
func (s *Store) Reconstruct(key Key, from, to uint64) ([]OutcomeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[key]
	if b == nil || len(b.events) == 0 {
		return nil, fmt.Errorf("%w: no bucket %s", ErrOutOfRange, key.String())
	}
	if from < b.events[0].seq || to > b.lastSeq || from > to {
		return nil, fmt.Errorf("%w: bucket %s retains %d..%d, asked %d..%d", ErrOutOfRange, key.String(), b.events[0].seq, b.lastSeq, from, to)
	}
	out := make([]OutcomeRecord, 0, to-from+1)
	for _, e := range b.events {
		if e.seq >= from && e.seq <= to {
			out = append(out, OutcomeRecord{Seq: e.seq, At: e.at, Kind: e.kind, Latency: e.latency, Pressure: e.pressure, Code: e.code})
		}
	}
	return out, nil
}

// Provenance returns the retained cursor of a bucket, or ok=false when empty.
func (s *Store) Provenance(key Key) (Provenance, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[key]
	if b == nil || len(b.events) == 0 {
		return Provenance{}, false
	}
	return Provenance{FromSeq: b.events[0].seq, ToSeq: b.lastSeq, Observations: len(b.events), PolicyVersion: s.policy.Version}, true
}

// Keys returns every recorded bucket key in deterministic order (audit and
// comparisons only).
func (s *Store) Keys() []Key {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Key, 0, len(s.buckets))
	for k := range s.buckets {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}
