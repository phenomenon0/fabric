// Package resourcebroker serializes GPU/accelerator residency decisions for a
// single host.  It is deliberately local: callers still perform the actual
// load and report the result back through ReconcileResidentSet or ReportOOM.
package resourcebroker

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidRequest    = errors.New("resourcebroker: invalid request")
	ErrNoDevice          = errors.New("resourcebroker: unknown device")
	ErrNoCapacity        = errors.New("resourcebroker: insufficient device capacity")
	ErrLeaseNotFound     = errors.New("resourcebroker: unknown lease")
	ErrRequestConflict   = errors.New("resourcebroker: request ID was reused with different parameters")
	ErrPinUnderflow      = errors.New("resourcebroker: lease is not pinned")
	ErrReconcileNeeded   = errors.New("resourcebroker: authoritative resident set is required before granting")
	ErrNoEvictable       = errors.New("resourcebroker: no idle unpinned resident model can be evicted")
	ErrAuthorityConflict = errors.New("resourcebroker: device already has a different resident authority")
	ErrUnloadIneffective = errors.New("resourcebroker: unload reported success but the model is still resident")
	ErrEvictionScope     = errors.New("resourcebroker: an unload removed a model with active work, not only the idle target")
	ErrEvictionDisabled  = errors.New("resourcebroker: device eviction is disabled after an unload scope violation")
)

// Config names the devices managed by this host.  Values are bytes of capacity.
// Clock is primarily useful to make expiry behavior deterministic in tests.
type Config struct {
	Devices    map[string]int64
	DefaultTTL time.Duration
	Clock      func() time.Time
}

// ResidentObserver is the narrow backend seam needed by AcquireAfterReconcile.
// The broker never loads or unloads a model; the owner of the backend returns
// a complete, authoritative resident set and keeps ownership of side effects.
type ResidentObserver func(context.Context, string) ([]Resident, error)

// ResidentUnloader performs one backend-specific unload. It is called while
// the broker's lifecycle gate is held, but without the broker state mutex; the
// callback must never call back into the broker synchronously.
type ResidentUnloader func(context.Context, string, string) error

// AcquireRequest requests residency for Model on Device.  ID is an idempotency
// key, rather than a model name: reusing it with different fields is rejected.
// Bytes is charged once per (device, model), not once per lease. Zero means
// "use the broker's authoritative size" and is valid only for an already
// known resident/pending model. TTL of zero uses Config.DefaultTTL; a negative
// TTL means the lease does not expire.
type AcquireRequest struct {
	ID     string
	Device string
	Model  string
	Bytes  int64
	TTL    time.Duration
}

// Acquisition tells the loader whether it owns a new cold load or can use an
// already resident model.  Pending means a different request is loading the
// same model and this request joined that reservation.
type Acquisition uint8

const (
	ColdPending Acquisition = iota + 1
	AdoptedResident
	JoinedPending
)

func (a Acquisition) String() string {
	switch a {
	case ColdPending:
		return "cold_pending"
	case AdoptedResident:
		return "adopted_resident"
	case JoinedPending:
		return "joined_pending"
	default:
		return "unknown"
	}
}

// Lease is a stable copy of a broker lease.  Expiry is zero for a lease that
// does not expire.  A pinned lease is not expired until it is unpinned.
type Lease struct {
	ID        string
	RequestID string
	Device    string
	Model     string
	Bytes     int64
	ExpiresAt time.Time
	Pinned    int
	Valid     bool
}

// AcquireResult is returned both for a new Acquire and an idempotent replay.
type AcquireResult struct {
	Lease Lease
	Kind  Acquisition
}

// Resident is an observed item in a device's resident set.  Bytes must be
// supplied because a reconciled resident consumes capacity even if this broker
// did not initiate its load.
type Resident struct {
	Model string
	Bytes int64
}

// DeviceSnapshot is the broker's per-device ledger.  Used includes pending
// loads and observed residents; it never double-charges several leases of one
// model.
type DeviceSnapshot struct {
	Device   string
	Capacity int64
	Used     int64
	Free     int64
	// Observed reports that Used reflects a successful complete backend
	// observation. Uncertain means the last observation failed and new grants
	// must not rely on this accounting when reconciliation is required.
	Observed  bool
	Uncertain bool
	// EvictionFault, when non-empty, reports that an unload on this device
	// removed models with active work (or otherwise violated per-model scope)
	// and eviction-driven replacement is therefore disabled until the backend
	// is repaired. EvictionVerified reports that at least one unload has been
	// re-observed and confirmed to have removed exactly the idle target.
	EvictionFault    string
	EvictionVerified bool
	Models           []ModelSnapshot
}

type ModelSnapshot struct {
	Model    string
	Bytes    int64
	Resident bool
	Pending  bool
	Leases   int
}

// Snapshot is immutable caller-owned data.
type Snapshot struct {
	Devices []DeviceSnapshot
	Leases  []Lease
}

// Broker serializes every host-resource decision of one host. mu guards the
// ledger itself; gate is the fair FIFO serialization point every admission and
// ledger transition passes through, so observation, eviction and grant form
// one ordered lifecycle and waiters are visible (Waiters) and bounded
// (WaitError). No public operation may bypass the gate.
type Broker struct {
	mu   sync.Mutex // serializes every state transition and expiry sweep
	gate *gate      // fair FIFO serialization of lifecycle and ledger transitions

	devices    map[string]*device
	requests   map[string]requestRecord
	leases     map[string]*lease
	defaultTTL time.Duration
	now        func() time.Time
}

type device struct {
	capacity         int64
	used             int64
	models           map[string]*model
	authority        string
	requireReconcile bool
	observed         bool
	uncertain        bool
	evictionFault    string
	evictionVerified bool
}

type model struct {
	bytes    int64
	resident bool
	pending  bool
	observed bool // present in the last resident-set reconciliation
	leases   map[string]*lease
}

type lease struct {
	id, requestID, device, model string
	bytes                        int64
	expires                      time.Time
	pins                         int
	valid                        bool
}

type requestRecord struct {
	req    AcquireRequest
	result AcquireResult
}

// New creates a broker for one host.  It panics for invalid static capacity;
// accepting that configuration would make every later admission ambiguous.
func New(c Config) *Broker {
	now := c.Clock
	if now == nil {
		now = time.Now
	}
	defaultTTL := c.DefaultTTL
	if defaultTTL == 0 {
		defaultTTL = 5 * time.Minute
	}
	b := &Broker{devices: make(map[string]*device, len(c.Devices)), requests: map[string]requestRecord{}, leases: map[string]*lease{}, defaultTTL: defaultTTL, now: now}
	b.gate = newGate(now)
	for name, capacity := range c.Devices {
		if name == "" || capacity < 0 {
			panic("resourcebroker: devices need non-empty names and non-negative capacity")
		}
		b.devices[name] = &device{capacity: capacity, models: map[string]*model{}}
	}
	return b
}

// Acquire reserves a cold model once, adopts an observed resident without a
// new charge, or joins an existing pending load. The caller that receives
// ColdPending should initiate the load; all callers may safely retry by ID.
// Devices in RequireReconcile mode reject this direct form: use
// AcquireAfterReconcile or AcquireWithEviction so observation and grant are a
// single host lifecycle transition.
//
// Acquire queues behind the host gate without a bound. If the gate is held
// longer than the caller can tolerate (a wedged lifecycle holder), the wait
// has no deadline; callers that can bound their wait must use AcquireContext.
func (b *Broker) Acquire(r AcquireRequest) (AcquireResult, error) {
	return b.AcquireContext(context.Background(), r)
}

// AcquireContext is Acquire with a caller-supplied bound for its wait on the
// host gate. The call is FIFO-fair with every other admission; when ctx ends
// while the call is still queued it returns a *WaitError wrapping ctx.Err
// that reports the queue position and waited time, and no ledger state was
// touched. An already-ended context never queues.
func (b *Broker) AcquireContext(ctx context.Context, r AcquireRequest) (AcquireResult, error) {
	if err := b.gate.lock(ctx, waiterMeta{kind: "acquire", device: r.Device, model: r.Model, id: r.ID}); err != nil {
		return AcquireResult{}, err
	}
	defer b.gate.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acquireLocked(r, false)
}

// AcquireAfterReconcile observes the backend and grants one lease as one
// serialized lifecycle transition. The observer is called without b.mu held;
// it must return a complete snapshot or an error. A failed observation marks
// the device uncertain, so a later direct Acquire cannot bypass the gate.
func (b *Broker) AcquireAfterReconcile(ctx context.Context, r AcquireRequest, observe ResidentObserver) (AcquireResult, error) {
	return b.acquireWithLifecycle(ctx, r, observe, nil)
}

// AcquireWithEviction is the complete host lifecycle transition used by a
// model-serving adapter. Observation, idle-candidate selection, backend
// unload, re-observation, and the eventual grant are serialized across every
// adapter sharing this broker. The broker never performs the unload itself.
func (b *Broker) AcquireWithEviction(ctx context.Context, r AcquireRequest, observe ResidentObserver, unload ResidentUnloader) (AcquireResult, error) {
	if unload == nil {
		return AcquireResult{}, fmt.Errorf("%w: nil unloader", ErrInvalidRequest)
	}
	return b.acquireWithLifecycle(ctx, r, observe, unload)
}

func (b *Broker) acquireWithLifecycle(ctx context.Context, r AcquireRequest, observe ResidentObserver, unload ResidentUnloader) (AcquireResult, error) {
	if observe == nil {
		return AcquireResult{}, fmt.Errorf("%w: nil observer", ErrInvalidRequest)
	}
	meta := waiterMeta{kind: "acquire_lifecycle", device: r.Device, model: r.Model, id: r.ID}
	if err := b.gate.lock(ctx, meta); err != nil {
		return AcquireResult{}, err
	}
	defer b.gate.unlock()

	// evicted carries the state of an unload that must be verified by the
	// observation which follows it, before any grant is made on that
	// observation: the target must be gone, and every model that had active
	// work before the unload must still be resident. The verification is what
	// makes per-model unload compatibility a precondition of replacement.
	var evicted *evictionAttempt
	tried := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return AcquireResult{}, err
		}
		residents, err := observe(ctx, r.Device)
		if err != nil {
			b.mu.Lock()
			_ = b.markUncertainLocked(r.Device)
			b.mu.Unlock()
			return AcquireResult{}, fmt.Errorf("%w: %v", ErrReconcileNeeded, err)
		}
		if err := b.reconcileResidentSet(r.Device, residents); err != nil {
			b.mu.Lock()
			_ = b.markUncertainLocked(r.Device)
			b.mu.Unlock()
			return AcquireResult{}, fmt.Errorf("%w: %v", ErrReconcileNeeded, err)
		}
		if evicted != nil {
			if err := b.verifyEviction(r.Device, evicted, residents); err != nil {
				return AcquireResult{}, err
			}
			evicted = nil
		}
		b.mu.Lock()
		result, err := b.acquireLocked(r, true)
		if err == nil {
			b.mu.Unlock()
			return result, nil
		}
		if !errors.Is(err, ErrNoCapacity) || unload == nil {
			b.mu.Unlock()
			return AcquireResult{}, err
		}
		if d := b.devices[r.Device]; d != nil && d.evictionFault != "" {
			fault := d.evictionFault
			b.mu.Unlock()
			return AcquireResult{}, fmt.Errorf("%w: device=%s %s", ErrEvictionDisabled, r.Device, fault)
		}
		candidate := b.nextEvictableLocked(r.Device, tried)
		if candidate == nil {
			b.mu.Unlock()
			return AcquireResult{}, err
		}
		tried[candidate.Model] = true
		// Record which models carry active work before this unload, so the
		// following observation can prove the backend unloaded exactly the
		// idle target and nothing that was serving.
		evicted = &evictionAttempt{model: candidate.Model, pinnedBefore: b.pinnedResidentLocked(r.Device)}
		b.mu.Unlock()
		if unloadErr := unload(ctx, r.Device, candidate.Model); unloadErr != nil {
			evicted = nil
			return AcquireResult{}, unloadErr
		}
	}
}

// evictionAttempt is the verification state of one backend unload.
type evictionAttempt struct {
	model string
	// pinnedBefore names the models that were resident with pinned leases
	// (active work) immediately before the unload. None of them may disappear
	// from the next complete observation.
	pinnedBefore []string
}

// verifyEviction checks a re-observation against an unload the broker just
// requested. Real replacement is enabled only when an unload demonstrably
// removed exactly the idle target: the target must be gone, and a model that
// had pinned (active) work before the unload must still be resident. A
// backend whose unload reports success without removing the target, or whose
// unload removes models it was not asked to remove, cannot be trusted for
// per-model replacement; the lifecycle fails closed and, for collateral
// eviction of active work, disables eviction-driven replacement on the device.
func (b *Broker) verifyEviction(device string, attempt *evictionAttempt, residents []Resident) error {
	observed := make(map[string]bool, len(residents))
	for _, r := range residents {
		observed[r.Model] = true
	}
	if observed[attempt.model] {
		return fmt.Errorf("%w: device=%s model=%s", ErrUnloadIneffective, device, attempt.model)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[device]
	if d == nil {
		return nil
	}
	var lost []string
	for _, name := range attempt.pinnedBefore {
		m := d.models[name]
		// A model that lost its last pin while the unload was in flight is no
		// longer active work; only a still-pinned model that vanished is a
		// scope violation (or an external loss, which is equally unsafe to
		// replace into).
		if m == nil || !modelPinned(m) || observed[name] {
			continue
		}
		lost = append(lost, name)
	}
	if len(lost) == 0 {
		d.evictionVerified = true
		return nil
	}
	sort.Strings(lost)
	d.evictionFault = fmt.Sprintf("unloading %s also removed active model(s) %s", attempt.model, strings.Join(lost, ","))
	return fmt.Errorf("%w: device=%s unloading %s removed active model(s) %s", ErrEvictionScope, device, attempt.model, strings.Join(lost, ","))
}

// pinnedResidentLocked lists the models on device that are resident and have
// at least one pinned (active) lease, in deterministic order. b.mu must be
// held.
func (b *Broker) pinnedResidentLocked(device string) []string {
	d := b.devices[device]
	if d == nil {
		return nil
	}
	var out []string
	for name, m := range d.models {
		if m.resident && modelPinned(m) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func (b *Broker) acquireLocked(r AcquireRequest, reconciled bool) (AcquireResult, error) {
	b.expireLocked(b.now())
	if old, ok := b.requests[r.ID]; ok {
		if !sameRequest(old.req, r, b.defaultTTL) {
			return AcquireResult{}, ErrRequestConflict
		}
		if current := b.leases[old.result.Lease.ID]; current != nil && current.valid {
			old.result.Lease = copyLease(current)
			return old.result, nil
		}
		// Idempotency must not resurrect a lease after release, expiry, or OOM.
		// Return the original receipt marked invalid so the caller can choose a
		// fresh request ID for genuinely new work.
		old.result.Lease.Valid = false
		b.requests[r.ID] = old
		return old.result, nil
	}
	if r.ID == "" || r.Device == "" || r.Model == "" || r.Bytes < 0 {
		return AcquireResult{}, fmt.Errorf("%w: ID, device, model, and non-negative bytes are required", ErrInvalidRequest)
	}
	d := b.devices[r.Device]
	if d == nil {
		return AcquireResult{}, fmt.Errorf("%w: %s", ErrNoDevice, r.Device)
	}
	// In conservative mode, every new grant must arrive through the
	// observe-and-grant transaction. A successful observation is not a lease
	// on freshness: the backend may have swapped again immediately afterward,
	// so direct Acquire must never reuse the resident snapshot.
	if d.requireReconcile && !reconciled {
		return AcquireResult{}, fmt.Errorf("%w: device=%s", ErrReconcileNeeded, r.Device)
	}
	ttl := effectiveTTL(r.TTL, b.defaultTTL)
	now := b.now()
	l := &lease{id: r.ID, requestID: r.ID, device: r.Device, model: r.Model, bytes: r.Bytes, expires: expiry(now, ttl), valid: true}
	m := d.models[r.Model]
	result := AcquireResult{Lease: copyLease(l)}
	if m == nil {
		if r.Bytes == 0 {
			return AcquireResult{}, fmt.Errorf("%w: a new model needs positive bytes", ErrInvalidRequest)
		}
		if r.Bytes > d.capacity-d.used {
			return AcquireResult{}, fmt.Errorf("%w: device=%s need=%d free=%d", ErrNoCapacity, r.Device, r.Bytes, d.capacity-d.used)
		}
		m = &model{bytes: r.Bytes, pending: true, leases: map[string]*lease{}}
		d.models[r.Model] = m
		d.used += r.Bytes
		result.Kind = ColdPending
	} else {
		if r.Bytes == 0 {
			l.bytes = m.bytes
			result.Lease = copyLease(l)
		} else if m.bytes != r.Bytes {
			return AcquireResult{}, fmt.Errorf("%w: model %s is charged %d, requested %d", ErrInvalidRequest, r.Model, m.bytes, r.Bytes)
		}
		if m.resident {
			result.Kind = AdoptedResident
		} else {
			result.Kind = JoinedPending
		}
	}
	m.leases[l.id] = l
	b.leases[l.id] = l
	b.requests[r.ID] = requestRecord{req: r, result: result}
	return result, nil
}

func (b *Broker) nextEvictableLocked(device string, tried map[string]bool) *Resident {
	d := b.devices[device]
	if d == nil || (d.requireReconcile && d.uncertain) {
		return nil
	}
	var names []string
	for name, m := range d.models {
		if tried[name] || !m.resident || !m.observed || m.pending || len(m.leases) != 0 || modelPinned(m) {
			continue
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	m := d.models[names[0]]
	return &Resident{Model: names[0], Bytes: m.bytes}
}

// RequireReconcile enables the conservative mode used by adapters with a
// backend that can replace residency independently of the broker. In this
// mode direct Acquire calls always fail; use AcquireAfterReconcile or
// AcquireWithEviction to observe and grant atomically.
//
// The call queues behind the host gate without a bound; use
// RequireReconcileContext when the wait must be cancellable.
func (b *Broker) RequireReconcile(device string, required bool) error {
	return b.RequireReconcileContext(context.Background(), device, required)
}

// RequireReconcileContext is RequireReconcile with a bound for its wait on the
// host gate; a context that ends while queued returns a *WaitError wrapping
// ctx.Err and the mode is not changed.
func (b *Broker) RequireReconcileContext(ctx context.Context, device string, required bool) error {
	if err := b.gate.lock(ctx, waiterMeta{kind: "configure", device: device}); err != nil {
		return err
	}
	defer b.gate.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[device]
	if d == nil {
		return fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	d.requireReconcile = required
	if required {
		d.uncertain = true
	}
	return nil
}

// BindResidentAuthority binds a device to one backend identity. A broker's
// resident set is host-wide, so two independent backends must not each submit
// their own partial /running result as if it were complete. Multiple adapters
// may bind the same identity; a different identity is rejected fail-closed.
//
// The call queues behind the host gate without a bound; use
// BindResidentAuthorityContext when the wait must be cancellable.
func (b *Broker) BindResidentAuthority(device, authority string) error {
	return b.BindResidentAuthorityContext(context.Background(), device, authority)
}

// BindResidentAuthorityContext is BindResidentAuthority with a bound for its
// wait on the host gate; a context that ends while queued returns a *WaitError
// wrapping ctx.Err and no binding is made.
func (b *Broker) BindResidentAuthorityContext(ctx context.Context, device, authority string) error {
	if authority == "" {
		return fmt.Errorf("%w: authority is required", ErrInvalidRequest)
	}
	if err := b.gate.lock(ctx, waiterMeta{kind: "configure", device: device}); err != nil {
		return err
	}
	defer b.gate.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[device]
	if d == nil {
		return fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	if d.authority != "" && d.authority != authority {
		return fmt.Errorf("%w: device=%s existing=%q requested=%q", ErrAuthorityConflict, device, d.authority, authority)
	}
	d.authority = authority
	return nil
}

// MarkUncertain invalidates freshness without discarding the last accounting.
// Existing leases remain visible and pinned work is never implicitly released;
// only new grants are gated until a successful complete observation arrives.
//
// The call queues behind the host gate without a bound; use
// MarkUncertainContext when the wait must be cancellable.
func (b *Broker) MarkUncertain(device string) error {
	return b.MarkUncertainContext(context.Background(), device)
}

// MarkUncertainContext is MarkUncertain with a bound for its wait on the host
// gate; a context that ends while queued returns a *WaitError wrapping ctx.Err
// and freshness is not changed.
func (b *Broker) MarkUncertainContext(ctx context.Context, device string) error {
	if err := b.gate.lock(ctx, waiterMeta{kind: "configure", device: device}); err != nil {
		return err
	}
	defer b.gate.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.markUncertainLocked(device)
}

func (b *Broker) markUncertainLocked(device string) error {
	d := b.devices[device]
	if d == nil {
		return fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	d.uncertain = true
	return nil
}

// Evictable returns idle, observed, unpinned models in deterministic order.
// Callers own the backend-specific unload and must reconcile again before a
// grant. A model with any lease is retained, even if it is not pinned.
//
// The call queues behind the host gate without a bound; use EvictableContext
// when the wait must be cancellable.
func (b *Broker) Evictable(device string) ([]Resident, error) {
	return b.EvictableContext(context.Background(), device)
}

// EvictableContext is Evictable with a bound for its wait on the host gate; a
// context that ends while queued returns a *WaitError wrapping ctx.Err.
func (b *Broker) EvictableContext(ctx context.Context, device string) ([]Resident, error) {
	if err := b.gate.lock(ctx, waiterMeta{kind: "evict", device: device}); err != nil {
		return nil, err
	}
	defer b.gate.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[device]
	if d == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	if d.requireReconcile && d.uncertain {
		return nil, fmt.Errorf("%w: device=%s", ErrReconcileNeeded, device)
	}
	if d.evictionFault != "" {
		return nil, fmt.Errorf("%w: device=%s %s", ErrEvictionDisabled, device, d.evictionFault)
	}
	out := make([]Resident, 0)
	for name, m := range d.models {
		if m.resident && m.observed && !m.pending && len(m.leases) == 0 && !modelPinned(m) {
			out = append(out, Resident{Model: name, Bytes: m.bytes})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	if len(out) == 0 {
		return nil, ErrNoEvictable
	}
	return out, nil
}

// ReconcileResidentSet applies an authoritative, complete observation for one
// device. Existing cold pending loads are intentionally retained: their load
// completion may race the observation. Missing idle residents lose their
// charge; pinned reservations remain until their active leases release, but
// are marked non-resident so a later grant cannot adopt stale residency.
//
// The call queues behind the host gate without a bound; use
// ReconcileResidentSetContext when the wait must be cancellable.
func (b *Broker) ReconcileResidentSet(device string, residents []Resident) error {
	return b.ReconcileResidentSetContext(context.Background(), device, residents)
}

// ReconcileResidentSetContext is ReconcileResidentSet with a bound for its
// wait on the host gate. A context that ends while the call is still queued
// returns a *WaitError wrapping ctx.Err and the observation is NOT applied
// (callers must not treat that error as a refused reconcile).
func (b *Broker) ReconcileResidentSetContext(ctx context.Context, device string, residents []Resident) error {
	if err := b.gate.lock(ctx, waiterMeta{kind: "reconcile", device: device}); err != nil {
		return err
	}
	defer b.gate.unlock()
	return b.reconcileResidentSet(device, residents)
}

func (b *Broker) reconcileResidentSet(device string, residents []Resident) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	d := b.devices[device]
	if d == nil {
		return fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	seen := make(map[string]int64, len(residents))
	for _, r := range residents {
		if r.Model == "" || r.Bytes <= 0 {
			return fmt.Errorf("%w: resident model and positive bytes are required", ErrInvalidRequest)
		}
		if _, duplicate := seen[r.Model]; duplicate {
			return fmt.Errorf("%w: duplicate resident %s", ErrInvalidRequest, r.Model)
		}
		seen[r.Model] = r.Bytes
	}
	// Work on a proposed total first, so a failed reconciliation is atomic.
	used := int64(0)
	for name, m := range d.models {
		if bytes, present := seen[name]; present {
			used += bytes
		} else if m.pending || modelPinned(m) {
			used += m.bytes
		}
	}
	for name, bytes := range seen {
		if _, known := d.models[name]; !known {
			used += bytes
		}
	}
	if used > d.capacity {
		return fmt.Errorf("%w: reconciliation needs=%d capacity=%d", ErrNoCapacity, used, d.capacity)
	}
	d.observed = true
	d.uncertain = false
	for name, m := range d.models {
		bytes, present := seen[name]
		if present {
			m.bytes, m.resident, m.pending, m.observed = bytes, true, false, true
			continue
		}
		// A complete observation proves this model is no longer resident even
		// when a pinned lease keeps its reservation alive for in-flight work.
		// Leaving Resident=true here would let the next grant adopt stale
		// residency and skip the backend load.
		m.resident = false
		m.observed = false
		if m.pending || modelPinned(m) {
			continue
		}
		b.invalidateModelLocked(d, name, m)
	}
	for name, bytes := range seen {
		if _, known := d.models[name]; !known {
			d.models[name] = &model{bytes: bytes, resident: true, observed: true, leases: map[string]*lease{}}
		}
	}
	d.used = used
	return nil
}

func modelPinned(m *model) bool {
	for _, l := range m.leases {
		if l.valid && l.pins > 0 {
			return true
		}
	}
	return false
}

// Pin prevents expiry of a valid lease until a matching Unpin.  Pinning is a
// reference count, so independently composed users can safely share a lease.
func (b *Broker) Pin(id string) error { return b.changePin(id, 1) }

// Unpin removes one pin from a lease.
func (b *Broker) Unpin(id string) error { return b.changePin(id, -1) }

func (b *Broker) changePin(id string, delta int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	l := b.leases[id]
	if l == nil || !l.valid {
		return fmt.Errorf("%w: %s", ErrLeaseNotFound, id)
	}
	if delta < 0 && l.pins == 0 {
		return fmt.Errorf("%w: %s", ErrPinUnderflow, id)
	}
	l.pins += delta
	return nil
}

// Touch extends an existing lease.  Zero uses the broker default; negative
// makes the lease non-expiring.  It never changes its reservation charge.
func (b *Broker) Touch(id string, ttl time.Duration) (Lease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.expireLocked(now)
	l := b.leases[id]
	if l == nil || !l.valid {
		return Lease{}, fmt.Errorf("%w: %s", ErrLeaseNotFound, id)
	}
	l.expires = expiry(now, effectiveTTL(ttl, b.defaultTTL))
	return copyLease(l), nil
}

// Release drops a lease.  It is idempotent: a stale or already released ID is
// harmless.  A model's charge goes away only after its last lease, unless it
// is independently present in the reconciled resident set.
func (b *Broker) Release(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	b.releaseLocked(id)
}

// ReportOOM invalidates a failed model load and releases its reservation.  It
// returns the lease IDs made invalid, which lets callers fail their work.
func (b *Broker) ReportOOM(device, modelName string) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	d := b.devices[device]
	if d == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoDevice, device)
	}
	m := d.models[modelName]
	if m == nil {
		return nil, nil
	}
	ids := make([]string, 0, len(m.leases))
	for id := range m.leases {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	b.invalidateModelLocked(d, modelName, m)
	return ids, nil
}

// Waiters reports the admissions currently queued behind the host gate, in
// arrival order, with each one's queue position and, when the caller gave one,
// its own bound (context deadline). It is the bounded-waiting diagnostic: an
// operator can see that an admission for model X is queued behind a lifecycle
// for model Y instead of only observing that it has not completed.
func (b *Broker) Waiters() []Waiter {
	b.gate.mu.Lock()
	defer b.gate.mu.Unlock()
	return b.gate.snapshotLocked()
}

// Snapshot performs an expiry sweep then returns a deep, deterministic view.
func (b *Broker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	out := Snapshot{}
	for name, d := range b.devices {
		ds := DeviceSnapshot{Device: name, Capacity: d.capacity, Used: d.used, Free: d.capacity - d.used, Observed: d.observed, Uncertain: d.uncertain, EvictionFault: d.evictionFault, EvictionVerified: d.evictionVerified}
		for modelName, m := range d.models {
			ds.Models = append(ds.Models, ModelSnapshot{Model: modelName, Bytes: m.bytes, Resident: m.resident, Pending: m.pending, Leases: len(m.leases)})
		}
		sort.Slice(ds.Models, func(i, j int) bool { return ds.Models[i].Model < ds.Models[j].Model })
		out.Devices = append(out.Devices, ds)
	}
	for _, l := range b.leases {
		out.Leases = append(out.Leases, copyLease(l))
	}
	sort.Slice(out.Devices, func(i, j int) bool { return out.Devices[i].Device < out.Devices[j].Device })
	sort.Slice(out.Leases, func(i, j int) bool { return out.Leases[i].ID < out.Leases[j].ID })
	return out
}

func (b *Broker) releaseLocked(id string) {
	l := b.leases[id]
	if l == nil {
		return
	}
	delete(b.leases, id)
	l.valid = false
	d := b.devices[l.device]
	if d == nil {
		return
	}
	m := d.models[l.model]
	if m == nil {
		return
	}
	delete(m.leases, id)
	if len(m.leases) == 0 && !m.observed {
		delete(d.models, l.model)
		d.used -= m.bytes
	}
}

func (b *Broker) invalidateModelLocked(d *device, name string, m *model) {
	for id, l := range m.leases {
		l.valid = false
		delete(b.leases, id)
	}
	delete(d.models, name)
	d.used -= m.bytes
}

func (b *Broker) expireLocked(now time.Time) {
	for id, l := range b.leases {
		if l.pins == 0 && !l.expires.IsZero() && !now.Before(l.expires) {
			b.releaseLocked(id)
		}
	}
}

func effectiveTTL(ttl, fallback time.Duration) time.Duration {
	if ttl == 0 {
		return fallback
	}
	return ttl
}
func expiry(now time.Time, ttl time.Duration) time.Time {
	if ttl < 0 {
		return time.Time{}
	}
	return now.Add(ttl)
}
func sameRequest(a, b AcquireRequest, fallback time.Duration) bool {
	return a.ID == b.ID && a.Device == b.Device && a.Model == b.Model && a.Bytes == b.Bytes && effectiveTTL(a.TTL, fallback) == effectiveTTL(b.TTL, fallback)
}
func copyLease(l *lease) Lease {
	return Lease{ID: l.id, RequestID: l.requestID, Device: l.device, Model: l.model, Bytes: l.bytes, ExpiresAt: l.expires, Pinned: l.pins, Valid: l.valid}
}
