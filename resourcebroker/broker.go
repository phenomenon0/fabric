// Package resourcebroker serializes GPU/accelerator residency decisions for a
// single host.  It is deliberately local: callers still perform the actual
// load and report the result back through ReconcileResidentSet or ReportOOM.
package resourcebroker

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrInvalidRequest  = errors.New("resourcebroker: invalid request")
	ErrNoDevice        = errors.New("resourcebroker: unknown device")
	ErrNoCapacity      = errors.New("resourcebroker: insufficient device capacity")
	ErrLeaseNotFound   = errors.New("resourcebroker: unknown lease")
	ErrRequestConflict = errors.New("resourcebroker: request ID was reused with different parameters")
	ErrPinUnderflow    = errors.New("resourcebroker: lease is not pinned")
)

// Config names the devices managed by this host.  Values are bytes of capacity.
// Clock is primarily useful to make expiry behavior deterministic in tests.
type Config struct {
	Devices    map[string]int64
	DefaultTTL time.Duration
	Clock      func() time.Time
}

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
	Models   []ModelSnapshot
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

type Broker struct {
	mu         sync.Mutex // serializes every state transition and expiry sweep
	devices    map[string]*device
	requests   map[string]requestRecord
	leases     map[string]*lease
	defaultTTL time.Duration
	now        func() time.Time
}

type device struct {
	capacity int64
	used     int64
	models   map[string]*model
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
	for name, capacity := range c.Devices {
		if name == "" || capacity < 0 {
			panic("resourcebroker: devices need non-empty names and non-negative capacity")
		}
		b.devices[name] = &device{capacity: capacity, models: map[string]*model{}}
	}
	return b
}

// Acquire reserves a cold model once, adopts an observed resident without a
// new charge, or joins an existing pending load.  The caller that receives
// ColdPending should initiate the load; all callers may safely retry by ID.
func (b *Broker) Acquire(r AcquireRequest) (AcquireResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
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

// ReconcileResidentSet applies an authoritative, complete observation for one
// device.  Existing cold pending loads are intentionally retained: their load
// completion may race the observation.  Missing observed residents lose their
// charge and invalidate their leases.
func (b *Broker) ReconcileResidentSet(device string, residents []Resident) error {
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
	for name, m := range d.models {
		bytes, present := seen[name]
		if present {
			m.bytes, m.resident, m.pending, m.observed = bytes, true, false, true
			continue
		}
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

// Snapshot performs an expiry sweep then returns a deep, deterministic view.
func (b *Broker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(b.now())
	out := Snapshot{}
	for name, d := range b.devices {
		ds := DeviceSnapshot{Device: name, Capacity: d.capacity, Used: d.used, Free: d.capacity - d.used}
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
