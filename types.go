// Package fabric is a Go-native typed work fabric: declare capabilities and
// resources, submit work, let the runtime place it with fenced leases.
//
// This file is BLUEPRINT §4.1 — the core types every other package speaks.
package fabric

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/internal/res"
)

// Well-known Resources keys (BLUEPRINT §4.1). Anything else is a custom unit;
// an exclusive unit is a custom key with capacity 1 ("window.level10000": 1).
const (
	CPUMilli  = "cpu_milli"
	RAMBytes  = "ram_bytes"
	GPUMilli  = "gpu_milli"
	VRAMBytes = "vram_bytes"
	DiskBytes = "disk_bytes"
)

// Resources is one int64 map, not a struct, in milli-units and bytes.
// Integers, never floats: 0.1+0.2 GPUs must fit on a 0.3 GPU node.
type Resources map[string]int64

// Fits reports whether in can be carved out of r: for every key in in,
// in[k] <= r[k]. A key r does not advertise reads 0, so asking for a resource
// this node never declared always fails — that is the point, an undeclared
// exclusive unit ("radio.ibss") must not be silently available.
func (r Resources) Fits(in Resources) bool { return res.Fits(r, in) }

// Sub returns r - o over the union of both key sets. Keys present only in o
// go negative rather than vanishing, so an over-subscription is visible to the
// caller instead of rounding away to zero.
func (r Resources) Sub(o Resources) Resources { return res.Sub(r, o) }

// Frac is r[k] as a fraction of total[k], for scoring in placement (§8).
//
// An undeclared total is 1, not 0. §8's only use is the VRAM-pressure term,
// `s -= 10 * (1 - w.free().Frac(w.total, vram_bytes))`, and a node that
// advertises no vram_bytes at all — Hetzner, the Pi — has no VRAM pressure, not
// total VRAM pressure. Answering 0 there would take the full penalty off the
// GPU box and put it on the CPU box, so a capability that needs no GPU
// (browser.fetch, vector.search) would prefer omen over the machine with
// nothing else to do, on a term that is meaningless for both.
//
// ponytail: the whole of nothing is available. If a caller ever needs "fraction
// *used*" instead, it wants 1-Frac, not a second sense of this function.
func (r Resources) Frac(total Resources, k string) float64 { return res.Frac(r, total, k) }

// Cost is what a metered capability charges, in micro-USD (BLUEPRINT §8.5).
// Zero for local hardware.
type Cost struct {
	PerCall int64
	PerUnit int64
	Unit    string // "token", "second", "image"; "" when PerUnit == 0
}

// Estimate is what admission compares against MaxCost and the queue budget.
func (c Cost) Estimate(units int64) int64 { return c.PerCall + c.PerUnit*units }

// WorkerID is "<node>/<boot_id>": a changed boot_id is a different worker and
// invalidates every reservation it held.
type WorkerID string

// TaskID is a ULID.
type TaskID string

// Lease is the fence (Invariant I). Only Epoch may act on the task.
type Lease struct {
	Owner WorkerID
	Epoch uint64
	Until time.Time
}

// ObjectRef names bulk data by content, so it never enters the coordinator
// (Invariant III). Hash is a cowrie multihash, "1220" + 64 hex (SHA-256).
type ObjectRef struct {
	Hash   string
	Size   uint64
	Schema string // proto full name, "" for raw bytes
}

// Reliability, Backpressure and StreamPriority are the explicit policy every
// stream must state (Invariant V): no unbounded buffers anywhere.
type Reliability int

const (
	Reliable Reliability = iota
	BestEffort
)

type Backpressure int

const (
	Block Backpressure = iota
	DropOldest
	KeepLatest
)

// StreamPriority is BLUEPRINT §4.1's StreamPolicy.Priority. It is not named
// Priority because §4 already uses that identifier for the TaskOption.
type StreamPriority int

const (
	Control StreamPriority = iota
	Data
	Bulk
)

type StreamPolicy struct {
	Reliability  Reliability
	Backpressure Backpressure
	Priority     StreamPriority
	Buffer       int
}

// Risk and SideEffect are the two axes a capability declares. They are strings
// because that is how they travel (§6 Capability.risk / .side_effect) and
// because an unknown value from a newer peer must survive the round trip.
type Risk string

const (
	RiskReadOnly    Risk = "read_only"
	RiskLowWrite    Risk = "low_write"
	RiskMediumWrite Risk = "medium_write"
	RiskHighWrite   Risk = "high_write"
	RiskSensitive   Risk = "sensitive"
	RiskDangerous   Risk = "dangerous"
)

type SideEffect string

const (
	SideEffectNone              SideEffect = "none"
	SideEffectReversible        SideEffect = "reversible"
	SideEffectPersistent        SideEffect = "persistent"
	SideEffectExternal          SideEffect = "external"
	SideEffectDestructive       SideEffect = "destructive"
	SideEffectSecuritySensitive SideEffect = "security_sensitive"
)

// Capability is what a worker provides (BLUEPRINT §4).
type Capability struct {
	Name       string            // "llm.generate", "browser.fetch", "display.cast"
	Attrs      map[string]string // model=qwen3.6, loaded=true, ctx=16384
	Requires   Resources         // per-call reservation (Invariant II)
	Cost       Cost              // micro-USD; zero for local hardware
	Idempotent bool              // safe to re-run after a lost lease
	Risk       Risk
	SideEffect SideEffect
	Timeout    time.Duration
	Redact     func(proto.Message) proto.Message // for logs
}

// The eight task states (BLUEPRINT §5.1) and the thirteen task_event types
// (§5.2's twelve plus HELD, disclosed in §21). Both vocabularies are protocol, not implementation detail: the
// states are the CHECK constraint in the tasks table and the event types are
// what Watch consumers branch on, so store/, sched/ and worker/ must all spell
// them identically or a typo produces an event nothing ever matches.
const (
	StatePending   = "pending"
	StateEligible  = "eligible"
	StateLeased    = "leased"
	StateRunning   = "running"
	StateBlocked   = "blocked"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
	StateCancelled = "cancelled"
)

const (
	EventSubmitted    = "SUBMITTED"
	EventAdmitted     = "ADMITTED"
	EventAssigned     = "ASSIGNED"
	EventStarted      = "STARTED"
	EventProgress     = "PROGRESS"
	EventRenewed      = "RENEWED"
	EventCompleted    = "COMPLETED"
	EventFailed       = "FAILED"
	EventBlocked      = "BLOCKED"
	EventResumed      = "RESUMED"
	EventCancelled    = "CANCELLED"
	EventLeaseExpired = "LEASE_EXPIRED"
	// EventHeld is the thirteenth, added in phase 1 stage 1 (§21): §7 and §8.5
	// refuse a task at admission and leave it pending with the reason on the
	// row, and with no journal row for it a caller watching the task saw
	// nothing at all happen. It is not a state change — the task is still
	// pending — which is why none of §5.2's twelve fit.
	EventHeld = "HELD"
)

// TaskEvent is one row of a task's journal, replayed by Watch.
type TaskEvent struct {
	TaskID  TaskID
	Seq     uint64
	Epoch   uint64
	Type    string
	At      time.Time
	Payload proto.Message
}
