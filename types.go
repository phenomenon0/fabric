// Package fabric is a Go-native typed work fabric: declare capabilities and
// resources, submit work, let the runtime place it with fenced leases.
//
// This file is BLUEPRINT §4.1 — the core types every other package speaks.
package fabric

import (
	"fmt"
	"strconv"
	"strings"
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

// resourceUnits are the suffixes ParseResources accepts. Binary only: every
// resource the blueprint names in bytes (§8.3's vram_bytes) is a hardware
// quantity, and a card advertised as 24GB when it has 24GiB is a reservation
// that fits on paper and OOMs on the node.
var resourceUnits = map[string]int64{
	"": 1, "Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40,
	"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40,
}

// ParseResources reads "vram_bytes=24GiB,cpu_milli=8000" into Resources.
//
// It exists because capacity a node does not declare is capacity placement
// cannot use: §8's filter reads a key missing from Total as zero, so a GPU node
// with no vram_bytes is refused every llm.generate on the machine it is meant
// to serve. Nothing probes the card — reading VRAM means cgo or shelling out to
// nvidia-smi, and on this fleet llama-swap is the arbiter anyway (Invariant
// XI); the operator who wrote the unit file knows the number.
//
// Lives here, not in cmd/fabric-worker, because cmd/fabricd's §13.2 -parent-
// resources flag needs it too and a function in package main is unreachable
// from a second main.
func ParseResources(s string) (Resources, error) {
	out := Resources{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("resource %q is not key=value", part)
		}
		digits := strings.IndexFunc(v, func(r rune) bool { return r < '0' || r > '9' })
		suffix := ""
		if digits >= 0 {
			v, suffix = v[:digits], v[digits:]
		}
		mul, known := resourceUnits[suffix]
		if !known {
			return nil, fmt.Errorf("resource %q: unknown unit %q (want one of Ki/Mi/Gi/Ti[B])", part, suffix)
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("resource %q: %w", part, err)
		}
		out[k] = n * mul
	}
	return out, nil
}

// Cost is what a metered capability charges, in micro-USD (BLUEPRINT §8.5).
// Zero for local hardware.
type Cost struct {
	PerCall int64
	PerUnit int64
	Unit    string // "token", "second", "image"; "" when PerUnit == 0
}

// Estimate is what admission compares against MaxCost and the queue budget.
// Invalid or overflowing estimates saturate instead of wrapping negative and
// bypassing a ceiling. Submit uses estimate directly so it can return a coded
// validation error rather than accepting the saturated value.
func (c Cost) Estimate(units int64) int64 {
	if v, ok := c.estimate(units); ok {
		return v
	}
	return int64(^uint64(0) >> 1)
}

// estimate is the checked form used at admission. Cost and unit counts are
// non-negative; false means malformed pricing or signed overflow.
func (c Cost) estimate(units int64) (int64, bool) {
	const maxInt64 = int64(^uint64(0) >> 1)
	if c.PerCall < 0 || c.PerUnit < 0 || units < 0 {
		return 0, false
	}
	if c.PerUnit != 0 && units > (maxInt64-c.PerCall)/c.PerUnit {
		return 0, false
	}
	return c.PerCall + c.PerUnit*units, true
}

// WorkerID is "<node>.<boot_id>": a changed boot_id is a different worker and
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
	// Delegates is the explicit allow-list of child capabilities handlers for
	// this capability may request through DelegateBytes. Empty means no
	// delegation; workers never receive ambient authority to submit work.
	Delegates []string
	// Resumable is the typed continuation marker (contract §5: "declared
	// continuation-capable handler"): a handler of a resumable capability
	// replays from a durable journal/checkpoint after an interruption, which is
	// what makes parking an attempt on a delegated child (RequireDependency)
	// safe. It is a contract field: it rides the advert fingerprint exactly
	// like Risk and Idempotent.
	Resumable bool
	// CancelPolicy is what user-cancelling (or deadline-expiring) a task of
	// this capability does to its delegated children. CancelOwnedDescendants
	// makes the task own its children: when it is cancelled and no other live
	// parent depends on a child, the child is cancelled too. CancelDetach (the
	// default) leaves children running. Attempt loss, approval waits and
	// dependency waits never cancel the parent row, so they never cascade.
	CancelPolicy string
	Redact       func(proto.Message) proto.Message // for logs
}

// Owned-descendant cancellation policies for Capability.CancelPolicy.
const (
	// CancelDetach leaves a task's delegated children running when the task is
	// cancelled. It is the default and the pre-ownership behaviour.
	CancelDetach = "detach"
	// CancelOwnedDescendants makes a task own the children it delegated: when
	// the task is cancelled and no other live parent depends on a child, that
	// child is cancelled with it.
	CancelOwnedDescendants = "owned_descendants"
)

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
