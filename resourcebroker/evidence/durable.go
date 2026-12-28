package evidence

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// Durable wiring: the engine can mirror every outcome into the store's
// append-only evidence_events table (schema rev 4) so raw observations survive
// a coordinator/worker restart and adjustments reconstruct from their source
// cursors. The store is a durability sink, never a second source of truth
// while this process lives: memory stays authoritative for scoring, and the
// durable rows let a fresh engine rebuild byte-identical buckets (same EWMA
// window, same all-time counters, same provenance cursors).
//
// Append policy: the durable row is written BEFORE the outcome is applied in
// memory, so a failed append fails the Record loudly and leaves the in-memory
// state untouched — memory is never ahead of the durable log, and a caller
// that sees the error knows the outcome was not recorded anywhere. There is no
// silent half-apply.

var (
	// ErrNoDurableBackend means Rebuild was called on an engine with no store
	// attached.
	ErrNoDurableBackend = errors.New("evidence: rebuild requires a durable backend")
)

// storeKeyOf maps an engine bucket key onto the store's column shape.
func storeKeyOf(k Key) store.EvidenceKey {
	return store.EvidenceKey{Provider: k.Provider, Capability: k.Contract.Capability,
		Model: k.Contract.Model, Runtime: k.Contract.Runtime}
}

// durableEvent maps one RecordInput onto the store event row. Only typed
// fields cross: kind token, whole-millisecond latency, optional pressure
// (NaN -> NULL), short code, policy version and the caller-clock timestamp.
func (s *Store) durableEvent(in RecordInput, at time.Time) store.EvidenceEvent {
	var pressure *float64
	if !math.IsNaN(in.Pressure) {
		v := in.Pressure
		pressure = &v
	}
	return store.EvidenceEvent{
		Key:           storeKeyOf(in.Key),
		Kind:          in.Kind.String(),
		LatencyMS:     in.Latency.Milliseconds(),
		Pressure:      pressure,
		Code:          in.Code,
		PolicyVersion: s.policy.Version,
		RecordedAtMS:  at.UnixMilli(),
	}
}

// Rebuild reconstructs one comparable bucket from the durable backend by
// replaying its stored events in ascending sequence order, so a fresh engine
// reproduces the pre-restart buckets exactly (EWMA window, all-time counters
// and provenance cursors). The in-memory bucket for the key is reset first,
// which makes Rebuild idempotent and safe to call for every key the caller
// tracks after construction. It returns the number of events replayed.
func (s *Store) Rebuild(key Key) (int, error) {
	if s.backend == nil {
		return 0, fmt.Errorf("%w", ErrNoDurableBackend)
	}
	// Reset any pre-existing bucket so a second rebuild replays cleanly.
	s.mu.Lock()
	delete(s.buckets, key)
	s.mu.Unlock()

	total := 0
	from := uint64(0)
	dk := storeKeyOf(key)
	for {
		page, err := s.backend.ReadEvidenceEvents(dk, from, 256)
		if err != nil {
			return total, err
		}
		for _, se := range page.Events {
			kind, ok := kindFromString(se.Event.Kind)
			if !ok {
				return total, fmt.Errorf("evidence: stored kind %q is not a known outcome", se.Event.Kind)
			}
			latency := time.Duration(se.Event.LatencyMS) * time.Millisecond
			pressure := math.NaN()
			if se.Event.Pressure != nil {
				pressure = *se.Event.Pressure
			}
			s.apply(se.Seq, time.UnixMilli(se.Event.RecordedAtMS), RecordInput{
				Key: Key{Provider: se.Event.Key.Provider, Contract: Contract{
					Capability: se.Event.Key.Capability, Model: se.Event.Key.Model, Runtime: se.Event.Key.Runtime}},
				Kind:     kind,
				Latency:  latency,
				Pressure: pressure,
				Code:     se.Event.Code,
			})
			total++
		}
		if !page.More {
			break
		}
		from = page.NextSeq
	}
	return total, nil
}

// kindFromString maps the durable kind token back onto an OutcomeKind.
func kindFromString(s string) (OutcomeKind, bool) {
	switch s {
	case "success":
		return KindSuccess, true
	case "failure":
		return KindFailure, true
	case "user_cancel":
		return KindUserCancel, true
	case "approval_wait":
		return KindApprovalWait, true
	case "dependency_wait":
		return KindDependencyWait, true
	default:
		return 0, false
	}
}
