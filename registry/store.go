package registry

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
)

// row is the internal state of one object. Caps is the complete current
// capability set; it is replaced wholesale on every applied observation and
// never mutated in place, so a reader holding the read lock always sees one
// whole set.
type row struct {
	generation      string
	address         string
	caps            map[string]Capability
	firstObservedAt int64
	lastObservedAt  int64
}

// Store is the fabric-side registry projection: a concurrent map from stable
// object identity to {current route, observed boot/source generation, current
// capability set}, plus the dispatch recheck over it.
//
// A Store is safe for concurrent use. All reads take the read lock, Apply
// takes the write lock, and capability sets are replaced atomically under it,
// so no reader ever observes a torn mix of two observations.
//
// With a directory (Open(dir)), every successful Apply first persists the
// proposed state to dir/objects.json (atomic temp-file + rename) and only
// then commits it, so a persistence failure leaves the in-memory state
// unchanged. Open("") returns a memory-only store.
type Store struct {
	dir  string
	mu   sync.RWMutex
	rows map[ObjectID]*row
	// byAddr indexes the object bound to each non-empty route address so a
	// dispatch boundary can resolve "which object serves this address" in O(1)
	// instead of scanning every row per send (FNDW7-06). A row keeps its
	// address after withdrawal (offline objects retain identity and route
	// knowledge), so the index covers available AND withdrawn rows; the caller
	// reads the row's Availability. Two rows claiming one address resolve
	// last-applied-wins under the write lock (see FNDW7-07).
	byAddr map[string]ObjectID
}

// Open returns an empty Store. dir == "" keeps the store in memory only;
// otherwise dir is created if needed (0700) and any existing snapshot is
// loaded (see snapshot.go for the format and bounds).
func Open(dir string) (*Store, error) {
	s := &Store{dir: dir, rows: map[ObjectID]*row{}, byAddr: map[string]ObjectID{}}
	if dir == "" {
		return s, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("fabric/registry: create state dir: %w", err)
	}
	rows, err := loadSnapshot(dir)
	if err != nil {
		return nil, err
	}
	s.rows = rows
	s.reindexAllLocked()
	return s, nil
}

// Apply atomically applies one observation to one object. It is the only
// mutation path; every change this package makes to discovery state goes
// through it (Sync fans out to it), so there is exactly one place where the
// mechanics rules live:
//
//   - the first observation of an object mints its identity row;
//   - a newer observation fully replaces route, generation and the whole
//     capability set in one atomic step (atomic capability replacement);
//   - an observation older than the object's current state is refused with
//     ErrStaleObservation before anything is changed — a stale observation
//     can neither rewrite newer state nor re-arm withdrawn availability;
//   - an empty capability set is a withdrawal: the object keeps its identity
//     row and generation but immediately stops being available.
//
// Apply never reads the wall clock; ordering comes entirely from
// Observation.ObservedAtMS, so behaviour is deterministic.
func (s *Store) Apply(ctx context.Context, obs Observation) error {
	if err := validateObservation(obs); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dir == "" {
		prev := previousAddress(s.rows, obs.Object)
		if err := s.applyLocked(s.rows, obs); err != nil {
			return err
		}
		s.reindexObjectLocked(obs.Object, prev)
		return nil
	}
	// Durable stores commit the proposed state to the snapshot *before* the
	// in-memory swap, so a persistence failure leaves memory unchanged.
	prev := previousAddress(s.rows, obs.Object)
	next := cloneRows(s.rows)
	if err := s.applyLocked(next, obs); err != nil {
		return err
	}
	if err := writeSnapshot(s.dir, next); err != nil {
		return err
	}
	s.rows = next
	s.reindexObjectLocked(obs.Object, prev)
	return nil
}

// previousAddress returns the address the row for id held before this apply
// ("" for a new object), so the index can drop exactly the old entry instead
// of scanning every indexed address (FNDW8-04).
func previousAddress(rows map[ObjectID]*row, id ObjectID) string {
	if r := rows[id]; r != nil {
		return r.address
	}
	return ""
}

// reindexObjectLocked re-syncs the address index for one object after its row
// changed, touching only the old and new address entries (O(1) amortized —
// FNDW8-04). Callers hold the write lock.
func (s *Store) reindexObjectLocked(id ObjectID, prevAddr string) {
	r := s.rows[id]
	if prevAddr != "" && (r == nil || r.address == "" || r.address != prevAddr) {
		if s.byAddr[prevAddr] == id {
			delete(s.byAddr, prevAddr)
		}
	}
	if r == nil || r.address == "" {
		return
	}
	s.byAddr[r.address] = id // last-apply-wins if two rows claim one address
}

// reindexAllLocked rebuilds the index from scratch (Open from snapshot) in
// the same deterministic order live applies resolve duplicate addresses:
// rows sorted by (lastObservedAt, object) ascending are bound last-wins, which
// reproduces a Sync-applied roster (FNDW8-05). Callers hold the write lock.
func (s *Store) reindexAllLocked() {
	clear(s.byAddr)
	ids := make([]ObjectID, 0, len(s.rows))
	for id := range s.rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := s.rows[ids[i]], s.rows[ids[j]]
		if a.lastObservedAt != b.lastObservedAt {
			return a.lastObservedAt < b.lastObservedAt
		}
		return ids[i] < ids[j]
	})
	for _, id := range ids {
		if r := s.rows[id]; r.address != "" {
			s.byAddr[r.address] = id
		}
	}
}

// validateObservation checks the structural invariants every observation must
// satisfy, independent of any current state.
func validateObservation(obs Observation) error {
	if obs.Object == "" {
		return invalidObs("empty object id")
	}
	if obs.Generation == "" {
		return invalidObs("empty generation")
	}
	if obs.ObservedAtMS <= 0 {
		return invalidObs("%s: observedAtMs must be > 0 (got %d)", obs.Object, obs.ObservedAtMS)
	}
	if len(obs.Capabilities) > 0 && obs.Address == "" {
		return invalidObs("%s: capabilities require a current route (non-empty address)", obs.Object)
	}
	seen := make(map[string]bool, len(obs.Capabilities))
	for _, c := range obs.Capabilities {
		if c.ID == "" {
			return invalidObs("%s: capability with empty id", obs.Object)
		}
		if c.Type == "" {
			return invalidObs("%s: capability %q has empty type", obs.Object, c.ID)
		}
		if seen[c.ID] {
			return invalidObs("%s: duplicate capability id %q", obs.Object, c.ID)
		}
		seen[c.ID] = true
	}
	return nil
}

// applyLocked applies obs to rows. Callers hold the write lock (or pass a
// private clone). rows is mutated in place.
func (s *Store) applyLocked(rows map[ObjectID]*row, obs Observation) error {
	r := rows[obs.Object]
	if r != nil && obs.ObservedAtMS < r.lastObservedAt {
		return fmt.Errorf("%w: %s observation at %d is older than current state at %d",
			ErrStaleObservation, obs.Object, obs.ObservedAtMS, r.lastObservedAt)
	}
	if r == nil {
		r = &row{}
		r.firstObservedAt = obs.ObservedAtMS
		rows[obs.Object] = r
	}
	r.generation = obs.Generation
	r.address = obs.Address
	caps := make(map[string]Capability, len(obs.Capabilities))
	for _, c := range obs.Capabilities {
		caps[c.ID] = c
	}
	r.caps = caps
	r.lastObservedAt = obs.ObservedAtMS
	return nil
}

// cloneRows deep-copies the row map (caps maps included).
func cloneRows(rows map[ObjectID]*row) map[ObjectID]*row {
	out := make(map[ObjectID]*row, len(rows))
	for id, r := range rows {
		nr := &row{
			generation:      r.generation,
			address:         r.address,
			caps:            make(map[string]Capability, len(r.caps)),
			firstObservedAt: r.firstObservedAt,
			lastObservedAt:  r.lastObservedAt,
		}
		for k, c := range r.caps {
			nr.caps[k] = c
		}
		out[id] = nr
	}
	return out
}
