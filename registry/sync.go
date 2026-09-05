package registry

import (
	"context"
	"sort"
	"sync"
)

// Source is the fabric-side consumer contract with the authoritative object
// registry (in this deployment the ipad-lab/fleethub registry, which is
// read-only reference for fabric): a Source returns the full current observed
// roster. The fabric projection never mints identity or generation from an
// address; it only applies what a Source observes. A Source is expected to be
// deterministic for a given roster and otherwise to return an error rather
// than a partial view.
type Source interface {
	// Snapshot returns the complete current roster. Each Observation is a
	// whole-state statement about one object (see Observation).
	Snapshot(ctx context.Context) ([]Observation, error)
}

// Sync applies one full roster snapshot from src. Observations are applied in
// deterministic order — object ID, then observed time — and, within a single
// snapshot, only the newest observation per object is applied, so a roster
// that lists an object twice cannot smuggle an older statement past the
// freshness rule. Sync stops at the first refused observation (for example a
// registry that regressed its clock and now sends an observation older than
// the projection's state) and returns how many objects were applied before
// the refusal. A failed Snapshot applies nothing.
func (s *Store) Sync(ctx context.Context, src Source) (int, error) {
	roster, err := src.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	// Newest statement per object wins within one snapshot.
	latest := map[ObjectID]Observation{}
	for _, obs := range roster {
		cur, ok := latest[obs.Object]
		if !ok || newer(obs, cur) {
			latest[obs.Object] = obs
		}
	}
	ordered := make([]Observation, 0, len(latest))
	for _, obs := range latest {
		ordered = append(ordered, obs)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Object != ordered[j].Object {
			return ordered[i].Object < ordered[j].Object
		}
		return ordered[i].ObservedAtMS < ordered[j].ObservedAtMS
	})
	applied := 0
	for _, obs := range ordered {
		if err := s.Apply(ctx, obs); err != nil {
			return applied, err
		}
		applied++
	}
	return applied, nil
}

// newer reports whether a supersedes b as the newest statement about one
// object: strictly later observed time wins; equal times fall back to the
// generation token so the choice is deterministic.
func newer(a, b Observation) bool {
	if a.ObservedAtMS != b.ObservedAtMS {
		return a.ObservedAtMS > b.ObservedAtMS
	}
	return a.Generation > b.Generation
}

// SliceSource is a deterministic, in-memory Source for tests and for
// embedding a validated static roster (the "validated fleet routing seeds"
// the codex-era note describes): Set replaces the whole roster, Snapshot
// returns it. It is the fake registry the fabric-side consumer contract is
// tested against; there is no live fleet endpoint behind it.
type SliceSource struct {
	mu     sync.Mutex
	roster []Observation
	err    error
}

// NewSliceSource returns a Source holding the given roster.
func NewSliceSource(roster ...Observation) *SliceSource {
	return &SliceSource{roster: append([]Observation(nil), roster...)}
}

// Set atomically replaces the whole roster.
func (f *SliceSource) Set(roster ...Observation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.roster = append([]Observation(nil), roster...)
	f.err = nil
}

// Fail makes the next Snapshot return err, modelling a registry that is
// temporarily unreachable. Set clears the fault.
func (f *SliceSource) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// Snapshot returns the current roster, or the fault set by Fail.
func (f *SliceSource) Snapshot(ctx context.Context) ([]Observation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return append([]Observation(nil), f.roster...), nil
}

var _ Source = (*SliceSource)(nil)
