package halgw

// FNDW10-03/-04 session repairs (phase10-review): consumer grants bound to the
// session's registry-verified source at Open and enforcer-context stops; plus
// in-session expiry enforcement and session reclamation with a live-session
// cap. Deterministic clocks and fakes only.

import (
	"context"
	"sync"
	"testing"
	"time"
)

// viewSessionSpec returns a camera view session over node-x.cam/mock-g1 with
// the given consumer grants; expiry defaults just ahead of the fixture clock.
func viewSessionSpec(sessionID string, grantIDs ...string) SessionSpec {
	spec := camSpec(sessionID, []string{"consume"})
	spec.CurrentSourceGeneration = "mock-g1"
	// expiry must be ahead of nowFixture (Open refuses already-expired work)
	// but short enough for the expiry tests to cross with one clock step.
	spec.ExpiresAtMS = 1757000510000
	var consumers []SessionConsumer
	for _, g := range grantIDs {
		consumers = append(consumers, viewConsumer("job-viewer-"+g, g))
	}
	spec.Consumers = consumers
	return spec
}

// persistGrantOn issues a persist grant bound to entity/gen (recording path).
func persistGrantOn(m *memAuthority, id, entity, gen string) {
	g := fixtureGrant(id, "principal-7a-1", "persist")
	g.EntityID = entity
	g.Generation = gen
	m.grants[id] = g
	m.gens[entity] = gen
}

// consumeGrantOn issues a consume grant bound to entity/gen.
func consumeGrantOn(m *memAuthority, id, entity, gen string) {
	g := fixtureGrant(id, "principal-observe-1", "consume")
	g.EntityID = entity
	g.Generation = gen
	m.grants[id] = g
	m.gens[entity] = gen
}

// FNDW10-03: at Open, a consumer grant must be bound to the session's source
// object/generation — a consume grant for mic-B never authorizes a consumer on
// node-x.cam, and a grant pinned to a stale generation is refused.
func TestSSGrantMustBindToSessionSourceAtOpen(t *testing.T) {
	auth := newMemAuthority()
	consumeGrantOn(auth, "grant-off-object", "mic-B", "mock-g1")
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }, Auth: auth})

	spec := viewSessionSpec("ss-grant-bind-1", "grant-off-object")
	err := m.Open(context.Background(), spec)
	assertSessionReason(t, err, SessionReasonGrantSourceMismatch)
	if m.Len() != 0 {
		t.Fatalf("a refused open left %d sessions", m.Len())
	}

	// A grant bound to the session's source passes.
	consumeGrantOn(auth, "grant-on-source", "node-x.cam", "mock-g1")
	spec2 := viewSessionSpec("ss-grant-bind-2", "grant-on-source")
	if err := m.Open(context.Background(), spec2); err != nil {
		t.Fatalf("source-bound grant refused at open: %v", err)
	}

	// A grant pinned to a stale generation is refused at open.
	consumeGrantOn(auth, "grant-stale-gen", "node-x.cam", "mock-g2")
	spec3 := viewSessionSpec("ss-grant-bind-3", "grant-stale-gen")
	err = m.Open(context.Background(), spec3)
	assertSessionReason(t, err, SessionReasonStaleSourceGeneration)
}

// FNDW10-03: recording stops require the enforcing principal configured on the
// manager (the adapter/authority context) — naming the declared owner string
// is not enough, and a spec whose watchdog is owned by someone other than the
// enforcer is refused at open.
func TestSSStopRequiresEnforcerContext(t *testing.T) {
	auth := newMemAuthority()
	persistGrantOn(auth, "grant-rec", "node-x.cam", "mock-g1")
	m := NewSessionManager(SessionManagerConfig{
		Now:      func() time.Time { return nowFixture },
		Auth:     auth,
		Enforcer: "enforcer-halgw",
	})

	// The spec's watchdog must be owned by the enforcing principal.
	spec := camSpec("ss-stop-enf-1", []string{"consume", "persist"})
	spec.ExpiresAtMS = 1757000510000
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-rec"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	err := m.Open(context.Background(), spec)
	assertSessionReason(t, err, SessionReasonWatchdogNotIndependent)

	// Owner == enforcer: opens; a caller that merely names that owner string in
	// the request body but is not the enforcer cannot stop; the enforcer can.
	spec2 := spec
	spec2.SessionID = "ss-stop-enf-2"
	spec2.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-halgw"}
	if err := m.Open(context.Background(), spec2); err != nil {
		t.Fatalf("enforcer-owned watchdog refused at open: %v", err)
	}
	if err := m.StartRecording(context.Background(), spec2.SessionID, "principal-7a-1"); err != nil {
		t.Fatalf("start recording: %v", err)
	}
	err = m.WatchdogStop(spec2.SessionID, "enforcer-node-x-1")
	assertSessionReason(t, err, SessionReasonWatchdogNotIndependent)
	if err := m.WatchdogStop(spec2.SessionID, "enforcer-halgw"); err != nil {
		t.Fatalf("enforcer stop refused: %v", err)
	}
}

// FNDW10-04: sessions past ExpiresAtMS refuse frames, stop recording, and are
// reclaimed — the session map returns to baseline.
func TestSSExpiryStopsFramesAndRecordingAndReclaims(t *testing.T) {
	auth := newMemAuthority()
	consumeGrantOn(auth, "grant-cam", "node-x.cam", "mock-g1")
	persistGrantOn(auth, "grant-persist", "node-x.cam", "mock-g1")
	now, clock := sessionClock(time.UnixMilli(1757000500000))
	var receipts []CleanupReceipt
	m := NewSessionManager(SessionManagerConfig{Now: now, Auth: auth,
		Record: func(r CleanupReceipt) error { receipts = append(receipts, r); return nil }})

	spec := viewSessionSpec("ss-expire-1", "grant-cam")
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("open: %v", err)
	}
	if m.Len() != 1 {
		t.Fatalf("live sessions = %d, want 1", m.Len())
	}

	// Recording session, then the session bound passes.
	rec := camSpec("ss-expire-rec-1", []string{"consume", "persist"})
	rec.ExpiresAtMS = 1757000510000
	rec.RequesterPrincipalID = "principal-7a-1"
	rec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-node-x-1"}
	rec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-persist"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	if err := m.Open(context.Background(), rec); err != nil {
		t.Fatalf("recording session open: %v", err)
	}
	if err := m.StartRecording(context.Background(), rec.SessionID, "principal-7a-1"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if m.Len() != 2 {
		t.Fatalf("live sessions = %d, want 2", m.Len())
	}

	// Advance past the session bound: frames are refused, the running
	// recording is stopped (session bound, not a caller timer), and the rows
	// are reclaimed immediately by the access path.
	*clock = time.UnixMilli(1757000520000)
	err := m.Frame(context.Background(), spec.SessionID, "job-viewer-grant-cam", 100)
	assertSessionReason(t, err, SessionReasonExpired)
	if m.Len() != 1 {
		t.Fatalf("live sessions after view expiry = %d, want 1 (row reclaimed)", m.Len())
	}
	err = m.StartRecording(context.Background(), rec.SessionID, "principal-7a-1")
	assertSessionReason(t, err, SessionReasonExpired)
	if m.Len() != 0 {
		t.Fatalf("live sessions after recording expiry = %d, want 0 (row reclaimed)", m.Len())
	}
	if len(receipts) < 2 {
		t.Fatalf("cleanup receipts = %d, want the two expiry closures recorded", len(receipts))
	}
	// The reclaimed id can be opened again by a fresh session once the clock is
	// back inside the bound (the row is truly gone, not shadowed).
	*clock = time.UnixMilli(1757000505000)
	if err := m.Open(context.Background(), viewSessionSpec("ss-expire-1", "grant-cam")); err != nil {
		t.Fatalf("reopen after expiry reclaim: %v", err)
	}
}

// FNDW10-04: expiry-driven reclamation keeps the map bounded under churn, and
// the optional live-session cap refuses growth without bound.
func TestSSSessionChurnStaysBounded(t *testing.T) {
	auth := newMemAuthority()
	consumeGrantOn(auth, "grant-cam", "node-x.cam", "mock-g1")
	now, clock := sessionClock(time.UnixMilli(1757000500000))
	m := NewSessionManager(SessionManagerConfig{Now: now, Auth: auth})

	// Open a burst of sessions with a short, shared expiry.
	for i := 0; i < 10; i++ {
		spec := viewSessionSpec("ss-churn-"+string(rune('a'+i)), "grant-cam")
		if err := m.Open(context.Background(), spec); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
	}
	if m.Len() != 10 {
		t.Fatalf("live sessions = %d, want 10", m.Len())
	}
	// Past the bound, the sweep reclaims everything: map size returns to the
	// baseline (0) instead of growing with every churned session.
	*clock = time.UnixMilli(1757000520000)
	removed, err := m.Reap()
	if err != nil {
		t.Fatal(err)
	}
	if removed != 10 || m.Len() != 0 {
		t.Fatalf("reap removed %d, live = %d; want 10 removed and baseline 0", removed, m.Len())
	}

	// A live-session cap refuses unbounded growth under churn.
	now2 := func() time.Time { return time.UnixMilli(1757000500000) }
	capped := NewSessionManager(SessionManagerConfig{Now: now2, Auth: auth, MaxSessions: 2})
	for i := 0; i < 2; i++ {
		spec := viewSessionSpec("ss-cap-"+string(rune('a'+i)), "grant-cam")
		if err := capped.Open(context.Background(), spec); err != nil {
			t.Fatalf("cap open %d: %v", i, err)
		}
	}
	err = capped.Open(context.Background(), viewSessionSpec("ss-cap-c", "grant-cam"))
	assertSessionReason(t, err, SessionReasonSessionLimit)
}

// recSessionSpec returns a bounded-recording session over node-x.cam/mock-g1
// whose watchdog is owned by the enforcer.
func recSessionSpec(sessionID string) SessionSpec {
	spec := camSpec(sessionID, []string{"consume", "persist"})
	spec.ExpiresAtMS = 1757000510000
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-halgw"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-persist"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	return spec
}

// FNDW10-05: a frame that is mid-flight when the watchdog stops the session is
// refused and dropped — the stop decision and frame admission share one
// critical section, so nothing is queued or delivered past the stop.
func TestSSFrameVsWatchdogStopRace(t *testing.T) {
	auth := newMemAuthority()
	persistGrantOn(auth, "grant-persist", "node-x.cam", "mock-g1")
	now, _ := sessionClock(time.UnixMilli(1757000500000))
	m := NewSessionManager(SessionManagerConfig{Now: now, Auth: auth, Enforcer: "enforcer-halgw"})
	ctx := context.Background()
	spec := recSessionSpec("ss-race-1")
	if err := m.Open(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if err := m.StartRecording(ctx, spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}

	// Deterministic interleave: the frame passes its first state check and then
	// blocks in the source-recheck seam; the watchdog stops meanwhile.
	started := make(chan struct{})
	release := make(chan struct{})
	m.verifyHook = func(context.Context, SessionSpec) error {
		close(started)
		<-release
		return nil
	}
	frameDone := make(chan error, 1)
	go func() {
		frameDone <- m.Frame(ctx, spec.SessionID, "job-record", 100)
	}()
	<-started

	if err := m.WatchdogStop(spec.SessionID, "enforcer-halgw"); err != nil {
		t.Fatalf("watchdog stop: %v", err)
	}
	close(release)

	if err := <-frameDone; err == nil {
		t.Fatal("a frame was delivered after the stop; frames on a stopping session must be refused/dropped")
	} else {
		assertSessionReason(t, err, SessionReasonNotOpen)
	}
	if err := m.Frame(ctx, spec.SessionID, "job-record", 100); err == nil {
		t.Fatal("a frame was delivered on the stopped session")
	}
}

// Concurrent stop+frame churn: under -race this pins the shared critical
// section; after the stop returns, no later frame is delivered.
func TestSSFrameStopConcurrency(t *testing.T) {
	auth := newMemAuthority()
	persistGrantOn(auth, "grant-persist", "node-x.cam", "mock-g1")
	now, _ := sessionClock(time.UnixMilli(1757000500000))
	m := NewSessionManager(SessionManagerConfig{Now: now, Auth: auth, Enforcer: "enforcer-halgw"})
	ctx := context.Background()
	spec := recSessionSpec("ss-race-conc")
	if err := m.Open(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if err := m.StartRecording(ctx, spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	stopErr := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		stopErr <- m.WatchdogStop(spec.SessionID, "enforcer-halgw")
	}()
	go func() {
		defer wg.Done()
		stopErr <- m.WatchdogStop(spec.SessionID, "enforcer-halgw") // second stop is a no-op denial
	}()
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = m.Frame(ctx, spec.SessionID, "job-record", 100) // nil or denial, never a panic/race
		}()
	}
	wg.Wait()
	<-stopErr
	<-stopErr

	// After the stop the session is stopping: every later frame is refused.
	if err := m.Frame(ctx, spec.SessionID, "job-record", 100); err == nil {
		t.Fatal("frame delivered after the stop completed")
	}
}
