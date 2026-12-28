package halgw

// FNDW11-05/-06 session repairs (phase11-review): the watchdog owner is bound
// at Open from the composition context (not the caller-declared spec field),
// recorder failures surface instead of silent drops, and the registry-source
// recheck runs inside the frame admission critical section.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func failAuthPersist() *memAuthority {
	m := newMemAuthority()
	persistGrantOn(m, "grant-persist", "node-x.cam", "mock-g1")
	consumeGrantOn(m, "grant-cam", "node-x.cam", "mock-g1")
	return m
}

// FNDW11-05: the watchdog owner is bound from the composition principal at
// Open. A caller-declared owner that disagrees with the composition principal
// is refused; an opener cannot self-authorize a stop by naming the enforcer —
// the stop identity is the manager's context principal and only it can stop.
func TestSSWatchdogOwnerBoundToCompositionPrincipalAtOpen(t *testing.T) {
	m := NewSessionManager(SessionManagerConfig{
		Now:      func() time.Time { return nowFixture },
		Auth:     failAuthPersist(),
		Enforcer: "enforcer-gw-1", // composition principal
	})
	ctx := context.Background()

	// Caller guesses the old "enforcer-halgw" owner while the composition
	// principal is enforcer-gw-1: refused at Open.
	spec := recSessionSpec("ss-bind-a")
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-halgw"}
	err := m.Open(ctx, spec)
	assertSessionReason(t, err, SessionReasonWatchdogNotIndependent)

	// Caller declares the composition principal: opened, and the stored owner
	// is bound from context. A different caller (even one that later names the
	// declared owner) cannot stop; the composition principal can.
	spec2 := recSessionSpec("ss-bind-b")
	spec2.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-1", OwnerPrincipalID: "enforcer-gw-1"}
	if err := m.Open(ctx, spec2); err != nil {
		t.Fatalf("declared-owner-open refused: %v", err)
	}
	if err := m.StartRecording(ctx, spec2.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchdogStop(spec2.SessionID, "enforcer-halgw"); err == nil {
		t.Fatal("a non-composition caller stopped the recording (watchdog not context-bound)")
	}
	if err := m.WatchdogStop(spec2.SessionID, "enforcer-gw-1"); err != nil {
		t.Fatalf("composition principal stop refused: %v", err)
	}
}

// FNDW11-06b: recorder failures surface on the terminal ops instead of being
// silently swallowed.
func TestSSRecorderFailureSurfaces(t *testing.T) {
	boom := errors.New("injected recorder failure: disk full")
	m := NewSessionManager(SessionManagerConfig{
		Now:      func() time.Time { return nowFixture },
		Auth:     failAuthPersist(),
		Enforcer: "enforcer-halgw",
		Record:   func(CleanupReceipt) error { return boom },
	})
	ctx := context.Background()
	spec := recSessionSpec("ss-rec-fail")
	if err := m.Open(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ConsumerFailed(spec.SessionID, "job-record"); err == nil ||
		!strings.Contains(err.Error(), "disk full") {
		t.Fatalf("ConsumerFailed err = %v, want the recorder failure surfaced", err)
	}
	if err := m.StartRecording(ctx, spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchdogStop(spec.SessionID, "enforcer-halgw"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.FinalizeRecording(spec.SessionID, "artifact://x", "sha256:"+strings.Repeat("a", 64)); err == nil ||
		!strings.Contains(err.Error(), "disk full") {
		t.Fatalf("FinalizeRecording err = %v, want the recorder failure surfaced", err)
	}
	// A second session for the disconnect edge.
	spec2 := recSessionSpec("ss-rec-fail-2")
	if err := m.Open(ctx, spec2); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Disconnect(spec2.SessionID); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("Disconnect err = %v, want the recorder failure surfaced", err)
	}
}

// FNDW11-06a: the registry generation recheck runs inside frame admission — a
// source advance is observed by the next frame and refuses it (no frame
// delivered under the old generation), while frames before the advance were
// delivered.
func TestSSFrameRechecksGenerationInsideAdmission(t *testing.T) {
	reg := memSessionRegistry(t, camObs("mock-g1", 100))
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }, Reg: reg})
	ctx := context.Background()
	spec := camSpec("ss-gen-admit", []string{"consume"})
	spec.Consumers = []SessionConsumer{viewConsumer("job-viewer", "grant-view-cam")}
	if err := m.Open(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if err := m.Frame(ctx, spec.SessionID, "job-viewer", 100); err != nil {
		t.Fatalf("frame under the current generation refused: %v", err)
	}
	if err := reg.Apply(ctx, camObs("mock-g2", 200)); err != nil {
		t.Fatal(err)
	}
	err := m.Frame(ctx, spec.SessionID, "job-viewer", 100)
	assertSessionReason(t, err, SessionReasonStaleSourceGeneration)
}
