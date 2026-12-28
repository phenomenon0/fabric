package halgw

// Phase-6 session fixture tests: every stream-sessions.json fixture id maps to
// a test below (valid -> ValidateSession/Open passes plus the invariant it
// proves; invalid -> the exact fixture reason_code). Runtime semantics
// (watchdog, expiry-not-stop, cleanup receipts) are exercised with fakes and a
// scripted clock.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/registry"
)

// ---- spec builders ---------------------------------------------------------

func camSpec(sessionID string, ops []string) SessionSpec {
	return SessionSpec{
		SessionID:        sessionID,
		SourceBindingID:  "bind-cam-source",
		SourceEntityID:   "node-x.cam",
		SourceGeneration: "mock-g1",
		CaptureLeaseID:   "lease-cam",
		Format:           MediaFormat{Media: "video", Encoding: "raw-rgb-mock", WidthPX: 1280, HeightPX: 720},
		Transport: SessionTransport{ProfileID: "mock-cam-stream-v1",
			EndpointRef: "ep://node-x.cam/stream", CredentialRef: "cred://s", Lane: "dedicated"},
		Buffering:         SessionBuffering{MaxFrames: 64, MaxBytes: 2097152, MaxAgeMS: 2000, Overflow: "drop_oldest"},
		ExpiresAtMS:       1757003600000,
		State:             SessionStateActive,
		GrantedOperations: ops,
	}
}

func viewConsumer(id, grant string) SessionConsumer {
	return SessionConsumer{ConsumerID: id, BindingID: "bind-view", PrincipalID: "principal-observe-1",
		Purpose: "view", GrantIDs: []string{grant}, LeaseID: "lease-view"}
}

func sessionClock(start time.Time) (func() time.Time, *time.Time) {
	t := start
	return func() time.Time { return t }, &t
}

func memSessionRegistry(t *testing.T, obs ...registry.Observation) *registry.Store {
	t.Helper()
	st, err := registry.Open("")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range obs {
		if err := st.Apply(context.Background(), o); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func camObs(gen string, at int64) registry.Observation {
	return registry.Observation{Object: "node-x.cam", Generation: gen,
		Address: "ep://node-x.cam/stream", ObservedAtMS: at,
		Capabilities: []registry.Capability{registry.AvailableCap("node-x.camera", "cam-stream")}}
}

// ---- fixture mapping -------------------------------------------------------

func TestSSValidMicBFanout(t *testing.T) {
	spec := SessionSpec{
		SessionID: "ss-mic-b-1", SourceBindingID: "bind-mic-b-source",
		SourceEntityID: "mic-B", SourceGeneration: "mock-g1", CaptureLeaseID: "lease-mic-b",
		Format:      MediaFormat{Media: "audio", Encoding: "opus-mock", Channels: 2},
		Transport:   SessionTransport{ProfileID: "mock-fanout-transport-v1", EndpointRef: "ep://mic-B/stream", CredentialRef: "cred://session-1"},
		Buffering:   SessionBuffering{MaxFrames: 64, MaxBytes: 1048576, MaxAgeMS: 1000, Overflow: "drop_oldest"},
		ExpiresAtMS: 1757003600000, State: SessionStateActive,
		Consumers: []SessionConsumer{
			{ConsumerID: "job-transcribe", BindingID: "bind-transcribe", PrincipalID: "principal-job-1",
				Purpose: "infer", GrantIDs: []string{"grant-transcribe"}, LeaseID: "lease-transcribe"},
			{ConsumerID: "job-meter", BindingID: "bind-meter", PrincipalID: "principal-job-2",
				Purpose: "view", GrantIDs: []string{"grant-meter"}, LeaseID: "lease-meter"},
		},
	}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("fanout open: %v", err)
	}
	// Exclusive capture fanned out to two independently authorized non-persist
	// consumers: no recording sub-state exists.
	st, _ := m.Status(spec.SessionID)
	if st.Recording || st.Consumers != 2 {
		t.Fatalf("status = %+v; fanout must be non-recording with 2 consumers", st)
	}
	if err := m.Frame(context.Background(), spec.SessionID, "job-meter", 1024); err != nil {
		t.Fatalf("meter frame: %v", err)
	}
}

func TestSSInvalidPersistWithoutStorageBinding(t *testing.T) {
	spec := camSpec("ss-persist-1", nil)
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", Purpose: "persist",
		GrantIDs: []string{"grant-view-only"}, LeaseID: "lease-record"}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonPersistNoStorage)
}

func TestSSValidCameraViewNoRecord(t *testing.T) {
	spec := camSpec("ss-cam-view-1", []string{"consume"})
	spec.CurrentSourceGeneration = "mock-g1"
	spec.Consumers = []SessionConsumer{viewConsumer("job-viewer", "grant-view-cam")}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("view open: %v", err)
	}
	// Opening and viewing never records (CT25).
	if err := m.StartRecording(context.Background(), spec.SessionID, "principal-observe-1"); err == nil {
		t.Fatal("a view-only session started recording")
	} else {
		assertSessionReason(t, err, SessionReasonPersistNoGrant)
	}
}

func TestSSValidCameraBoundedRecording(t *testing.T) {
	spec := camSpec("ss-cam-record-1", []string{"consume", "persist"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.CommandExpiryMS = 1757000600000
	spec.Finalization = &Finalization{StopObserved: true, ArtifactRef: "artifact://rec1/final.mp4",
		ArtifactDigest: "sha256:" + strings.Repeat("a", 64), DeletedAfterFinalize: true}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", BindingID: "bind-record",
		PrincipalID: "principal-7a-1", Purpose: "persist", GrantIDs: []string{"grant-record-cam"},
		LeaseID: "lease-record-cam", StorageBindingID: "storage-node-x-1",
		PersistLimits: &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	now, clock := sessionClock(time.UnixMilli(1757000500000))
	_ = clock
	m := NewSessionManager(SessionManagerConfig{Now: now})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("bounded recording open: %v", err)
	}
	if err := m.StartRecording(context.Background(), spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatalf("start recording: %v", err)
	}
	if err := m.WatchdogStop(spec.SessionID, "enforcer-node-x-1"); err != nil {
		t.Fatalf("watchdog stop: %v", err)
	}
	r, err := m.FinalizeRecording(spec.SessionID, "artifact://rec1/final.mp4", "sha256:"+strings.Repeat("a", 64))
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if !r.StopObserved || r.Finalization == nil || r.Finalization.ArtifactRef != "artifact://rec1/final.mp4" {
		t.Fatalf("cleanup receipt = %+v; stop-observed claim needs the artifact evidence", r)
	}
}

func TestSSInvalidRecordWithoutPersistGrant(t *testing.T) {
	spec := camSpec("ss-cam-record-bad-1", []string{"consume"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-view-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonPersistNoGrant)
}

func TestSSInvalidCommandExpiryAsStopTimer(t *testing.T) {
	spec := camSpec("ss-cam-expiry-bad-1", []string{"consume", "persist"})
	spec.CommandExpiryIsStopTimer = true
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonExpiryAsStopTimer)
}

func TestSSValidCameraDedicatedBackpressure(t *testing.T) {
	spec := camSpec("ss-cam-back-1", []string{"consume"})
	spec.Buffering = SessionBuffering{MaxFrames: 2, MaxBytes: 512, MaxAgeMS: 500, Overflow: "reject_consumer"}
	spec.Consumers = []SessionConsumer{viewConsumer("job-viewer", "grant-view-cam")}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("backpressure open: %v", err)
	}
	if err := m.Frame(context.Background(), spec.SessionID, "job-viewer", 200); err != nil {
		t.Fatalf("frame 1: %v", err)
	}
	if err := m.Frame(context.Background(), spec.SessionID, "job-viewer", 200); err != nil {
		t.Fatalf("frame 2: %v", err)
	}
	// Bounded buffers: the third frame is rejected by backpressure, never
	// unbounded.
	err := m.Frame(context.Background(), spec.SessionID, "job-viewer", 200)
	assertSessionReason(t, err, SessionReasonConsumerInactive)
}

func TestSSValidCameraSlowConsumerBounded(t *testing.T) {
	spec := camSpec("ss-cam-slow-1", []string{"consume"})
	spec.Buffering = SessionBuffering{MaxFrames: 8, MaxBytes: 262144, MaxAgeMS: 400, Overflow: "drop_oldest"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-slow", BindingID: "bind-slow",
		PrincipalID: "principal-observe-2", Purpose: "view", GrantIDs: []string{"grant-view-cam"},
		LeaseID: "lease-slow", FailurePolicy: &FailurePolicy{ReleaseHolds: true, ClaimObservation: false}}}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("slow-consumer open: %v", err)
	}
	// A slow consumer is bounded: pushes past capacity drop the oldest.
	for i := 0; i < 30; i++ {
		if err := m.Frame(context.Background(), spec.SessionID, "job-slow", 100); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
	// On failure the holds are released, no observation is invented, and the
	// cleanup receipt records the release.
	r, err := m.ConsumerFailed(spec.SessionID, "job-slow")
	if err != nil {
		t.Fatalf("consumer failure cleanup: %v", err)
	}
	if r.Status != "released" || r.StopObserved {
		t.Fatalf("cleanup = %+v; failure must release holds and claim no observation", r)
	}
	st, _ := m.Status(spec.SessionID)
	if st.Consumers != 0 {
		t.Fatalf("holds leaked: %d consumers remain after failure", st.Consumers)
	}
}

func TestSSInvalidConsumerFailureUnsafe(t *testing.T) {
	spec := camSpec("ss-cam-fail-bad-1", []string{"consume"})
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-bad", PrincipalID: "principal-observe-2",
		Purpose: "view", GrantIDs: []string{"grant-view-cam"}, LeaseID: "lease-bad",
		FailurePolicy: &FailurePolicy{ReleaseHolds: false, ClaimObservation: true}}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonConsumerFailureUnsafe)
}

func TestSSInvalidStreamOnPooledLane(t *testing.T) {
	spec := camSpec("ss-cam-pooled-1", []string{"consume"})
	spec.Transport.Lane = "pooled"
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonPooledLane)
}

func TestSSInvalidSourceGenerationReplaced(t *testing.T) {
	spec := camSpec("ss-cam-replaced-1", []string{"consume"})
	spec.CurrentSourceGeneration = "mock-g2" // source replaced mid-stream
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonStaleSourceGeneration)

	// Runtime: the registry now observes mock-g2 on the same address; the
	// session opened under mock-g1 is invalidated and refuses frames.
	reg := memSessionRegistry(t, camObs("mock-g1", 100))
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }, Reg: reg})
	spec2 := camSpec("ss-cam-replaced-runtime", []string{"consume"})
	spec2.Consumers = []SessionConsumer{viewConsumer("job-viewer", "grant-view-cam")}
	if err := m.Open(context.Background(), spec2); err != nil {
		t.Fatalf("open under mock-g1: %v", err)
	}
	if err := reg.Apply(context.Background(), camObs("mock-g2", 200)); err != nil {
		t.Fatal(err)
	}
	err = m.Frame(context.Background(), spec2.SessionID, "job-viewer", 1)
	assertSessionReason(t, err, SessionReasonStaleSourceGeneration)
	if err := m.Frame(context.Background(), spec2.SessionID, "job-viewer", 1); err == nil {
		t.Fatal("frame delivered after invalidation")
	}
}

func TestSSValidInferenceOnSourceNode(t *testing.T) {
	spec := camSpec("ss-cam-infer-1", []string{"consume"})
	spec.SourceHostID = "node-x"
	spec.CurrentSourceGeneration = "mock-g1"
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-infer-7a", BindingID: "bind-infer-consumer",
		PrincipalID: "principal-7a-1", Purpose: "infer", GrantIDs: []string{"grant-infer-7a"},
		LeaseID: "lease-infer-7a", ExecutionHostID: "node-x", ComputeReservation: "lease-compute-7a"}}
	if err := ValidateSession(spec, nowFixture); err != nil {
		t.Fatalf("on-node inference session invalid: %v", err)
	}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("inference open: %v", err)
	}
}

func TestSSInvalidInferenceImpliesExport(t *testing.T) {
	spec := camSpec("ss-cam-infer-bad-1", []string{"consume"})
	spec.SourceHostID = "node-x"
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-infer-7a", BindingID: "bind-infer-consumer",
		PrincipalID: "principal-7a-1", Purpose: "infer", GrantIDs: []string{"grant-infer-7a"},
		LeaseID: "lease-infer-7a", ExecutionHostID: "node-x", ComputeReservation: "lease-compute-7a",
		ImpliedRights: []string{"raw_export", "persist"}}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonInferenceImpliesExp)
}

func TestSSInvalidRecordingNoFinalizedEvidence(t *testing.T) {
	spec := camSpec("ss-cam-finalize-bad-1", []string{"consume", "persist"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.Finalization = &Finalization{StopObserved: true} // no artifact evidence
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-record-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonNoFinalizedArtifact)
}

// ---- runtime semantics ------------------------------------------------------

// Expiry is a start deadline only: it never stops a running recording, and a
// fresh start after the deadline is refused.
func TestSSCommandExpiryLimitsStartOnly(t *testing.T) {
	spec := camSpec("ss-cam-expiry-start-1", []string{"consume", "persist"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.CommandExpiryMS = 1757000600000
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-record-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	now, clock := sessionClock(time.UnixMilli(1757000500000))
	m := NewSessionManager(SessionManagerConfig{Now: now})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := m.StartRecording(context.Background(), spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatalf("start inside window: %v", err)
	}
	// Advance well past the command expiry: the recording keeps running —
	// command expiry is not a stop timer.
	*clock = time.UnixMilli(1757000700000)
	st, _ := m.Status(spec.SessionID)
	if !st.Recording {
		t.Fatal("command expiry stopped the recording; it limits start only")
	}
	// The enforcer-owned watchdog stops it.
	if err := m.WatchdogStop(spec.SessionID, "enforcer-node-x-1"); err != nil {
		t.Fatalf("watchdog stop: %v", err)
	}
	if _, err := m.FinalizeRecording(spec.SessionID, "artifact://rec1/final.mp4", "sha256:"+strings.Repeat("a", 64)); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	// A second session whose start window has passed may not start at all.
	spec2 := camSpec("ss-cam-expiry-start-2", []string{"consume", "persist"})
	spec2.CommandExpiryMS = 1757000500000 // == now: window closed
	spec2.RequesterPrincipalID = "principal-7a-1"
	spec2.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec2.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-record-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	if err := m.Open(context.Background(), spec2); err != nil {
		t.Fatalf("second open: %v", err)
	}
	err := m.StartRecording(context.Background(), spec2.SessionID, "principal-7a-1")
	assertSessionReason(t, err, SessionReasonStartWindowClosed)
}

// Stop without finalized-artifact evidence cannot claim an observed stop.
func TestSSStopWithoutFinalizedEvidenceIsNotObserved(t *testing.T) {
	spec := camSpec("ss-cam-finalize-1", []string{"consume", "persist"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-record-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	if err := m.StartRecording(context.Background(), spec.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchdogStop(spec.SessionID, "enforcer-node-x-1"); err != nil {
		t.Fatal(err)
	}
	// A watcher (requester or anyone else) may not finalize without evidence.
	_, err := m.FinalizeRecording(spec.SessionID, "", "")
	assertSessionReason(t, err, SessionReasonNoFinalizedArtifact)
	if _, err := m.FinalizeRecording(spec.SessionID, "artifact://x", "not-a-digest"); err == nil {
		t.Fatal("invalid artifact digest accepted as evidence")
	}
}

// The watchdog is enforcer-owned: the requester cannot stop its own recording.
func TestSSRecordingWatchdogIsIndependent(t *testing.T) {
	spec := camSpec("ss-cam-wdog-bad-1", []string{"consume", "persist"})
	spec.RequesterPrincipalID = "principal-7a-1"
	spec.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "principal-7a-1"}
	spec.Consumers = []SessionConsumer{{ConsumerID: "job-record", PrincipalID: "principal-7a-1",
		Purpose: "persist", GrantIDs: []string{"grant-record-cam"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}}
	err := ValidateSession(spec, nowFixture)
	assertSessionReason(t, err, SessionReasonWatchdogNotIndependent)

	// And at runtime, a stop by anyone but the enforcer owner is refused.
	spec2 := spec
	spec2.RecordingWatchdog = &Watchdog{WatchdogID: "watchdog-node-x-1", OwnerPrincipalID: "enforcer-node-x-1"}
	spec2.SessionID = "ss-cam-wdog-1"
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture }})
	if err := m.Open(context.Background(), spec2); err != nil {
		t.Fatal(err)
	}
	if err := m.StartRecording(context.Background(), spec2.SessionID, "principal-7a-1"); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchdogStop(spec2.SessionID, "principal-7a-1"); err == nil {
		t.Fatal("the requester stopped its own recording; the watchdog is not independent")
	}
}

// Unplug/disconnect preserves the unknown outcome in the cleanup receipt.
func TestSSUnplugCleanupPreservesUnknown(t *testing.T) {
	spec := camSpec("ss-cam-unplug-1", []string{"consume"})
	spec.Consumers = []SessionConsumer{viewConsumer("job-viewer", "grant-view-cam")}
	var receipts []CleanupReceipt
	m := NewSessionManager(SessionManagerConfig{Now: func() time.Time { return nowFixture },
		Record: func(r CleanupReceipt) error { receipts = append(receipts, r); return nil }})
	if err := m.Open(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	r, err := m.Disconnect(spec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "unknown" || r.StopObserved {
		t.Fatalf("disconnect cleanup = %+v; unknown physical outcome must stay unknown", r)
	}
	if len(receipts) != 1 {
		t.Fatalf("cleanup receipts = %d, want the disconnect recorded once", len(receipts))
	}
}

func assertSessionReason(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected session denial %q, got nil", want)
	}
	var d *SessionDenial
	if !errors.As(err, &d) {
		t.Fatalf("err = %v (%T), want a SessionDenial %q", err, err, want)
	}
	if d.Reason != want {
		t.Fatalf("reason = %q, want %q (msg %q)", d.Reason, want, d.Message)
	}
}

var _ = time.Now
