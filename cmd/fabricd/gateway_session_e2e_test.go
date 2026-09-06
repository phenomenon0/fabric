package main

// Phase-6 session composition e2e (wave: session-manager routing): the
// composed dev authority + registry + ledger + enforcer install a halgw
// SessionManager on the running adapter, and session-shaped requests (not
// pooled verbs) round-trip through it over the real fabric Command lane.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/adapters/halgw"
	"github.com/phenomenon0/fabric/registry"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	camEntity = "node-x.cam"
	camCap    = "node-x.camera"
	camEP     = "ep://node-x.cam/stream"
)

// gwCamGrant issues a fixture grant bound to the camera source for the given
// operations.
func gwCamGrant(id, op string) *halgw.ScopedGrant {
	return &halgw.ScopedGrant{
		SchemaVersion: "fabric.contracts/v0.1",
		GrantID:       id, IssuerID: "coordinator-1", IssuerKind: "coordinator-key",
		Subject: gwPrincipal, Audience: []string{gwEnforcer},
		EntityID: camEntity, CapabilityID: camCap, Generation: gwGeneration,
		Operations: []string{op}, NotBeforeMS: 1757000000000,
		ExpiresAtMS: gwGrantWindow,
	}
}

// gwSessionSpecJSON builds a session spec JSON for the composed manager.
func gwSessionSpecJSON(t *testing.T, spec halgw.SessionSpec) string {
	t.Helper()
	b, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func gwCamSessionSpec(sessionID string, consumers []halgw.SessionConsumer) halgw.SessionSpec {
	return halgw.SessionSpec{
		SessionID:        sessionID,
		SourceBindingID:  "bind-cam-source",
		SourceEntityID:   camEntity,
		SourceGeneration: gwGeneration,
		CaptureLeaseID:   "lease-cam",
		Format:           halgw.MediaFormat{Media: "video", Encoding: "raw-rgb-mock"},
		Transport: halgw.SessionTransport{ProfileID: "mock-cam-stream-v1",
			EndpointRef: camEP, CredentialRef: "cred://s", Lane: "dedicated"},
		Buffering:         halgw.SessionBuffering{MaxFrames: 64, MaxBytes: 2097152, MaxAgeMS: 2000, Overflow: "drop_oldest"},
		ExpiresAtMS:       gwGrantWindow,
		State:             halgw.SessionStateActive,
		GrantedOperations: []string{"consume"},
		Consumers:         consumers,
	}
}

type sessionInstall struct {
	f       *fabric.Fabric
	fake    *gwFake
	gateway *Gateway
	ledger  string
}

// gwSessionOpenInstall composes the dev gateway over a camera roster + camera
// grants and installs the adapter with the composed SessionManager.
func gwSessionOpenInstall(t *testing.T, grants map[string]*halgw.ScopedGrant) *sessionInstall {
	t.Helper()
	dir := t.TempDir()
	grantsDir := filepath.Join(dir, "grants")
	for id, g := range grants {
		if err := WriteGrantFile(grantsDir, id, g); err != nil {
			t.Fatal(err)
		}
	}
	rosterPath := filepath.Join(dir, "roster.json")
	if err := WriteObservationsFile(rosterPath, []registry.Observation{gwCamObservation(gwGeneration, true)}); err != nil {
		t.Fatal(err)
	}
	cfg := GatewayConfig{
		AuthorityMode: "dev", GrantsDir: grantsDir,
		LedgerDir: filepath.Join(dir, "sendledger"), EnforcerID: gwEnforcer,
		RosterFile: rosterPath, Now: func() time.Time { return gwFixtureNow },
	}
	gw, err := ComposeGateway(t.Context(), nil, cfg, gwLog())
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-session", Objects: filepath.Join(dir, "obj"), Store: filepath.Join(dir, "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 8000}, Log: gwLog(),
	})
	if err != nil {
		cancel()
		t.Fatalf("open fabric: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	fake := gwCamFake(t)
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.Server.URL, Token: "tok", Log: gwLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
		Sessions: gw.Sessions,
		Now:      func() time.Time { return gwFixtureNow }, Refresh: time.Hour,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	return &sessionInstall{f: f, fake: fake, gateway: gw, ledger: gw.LedgerDir}
}

// gwCamFake lists the camera endpoint so the adapter advertises it.
func gwCamFake(t *testing.T) *gwFake {
	t.Helper()
	g := &gwFake{}
	mux := http.NewServeMux()
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": []map[string]any{{
			"endpoint": camEP, "kind": "cam", "node": "node-x", "service": "nodehald", "reachable": true}}})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "ms": 12.0, "boot_id": "boot-1", "result": map[string]any{"ok": true}})
	})
	g.Server = httptest.NewServer(mux)
	t.Cleanup(g.Close)
	return g
}

func gwCamObservation(gen string, available bool) registry.Observation {
	var caps []registry.Capability
	if available {
		caps = []registry.Capability{registry.AvailableCap(camCap, "cam-stream")}
	}
	return registry.Observation{Object: registry.ObjectID(camEntity), Generation: gen,
		Address: camEP, Capabilities: caps, ObservedAtMS: gwFixtureNow.UnixMilli()}
}

// sessDo runs one session-shaped request over the fabric Command lane and
// returns (reply, fabricErrorCode, errMessage).
func sessDo(t *testing.T, in *sessionInstall, req map[string]any) (*structpb.Struct, string, string) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	out, err := fabric.Do[*structpb.Struct](ctx, in.f, halgw.CapCommand, payload)
	if err == nil {
		return out, "", ""
	}
	var fe *fabric.Error
	if errors.As(err, &fe) {
		return nil, fe.Code, fe.Message
	}
	return nil, "??", err.Error()
}

// A granted camera session round trip over the composed adapter: open + frame +
// enforcer watchdog stop + finalize close, with ledger-recorded cleanup.
func TestGatewaySessionOpenFrameWatchdogRoundTrip(t *testing.T) {
	grants := map[string]*halgw.ScopedGrant{
		"grant-cam-view":    gwCamGrant("grant-cam-view", "consume"),
		"grant-cam-persist": gwCamGrant("grant-cam-persist", "persist"),
	}
	in := gwSessionOpenInstall(t, grants)

	// View session (no persist) opens and takes frames.
	view := gwCamSessionSpec("ss-gw-view", []halgw.SessionConsumer{{ConsumerID: "job-viewer",
		BindingID: "bind-view", PrincipalID: gwPrincipal, Purpose: "view",
		GrantIDs: []string{"grant-cam-view"}, LeaseID: "lease-view"}})
	_, code, msg := sessDo(t, in, map[string]any{"session_op": halgw.SessionOpOpen,
		"session_spec": gwSessionSpecJSON(t, view)})
	if code != "" {
		t.Fatalf("view open refused: %s %s", code, msg)
	}
	_, code, msg = sessDo(t, in, map[string]any{"session_op": halgw.SessionOpFrame,
		"session_id": "ss-gw-view", "consumer_id": "job-viewer", "frame_bytes": 100})
	if code != "" {
		t.Fatalf("frame refused: %s %s", code, msg)
	}

	// Recording session: start, enforcer watchdog stop, finalize with evidence.
	rec := gwCamSessionSpec("ss-gw-rec", []halgw.SessionConsumer{{ConsumerID: "job-record",
		BindingID: "bind-record", PrincipalID: gwPrincipal, Purpose: "persist",
		GrantIDs: []string{"grant-cam-persist"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &halgw.PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}})
	rec.GrantedOperations = []string{"consume", "persist"}
	rec.RequesterPrincipalID = gwPrincipal
	rec.RecordingWatchdog = &halgw.Watchdog{WatchdogID: "watchdog-cam", OwnerPrincipalID: gwEnforcer}
	rec.CommandExpiryMS = gwGrantWindow - 600000
	_, code, msg = sessDo(t, in, map[string]any{"session_op": halgw.SessionOpOpen,
		"session_spec": gwSessionSpecJSON(t, rec)})
	if code != "" {
		t.Fatalf("recording open refused: %s %s", code, msg)
	}
	_, code, msg = sessDo(t, in, map[string]any{"session_op": halgw.SessionOpStartRecording,
		"session_id": "ss-gw-rec", "principal_id": gwPrincipal})
	if code != "" {
		t.Fatalf("start refused: %s %s", code, msg)
	}
	// Non-enforcer caller cannot stop via the manager (context-bound).
	if err := in.gateway.Sessions.WatchdogStop("ss-gw-rec", "intruder"); err == nil {
		t.Fatal("a non-enforcer stopped the recording")
	}
	stop, code, msg := sessDo(t, in, map[string]any{"session_op": halgw.SessionOpWatchdogStop,
		"session_id": "ss-gw-rec"})
	if code != "" {
		t.Fatalf("enforcer stop refused: %s %s", code, msg)
	}
	if stop.GetFields()["state"].GetStringValue() != "stopping" {
		t.Fatalf("state after stop = %v", stop.AsMap())
	}
	final, code, msg := sessDo(t, in, map[string]any{"session_op": halgw.SessionOpFinalize,
		"session_id": "ss-gw-rec", "artifact_ref": "artifact://rec1/final.mp4",
		"artifact_digest": "sha256:" + strings.Repeat("a", 64)})
	if code != "" {
		t.Fatalf("finalize refused: %s %s", code, msg)
	}
	if final.GetFields()["state"].GetStringValue() != "closed" {
		t.Fatalf("state after finalize = %v", final.AsMap())
	}

	// Cleanup receipts are durably recorded under the ledger dir.
	raw, err := os.ReadFile(filepath.Join(in.ledger, "sessions", "receipts.json"))
	if err != nil {
		t.Fatalf("cleanup receipts not recorded: %v", err)
	}
	var receipts map[string]halgw.CleanupReceipt
	if err := json.Unmarshal(raw, &receipts); err != nil {
		t.Fatal(err)
	}
	if len(receipts) == 0 {
		t.Fatal("no cleanup receipts persisted")
	}
}

// Grants bound to a different source object are refused at open.
func TestGatewaySessionGrantSourceMismatchRefused(t *testing.T) {
	grants := map[string]*halgw.ScopedGrant{
		"grant-off": { // consume grant for mic-B, not the session source
			SchemaVersion: "fabric.contracts/v0.1", GrantID: "grant-off",
			IssuerID: "coordinator-1", IssuerKind: "coordinator-key",
			Subject: gwPrincipal, Audience: []string{gwEnforcer},
			EntityID: "mic-B", CapabilityID: "mic-B.stream", Generation: gwGeneration,
			Operations: []string{"consume"}, NotBeforeMS: 1757000000000,
			ExpiresAtMS: gwGrantWindow,
		},
	}
	in := gwSessionOpenInstall(t, grants)
	spec := gwCamSessionSpec("ss-gw-off", []halgw.SessionConsumer{{ConsumerID: "job-viewer",
		BindingID: "bind-view", PrincipalID: gwPrincipal, Purpose: "view",
		GrantIDs: []string{"grant-off"}, LeaseID: "lease-view"}})
	_, code, msg := sessDo(t, in, map[string]any{"session_op": halgw.SessionOpOpen,
		"session_spec": gwSessionSpecJSON(t, spec)})
	if code != "UNAUTHORIZED" || !strings.Contains(msg, "grant-source-mismatch") {
		t.Fatalf("off-source grant open = %s %s, want UNAUTHORIZED grant-source-mismatch", code, msg)
	}
	if in.fake != nil && len(in.fake.calls) != 0 {
		t.Fatalf("pooled wire calls = %v; sessions never ride the pooled lane", in.fake.calls)
	}
}

// A watch-dog owned by a non-enforcer is refused at open (enforcer context).
func TestGatewaySessionEnforcerOwnedWatchdogEnforced(t *testing.T) {
	grants := map[string]*halgw.ScopedGrant{
		"grant-cam-persist": gwCamGrant("grant-cam-persist", "persist"),
	}
	in := gwSessionOpenInstall(t, grants)
	spec := gwCamSessionSpec("ss-gw-wdog", []halgw.SessionConsumer{{ConsumerID: "job-record",
		BindingID: "bind-record", PrincipalID: gwPrincipal, Purpose: "persist",
		GrantIDs: []string{"grant-cam-persist"}, LeaseID: "lease-record-cam",
		StorageBindingID: "storage-node-x-1",
		PersistLimits:    &halgw.PersistLimits{MaxDurationMS: 600000, RetentionMS: 86400000, StorageResourceID: "store-node-x-1"}}})
	spec.GrantedOperations = []string{"consume", "persist"}
	spec.RequesterPrincipalID = gwPrincipal
	spec.RecordingWatchdog = &halgw.Watchdog{WatchdogID: "watchdog-cam", OwnerPrincipalID: "not-the-enforcer"}
	_, code, msg := sessDo(t, in, map[string]any{"session_op": halgw.SessionOpOpen,
		"session_spec": gwSessionSpecJSON(t, spec)})
	if code != "UNAUTHORIZED" || !strings.Contains(msg, "watchdog") {
		t.Fatalf("non-enforcer watchdog open = %s %s, want refusal", code, msg)
	}
}

// nil Sessions = legacy adapter unchanged: pooled effect verbs still send, and
// a session_op request is not routed (no session manager installed).
func TestGatewaySessionNilConfigIsLegacy(t *testing.T) {
	dir := t.TempDir()
	grantsDir := filepath.Join(dir, "grants")
	if err := WriteGrantFile(grantsDir, "grant-ok", gwGrant("grant-ok")); err != nil {
		t.Fatal(err)
	}
	rosterPath := filepath.Join(dir, "roster.json")
	if err := WriteObservationsFile(rosterPath, []registry.Observation{gwObservation(gwGeneration, true)}); err != nil {
		t.Fatal(err)
	}
	cfg := GatewayConfig{
		AuthorityMode: "dev", GrantsDir: grantsDir,
		LedgerDir: filepath.Join(dir, "sendledger"), EnforcerID: gwEnforcer,
		RosterFile: rosterPath, Now: func() time.Time { return gwFixtureNow },
	}
	gw, err := ComposeGateway(t.Context(), nil, cfg, gwLog())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-legacy", Objects: filepath.Join(dir, "obj"), Store: filepath.Join(dir, "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 8000}, Log: gwLog(),
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	fake := gwNewFake(t)
	// Deliberately no Sessions: legacy adapter.
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.URL, Token: "tok", Log: gwLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
		Now: func() time.Time { return gwFixtureNow }, Refresh: time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	// The normal effect path still sends over the pooled lane.
	code, msg := gwCallT(t, f, gwRequest("legacy-1", "grant-ok", gwGeneration))
	if code != "" {
		t.Fatalf("legacy effect refused: %s %s", code, msg)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("wire calls = %v, want the single legacy effect send", fake.calls)
	}
	// A session_op request without an installed manager is not routed: the
	// legacy handler refuses it as a method-less request.
	payload, _ := structpb.NewStruct(map[string]any{"session_op": halgw.SessionOpStatus, "session_id": "x"})
	_, err = fabric.Do[*structpb.Struct](context.Background(), f, halgw.CapCommand, payload)
	if err == nil || !strings.Contains(err.Error(), "needs a method") {
		t.Fatalf("session_op on a legacy adapter err = %v, want the normal method gate", err)
	}
}

// gwCallT is gwCall without the gwInstall receiver (for the legacy test).
func gwCallT(t *testing.T, f *fabric.Fabric, req map[string]any) (string, string) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	_, err = fabric.Do[*structpb.Struct](ctx, f, halgw.CapCommand, payload)
	if err == nil {
		return "", ""
	}
	var fe *fabric.Error
	if errors.As(err, &fe) {
		return fe.Code, fe.Message
	}
	return "??", err.Error()
}
