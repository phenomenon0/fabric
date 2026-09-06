package main

// Wave-9 packet B tests: the worker gateway composition (Validate is the
// single gate; dev mode constructs and ENFORCES — no grant → UNAUTHORIZED with
// zero wire calls, a recorded grant sends exactly once, a revocation file
// refuses the next request) and the ResolveGrant → halgw-compatible mapping.

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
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
	"github.com/phenomenon0/fabric/store"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	wgEP         = "hal://fleet/ipad-b/hal"
	wgEntity     = "ipad-b.hal"
	wgCapability = "ipad-b.hal.control"
	wgGeneration = "mock-g1"
	wgPrincipal  = "principal-ops-1"
)

// grantWindowMS is far in the future relative to the real clock (the worker
// tests do not freeze Now), so a freshly issued fixture grant is live.
func grantWindowMS() (notBefore, expires int64) {
	now := time.Now().UnixMilli()
	return now - 3600_000, now + 48*3600_000
}

func wgLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func wgFake(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	var calls []string
	mux := http.NewServeMux()
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": []map[string]any{{
			"endpoint": wgEP, "kind": "hal", "node": "ipad-b", "service": "nodehald", "reachable": true}}})
	})
	mux.HandleFunc("/describe", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "boot_id": "boot-1", "build": "0.1-6"})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls = append(calls, body.Method)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "ms": 12.0, "boot_id": "boot-1",
			"result": map[string]any{"ok": true}})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, &calls
}

func wgObservation(gen string, available bool) registry.Observation {
	var caps []registry.Capability
	if available {
		caps = []registry.Capability{registry.AvailableCap(wgCapability, "device")}
	}
	return registry.Observation{Object: registry.ObjectID(wgEntity), Generation: gen, Address: wgEP,
		Capabilities: caps, ObservedAtMS: time.Now().UnixMilli()}
}

func wgGrantDoc(id string) *halgw.ScopedGrant {
	nb, exp := grantWindowMS()
	return &halgw.ScopedGrant{
		SchemaVersion: "fabric.contracts/v0.1",
		GrantID:       id, IssuerID: "coordinator-1", IssuerKind: "coordinator-key",
		Subject: wgPrincipal, Audience: []string{"enforcer-halgw"},
		EntityID: wgEntity, CapabilityID: wgCapability, Generation: wgGeneration,
		Operations: []string{"control"}, NotBeforeMS: nb,
		ExpiresAtMS: exp,
	}
}

func wgRequest(actionID, grantID string) map[string]any {
	now := time.Now().UnixMilli()
	return map[string]any{
		"endpoint": wgEP, "method": "media.play",
		"action_id": actionID, "request_digest": "sha256:" + strings.Repeat("a", 64),
		"expires_at_ms": now + 24*3600_000,
		"grant_id":      grantID, "principal_id": wgPrincipal,
		"entity_id": wgEntity, "capability_id": wgCapability,
		"observed_generation": wgGeneration,
	}
}

// TestWorkerGatewayValidateIsTheSingleGate mirrors fabricd's FNDW8-01 gate:
// Validate alone refuses every incoherent composition before anything opens.
func TestWorkerGatewayValidateIsTheSingleGate(t *testing.T) {
	ok := func(c workerGatewayConfig) bool { return c.Validate() == nil }
	cases := []struct {
		name string
		cfg  workerGatewayConfig
		want bool
	}{
		{"zero value", workerGatewayConfig{}, true},
		{"dev coherent", workerGatewayConfig{AuthorityMode: "dev", GrantsDir: "g", LedgerDir: "l"}, true},
		{"options without authority", workerGatewayConfig{LedgerDir: "l"}, false},
		{"dev missing grants", workerGatewayConfig{AuthorityMode: "dev", LedgerDir: "l"}, false},
		{"dev missing ledger", workerGatewayConfig{AuthorityMode: "dev", GrantsDir: "g"}, false},
		{"store-backed refused", workerGatewayConfig{AuthorityMode: "store-backed", GrantsDir: "g", LedgerDir: "l"}, false},
		{"unknown mode", workerGatewayConfig{AuthorityMode: "kafka", GrantsDir: "g", LedgerDir: "l"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ok(c.cfg)
			if c.want && !got {
				t.Fatalf("Validate refused a coherent config: %v", c.cfg.Validate())
			}
			if !c.want && got {
				t.Fatalf("Validate accepted an incoherent config: %v", c.cfg)
			}
		})
	}
	if err := (workerGatewayConfig{AuthorityMode: "store-backed", GrantsDir: "g", LedgerDir: "l"}).Validate(); err == nil ||
		!strings.Contains(err.Error(), "coordinator") {
		t.Fatalf("store-backed refusal = %v, want a precise reason pointing at the coordinator's store", err)
	}
}

// TestWorkerGatewayDevCompositionEnforcesAndGrantsSend proves the worker's
// composed halgw config enforces over the real fabric lane: no grant →
// UNAUTHORIZED with zero wire calls; a recorded grant sends exactly once;
// a revocation file refuses the next request with no further wire call.
func TestWorkerGatewayDevCompositionEnforcesAndGrantsSend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	grantsDir := filepath.Join(dir, "grants")
	if err := writeWorkerGrantDoc(grantsDir, "grant-ok", wgGrantDoc("grant-ok")); err != nil {
		t.Fatal(err)
	}
	rosterPath := filepath.Join(dir, "roster.json")
	if err := writeWorkerObservationFile(rosterPath, []registry.Observation{wgObservation(wgGeneration, true)}); err != nil {
		t.Fatal(err)
	}
	cfg := workerGatewayConfig{
		AuthorityMode: "dev", GrantsDir: grantsDir,
		LedgerDir: filepath.Join(dir, "sendledger"), EnforcerID: "enforcer-halgw",
		RosterFile: rosterPath,
	}
	gw, err := composeWorkerGateway(ctx, cfg, wgLog())
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	if gw == nil || gw.Authority == nil || gw.Registry == nil || gw.Roster == nil {
		t.Fatal("composed worker gateway is incomplete")
	}

	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-worker", Store: filepath.Join(dir, "fabric.db"),
		Objects: filepath.Join(dir, "obj"), Resources: fabric.Resources{"cpu_milli": 8000},
		Log: wgLog(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	fake, calls := wgFake(t)
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.URL, Token: "tok", Log: wgLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
	}); err != nil {
		t.Fatalf("register gateway adapter: %v", err)
	}

	call := func(req map[string]any) (string, string) {
		t.Helper()
		payload, err := structpb.NewStruct(req)
		if err != nil {
			t.Fatal(err)
		}
		cctx, cdone := context.WithTimeout(ctx, 30*time.Second)
		defer cdone()
		_, err = fabric.Do[*structpb.Struct](cctx, f, halgw.CapCommand, payload)
		if err == nil {
			return "", ""
		}
		var fe *fabric.Error
		if ok := errorAs(err, &fe); ok {
			return fe.Code, fe.Message
		}
		return "??", err.Error()
	}

	// No grant: UNAUTHORIZED, zero wire calls.
	if code, msg := call(wgRequest("no-grant-1", "")); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("no-grant effect = %q (%s), want UNAUTHORIZED", code, msg)
	}
	// Recorded grant: sent exactly once.
	if code, msg := call(wgRequest("granted-1", "grant-ok")); code != "" {
		t.Fatalf("granted effect refused: %s %s", code, msg)
	}
	if len(*calls) != 1 || (*calls)[0] != "media.play" {
		t.Fatalf("wire calls = %v, want exactly media.play", *calls)
	}
	// Revocation file: the next request is refused and nothing new reaches the wire.
	if err := os.MkdirAll(filepath.Join(grantsDir, "revocations"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(grantsDir, "revocations", "grant-ok"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, msg := call(wgRequest("revoked-1", "grant-ok")); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("revoked effect = %q (%s), want UNAUTHORIZED", code, msg)
	}
	if len(*calls) != 1 {
		t.Fatalf("wire calls after revocation = %d, want 1", len(*calls))
	}
}

// TestScopedFromStoreGrantMapping: the durable store grant row maps to the
// halgw-compatible document the send boundary verifies claims against.
func TestScopedFromStoreGrantMapping(t *testing.T) {
	g := &store.Grant{
		GrantID: "grant-9", IssuerID: "coordinator-key", Subject: "p",
		Audience: []string{"enforcer-halgw"},
		EntityID: "ipad-b.hal", CapabilityID: "ipad-b.hal.control", Generation: "mock-g1",
		Operations: []string{"control"}, DataClasses: []string{"display_content"},
		Destinations: []string{"ipad-b.hal"}, ExpiresAtMS: 123, RevocationEpoch: 1, Revoked: true,
		ParentScope: &store.GrantParentScope{Operations: []string{"control"}, ExpiresAtMS: 456},
	}
	sg := scopedFromStoreGrant(g)
	if sg == nil || sg.GrantID != g.GrantID || sg.IssuerID != g.IssuerID ||
		sg.IssuerKind != "coordinator-key" || sg.Subject != g.Subject ||
		sg.EntityID != g.EntityID || sg.CapabilityID != g.CapabilityID ||
		sg.Generation != g.Generation || len(sg.Operations) != 1 ||
		sg.RevocationEpoch != 1 || !sg.Revoked || sg.ParentScope == nil ||
		sg.ParentScope.ExpiresAtMS != 456 {
		t.Fatalf("mapped grant = %+v, want field-aligned rows", sg)
	}
	if scopedFromStoreGrant(nil) != nil {
		t.Fatal("nil grant mapped to a non-nil document")
	}
}

// errorAs is errors.As with an explicit *fabric.Error target.
func errorAs(err error, target **fabric.Error) bool {
	for err != nil {
		if fe, ok := err.(*fabric.Error); ok {
			*target = fe
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// Worker composition installs the Phase-6 SessionManager over the same
// authority + registry + enforcer the adapter will use, with a durable
// cleanup-receipt recorder under the ledger directory.
func TestWorkerGatewayCompositionInstallsSessions(t *testing.T) {
	dir := t.TempDir()
	grantsDir := filepath.Join(dir, "grants")
	nb, ex := grantWindowMS()
	if err := writeWorkerGrantDoc(grantsDir, "grant-view", &halgw.ScopedGrant{
		SchemaVersion: "fabric.contracts/v0.1", GrantID: "grant-view",
		IssuerID: "coordinator-1", IssuerKind: "coordinator-key",
		Subject: wgPrincipal, Audience: []string{"enforcer-halgw"},
		EntityID: wgEntity, CapabilityID: wgCapability, Generation: wgGeneration,
		Operations: []string{"consume"}, NotBeforeMS: nb, ExpiresAtMS: ex,
	}); err != nil {
		t.Fatal(err)
	}
	rosterPath := filepath.Join(dir, "roster.json")
	if err := writeWorkerObservationFile(rosterPath, []registry.Observation{wgObservation(wgGeneration, true)}); err != nil {
		t.Fatal(err)
	}
	cfg := workerGatewayConfig{
		AuthorityMode: "dev", GrantsDir: grantsDir,
		LedgerDir: filepath.Join(dir, "sendledger"), EnforcerID: "enforcer-halgw",
		RosterFile: rosterPath,
	}
	gw, err := composeWorkerGateway(context.Background(), cfg, wgLog())
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	if gw.Sessions == nil {
		t.Fatal("worker composition did not install a SessionManager")
	}
	if gw.Sessions.Registry() != gw.Registry {
		t.Fatal("session manager and adapter registry are not one projection")
	}

	// The manager opens a granted session against the composed authority and
	// records cleanup receipts durably.
	spec := halgw.SessionSpec{
		SessionID: "wg-session-1", SourceBindingID: "bind-view",
		SourceEntityID: wgEntity, SourceGeneration: wgGeneration, CaptureLeaseID: "lease-view",
		Format:      halgw.MediaFormat{Media: "audio", Encoding: "opus-mock"},
		Transport:   halgw.SessionTransport{ProfileID: "mock-transport", EndpointRef: wgEP, CredentialRef: "cred"},
		Buffering:   halgw.SessionBuffering{MaxFrames: 64, MaxBytes: 1048576, MaxAgeMS: 1000, Overflow: "drop_oldest"},
		ExpiresAtMS: ex, State: halgw.SessionStateActive, GrantedOperations: []string{"consume"},
		Consumers: []halgw.SessionConsumer{{ConsumerID: "job-meter", BindingID: "bind-meter",
			PrincipalID: wgPrincipal, Purpose: "view", GrantIDs: []string{"grant-view"}, LeaseID: "lease-meter"}},
	}
	if err := gw.Sessions.Open(context.Background(), spec); err != nil {
		t.Fatalf("session open over composed authority: %v", err)
	}
	if _, err := gw.Sessions.Disconnect(spec.SessionID); err != nil {
		t.Fatalf("disconnect: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(cfg.LedgerDir, "sessions", "receipts.json"))
	if err != nil {
		t.Fatalf("cleanup receipt not durably recorded: %v", err)
	}
	var receipts map[string]halgw.CleanupReceipt
	if err := json.Unmarshal(raw, &receipts); err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 1 || receipts["cleanup-wg-session-1-1"].Status != "unknown" {
		t.Fatalf("receipts = %+v, want the disconnect unknown receipt", receipts)
	}
}
