package main

// gateway_composition_e2e_test.go is the F10 composition install e2e
// (cmd/fabricd/gateway.go): the authority chain composed from real serve()
// config is installed onto a running worker adapter (adapters/halgw) and the
// effect path is driven end to end over the fabric lane.
//
// Seams, labeled: the adapter runs on a real fabric.Fabric worker+coordinator
// (fabric.Open, in-process bus — the shape halgw's own tests and this
// package's recovery e2e use); the device endpoint is a fake halgw HTTP
// gateway that counts wire calls; the registry feed is a validated static
// roster (registry.SliceSource — DEV feed); the grant authority is
// DevAuthority over operator grant documents (DEV, durable on disk — the
// store has no grant rows; see gateway.go). The durable send ledger and the
// registry projection (generation/withdrawal) are the real adapter pieces.

import (
	"context"
	"encoding/json"
	"errors"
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
	"google.golang.org/protobuf/types/known/structpb"
)

// gwFixtureNow is the adapter clock: it matches the fixture grant windows
// (grants.json now_ms = 1757000500000).
var gwFixtureNow = time.UnixMilli(1757000500000)

const (
	gwEP          = "hal://fleet/ipad-b/hal"
	gwEntity      = "ipad-b.hal"
	gwCapability  = "ipad-b.hal.control"
	gwGeneration  = "mock-g1"
	gwPrincipal   = "principal-ops-1"
	gwEnforcer    = "enforcer-halgw"
	gwGrantWindow = 1757003600000 // fixture grant expiry, ms
)

func gwLog() *slog.Logger {
	if os.Getenv("FABRIC_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// gwPad is one fake-gateway roster entry.
func gwPad() map[string]any {
	return map[string]any{
		"endpoint": gwEP, "kind": "hal", "node": "ipad-b",
		"service": "nodehald", "reachable": true,
	}
}

// gwFake is a minimal host/halgw stand-in: /list returns the roster, /call
// counts wire methods and answers ok.
type gwFake struct {
	*httptest.Server
	calls []string
}

func gwNewFake(t *testing.T) *gwFake {
	t.Helper()
	f := &gwFake{}
	mux := http.NewServeMux()
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fleet-Token") != "tok" {
			w.WriteHeader(401)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": []map[string]any{gwPad()}})
	})
	mux.HandleFunc("/describe", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "boot_id": "boot-1", "build": "0.1-6"})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.calls = append(f.calls, body.Method)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "ms": 12.0,
			"boot_id": "boot-1", "result": map[string]any{"ok": true}})
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

// gwObservation is the registry projection row for the fake panel.
func gwObservation(gen string, available bool) registry.Observation {
	var caps []registry.Capability
	if available {
		caps = []registry.Capability{registry.AvailableCap("ipad-b.hal.control", "device")}
	}
	return registry.Observation{
		Object: registry.ObjectID(gwEntity), Generation: gen, Address: gwEP,
		Capabilities: caps, ObservedAtMS: gwFixtureNow.UnixMilli(),
	}
}

// gwGrant builds the standard fixture-style control grant document for the hal device.
func gwGrant(id string) *halgw.ScopedGrant {
	return &halgw.ScopedGrant{
		SchemaVersion: "fabric.contracts/v0.1",
		GrantID:       id, IssuerID: "coordinator-1", IssuerKind: "coordinator-key",
		Subject: gwPrincipal, Audience: []string{gwEnforcer},
		EntityID: gwEntity, CapabilityID: gwCapability, Generation: gwGeneration,
		Operations: []string{"control"}, NotBeforeMS: 1757000000000,
		ExpiresAtMS: gwGrantWindow,
	}
}

// gwRequest builds one effect request body: durable action identity + digest +
// expiry + grant claim + object binding.
func gwRequest(actionID, grantID string, observedGen string) map[string]any {
	return map[string]any{
		"endpoint": gwEP, "method": "media.play",
		"action_id":           actionID,
		"request_digest":      "sha256:" + strings.Repeat("a", 64),
		"expires_at_ms":       gwGrantWindow - 600000,
		"grant_id":            grantID,
		"principal_id":        gwPrincipal,
		"entity_id":           gwEntity,
		"capability_id":       gwCapability,
		"observed_generation": observedGen,
	}
}

// gwInstall is one running worker + composed adapter + fake gateway.
type gwInstall struct {
	f       *fabric.Fabric
	fake    *gwFake
	gateway *Gateway
	ledger  string
	db      string // coordinator sqlite path (probes/evidence)
}

func gwOpenInstall(t *testing.T, compose func(*GatewayConfig)) *gwInstall {
	t.Helper()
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
	if compose != nil {
		compose(&cfg)
	}
	gw, err := ComposeGateway(t.Context(), nil, cfg, gwLog())
	if err != nil {
		t.Fatalf("compose gateway: %v", err)
	}
	if gw == nil {
		t.Fatal("gateway composition not installed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-omen", Objects: filepath.Join(dir, "obj"), Store: filepath.Join(dir, "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 8000}, Log: gwLog(),
	})
	if err != nil {
		cancel()
		t.Fatalf("open fabric: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	fake := gwNewFake(t)
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.URL, Token: "tok", Log: gwLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
		Sessions: gw.Sessions,
		Now:      func() time.Time { return gwFixtureNow }, Refresh: time.Hour,
	}); err != nil {
		t.Fatalf("register gateway adapter: %v", err)
	}
	return &gwInstall{f: f, fake: fake, gateway: gw, ledger: gw.LedgerDir, db: filepath.Join(dir, "fabric.db")}
}

// gwCall drives one device.command effect over the fabric Command lane
// (fabric.Do — the synchronous, ungated delivery path the adapter binds for
// its command capability) and returns the fabric error code ("" = success).
// The adapter's own handler runs in the worker, so the grant authority, the
// registry gate and the durable send ledger are all exercised over the real
// lane.
func gwCall(t *testing.T, in *gwInstall, req map[string]any) (string, string) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	_, err = fabric.Do[*structpb.Struct](ctx, in.f, halgw.CapCommand, payload)
	if err == nil {
		return "", ""
	}
	var fe *fabric.Error
	if errors.As(err, &fe) {
		return fe.Code, fe.Message
	}
	return "??", err.Error()
}

// gwDoReply runs one effect and returns the decoded reply struct (duplicate
// receipts and recorded statuses ride in it).
func gwDoReply(t *testing.T, in *gwInstall, req map[string]any) (*structpb.Struct, error) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	return fabric.Do[*structpb.Struct](ctx, in.f, halgw.CapCommand, payload)
}

func gwLedgerStatus(t *testing.T, ledger, actionID string) (string, bool) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(ledger, "ledger.json"))
	if err != nil {
		return "", false
	}
	var doc struct {
		Actions map[string]struct {
			Status string `json:"status"`
		} `json:"actions"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatalf("ledger unreadable: %v", err)
	}
	e, ok := doc.Actions[actionID]
	return e.Status, ok
}

// TestGatewayF10EffectWithoutGrantFailsClosed: an effectful send that claims
// no grant (and one that claims an unknown grant) is refused UNAUTHORIZED with
// zero wire calls.
func TestGatewayF10EffectWithoutGrantFailsClosed(t *testing.T) {
	in := gwOpenInstall(t, nil)
	// No grant claimed at all.
	req := gwRequest("no-grant-1", "", gwGeneration)
	if code, msg := gwCall(t, in, req); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("no-grant effect = %q (%s), want UNAUTHORIZED", code, msg)
	}
	// An unknown grant id is not authority either.
	req = gwRequest("unknown-grant-1", "grant-never-issued", gwGeneration)
	if code, msg := gwCall(t, in, req); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("unknown-grant effect = %q (%s), want UNAUTHORIZED", code, msg)
	}
	if n := len(in.fake.calls); n != 0 {
		t.Fatalf("the wire saw %d calls for ungranted effects", n)
	}
}

// TestGatewayF10GrantedEffectSendsAndLedgerRecords: with a durable grant and
// the ledger installed, the effect reaches the wire exactly once and the
// durable ledger records it as sent; the identical duplicate action id
// returns the recorded status with no second wire send.
func TestGatewayF10GrantedEffectSendsAndLedgerRecords(t *testing.T) {
	in := gwOpenInstall(t, nil)
	if code, msg := gwCall(t, in, gwRequest("granted-1", "grant-ok", gwGeneration)); code != "" {
		t.Fatalf("granted effect refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 || in.fake.calls[0] != "media.play" {
		t.Fatalf("wire calls = %v, want exactly media.play", in.fake.calls)
	}
	status, ok := gwLedgerStatus(t, in.ledger, "granted-1")
	if !ok || status != "sent" {
		t.Fatalf("ledger row for granted-1 = %q (present %v), want sent", status, ok)
	}
	// Coordinator retry: same action id, same digest → recorded status, no send.
	reply, err := gwDoReply(t, in, gwRequest("granted-1", "grant-ok", gwGeneration))
	if err != nil {
		t.Fatalf("duplicate same-id call errored: %v", err)
	}
	rec := reply.GetFields()["receipt"].GetStructValue()
	if rec == nil || !rec.GetFields()["duplicate"].GetBoolValue() {
		t.Fatalf("duplicate reply = %v, want receipt.duplicate=true", reply.AsMap())
	}
	if got := rec.GetFields()["state"].GetStringValue(); got != "sent" {
		t.Fatalf("recorded status = %q, want sent", got)
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("wire calls after duplicate = %d, want 1: a duplicate must never resend", len(in.fake.calls))
	}
}

// TestGatewayF10WithdrawnAndStaleGenerationRefuse: a withdrawn registry object
// and an object whose observed generation advanced past the grant's are both
// refused with LEASE_LOST and nothing reaches the wire.
func TestGatewayF10WithdrawnAndStaleGenerationRefuse(t *testing.T) {
	in := gwOpenInstall(t, nil)
	// Baseline: granted effect sends.
	if code, msg := gwCall(t, in, gwRequest("base-1", "grant-ok", gwGeneration)); code != "" {
		t.Fatalf("baseline refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("baseline wire calls = %d", len(in.fake.calls))
	}

	// Withdraw the object in the registry projection (empty capability set).
	if err := in.gateway.Registry.Apply(t.Context(), gwObservation(gwGeneration, false)); err != nil {
		t.Fatal(err)
	}
	if code, msg := gwCall(t, in, gwRequest("withdrawn-1", "grant-ok", gwGeneration)); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("withdrawn effect = %q (%s), want LEASE_LOST", code, msg)
	}

	// Re-arm availability at a NEW generation; the grant is pinned to the old
	// one, so the effect is stale and refused.
	if err := in.gateway.Registry.Apply(t.Context(), gwObservation("mock-g2", true)); err != nil {
		t.Fatal(err)
	}
	if code, msg := gwCall(t, in, gwRequest("stale-1", "grant-ok", gwGeneration)); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("stale-generation effect = %q (%s), want LEASE_LOST", code, msg)
	}
	// Claiming the current generation also cannot resurrect the old grant:
	// the authority's observed generation (mock-g2) no longer matches the
	// grant's pinned mock-g1.
	if code, msg := gwCall(t, in, gwRequest("stale-2", "grant-ok", "mock-g2")); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("advanced-generation effect = %q (%s), want LEASE_LOST", code, msg)
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("the wire saw %d calls across withdrawn/stale refusals", len(in.fake.calls))
	}
}

// TestGatewayF10RevocationFailsClosed: an operator revocation written to the
// grants directory revokes the grant durably; the next verification refuses.
func TestGatewayF10RevocationFailsClosed(t *testing.T) {
	in := gwOpenInstall(t, nil)
	if code, msg := gwCall(t, in, gwRequest("revoked-1", "grant-ok", gwGeneration)); code != "" {
		t.Fatalf("pre-revocation effect refused: %s %s", code, msg)
	}
	auth, ok := in.gateway.Authority.(*DevAuthority)
	if !ok {
		t.Fatalf("authority is %T, want *DevAuthority", in.gateway.Authority)
	}
	if err := auth.Revoke("grant-ok"); err != nil {
		t.Fatal(err)
	}
	if code, msg := gwCall(t, in, gwRequest("revoked-2", "grant-ok", gwGeneration)); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("revoked effect = %q (%s), want UNAUTHORIZED", code, msg)
	}
	if n := len(in.fake.calls); n != 1 {
		t.Fatalf("wire calls = %d, want 1 (only the pre-revocation send)", n)
	}
	// Durability: a fresh DevAuthority over the same grants directory (the one
	// the composition opened) still sees the revocation epoch.
	auth2, err := NewDevAuthority(grantsDirOf(t, in), in.gateway.Registry, nil)
	if err != nil {
		t.Fatal(err)
	}
	if epoch, err := auth2.RevocationEpoch(t.Context(), "grant-ok"); err != nil || epoch == 0 {
		t.Fatalf("fresh authority revocation epoch = %d, %v; want > 0", epoch, err)
	}
	if code, msg := gwCall(t, in, gwRequest("revoked-3", "grant-ok", gwGeneration)); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("effect under a fresh authority view = %q (%s), want UNAUTHORIZED", code, msg)
	}
}

// grantsDirOf recovers the grants directory the composition opened from the
// install's authority (the only location its revocation files live).
func grantsDirOf(t *testing.T, in *gwInstall) string {
	t.Helper()
	auth, ok := in.gateway.Authority.(*DevAuthority)
	if !ok {
		t.Fatalf("authority is %T, want *DevAuthority", in.gateway.Authority)
	}
	dir := auth.dir
	if dir == "" {
		t.Fatal("dev authority has no directory")
	}
	return dir
}

// TestGatewayF10ComposeRefusesUnimplementedOrIncoherent: store-backed is
// refused at boot with the precise reason, dev without a ledger/grants fails
// closed, and an unknown mode fails closed.
func TestGatewayF10ComposeValidateIsTheSingleGate(t *testing.T) {
	dir := t.TempDir()
	refuse := []struct {
		name string
		cfg  GatewayConfig
		want string
	}{
		{"grants-dir only refused", GatewayConfig{GrantsDir: filepath.Join(dir, "grants")}, "authority"},
		{"ledger-dir only refused", GatewayConfig{LedgerDir: dir}, "authority"},
		{"ledger-identity only refused", GatewayConfig{LedgerIdentity: "ledger-1"}, "authority"},
		{"enforcer only refused", GatewayConfig{EnforcerID: "enforcer-x"}, "authority"},
		{"roster-file only refused", GatewayConfig{RosterFile: filepath.Join(dir, "r.json")}, "authority"},
		{"registry-dir only refused", GatewayConfig{RegistryDir: dir}, "authority"},
		{"grants+ledger without authority refused", GatewayConfig{GrantsDir: dir, LedgerDir: dir}, "authority"},
		{"store-backed with dev-only grants-dir refused", GatewayConfig{AuthorityMode: "store-backed", GrantsDir: filepath.Join(dir, "grants"), LedgerDir: dir}, "grants-dir"},
		{"store-backed without ledger refused", GatewayConfig{AuthorityMode: "store-backed"}, "ledger-dir"},
		{"unknown mode refused", GatewayConfig{AuthorityMode: "magic", LedgerDir: dir}, "unknown"},
		{"dev without grants refused", GatewayConfig{AuthorityMode: "dev", LedgerDir: dir}, "grants"},
		{"dev without ledger refused", GatewayConfig{AuthorityMode: "dev", GrantsDir: dir}, "ledger"},
		{"dev grants+identity without ledger refused", GatewayConfig{AuthorityMode: "dev", GrantsDir: dir, LedgerIdentity: "ledger-1"}, "ledger"},
	}
	for _, c := range refuse {
		c := c
		t.Run(c.name, func(t *testing.T) {
			if err := c.cfg.Validate(); err == nil {
				t.Fatalf("Validate accepted %+v", c.cfg)
			} else if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate error %q does not name %q", err, c.want)
			}
			if _, err := ComposeGateway(t.Context(), nil, c.cfg, gwLog()); err == nil {
				t.Fatalf("ComposeGateway accepted %+v", c.cfg)
			}
		})
	}
	// store-backed + ledger passes Validate (the protected store handle is a
	// compose-time requirement, checked in gateway_store_e2e_test.go) but
	// ComposeGateway without the handle refuses precisely.
	sb := GatewayConfig{AuthorityMode: "store-backed", LedgerDir: filepath.Join(dir, "lsb")}
	if err := sb.Validate(); err != nil {
		t.Fatalf("valid store-backed config refused by Validate: %v", err)
	}
	if _, err := ComposeGateway(t.Context(), nil, sb, gwLog()); err == nil || !strings.Contains(err.Error(), "store handle") {
		t.Fatalf("store-backed compose without the store handle = %v, want a store-handle error", err)
	}
	good := []GatewayConfig{
		{AuthorityMode: "dev", GrantsDir: filepath.Join(dir, "g1"), LedgerDir: filepath.Join(dir, "l1")},
		{AuthorityMode: "dev", GrantsDir: filepath.Join(dir, "g2"), LedgerDir: filepath.Join(dir, "l2"), EnforcerID: "enforcer-x"},
		{AuthorityMode: "dev", GrantsDir: filepath.Join(dir, "g3"), LedgerDir: filepath.Join(dir, "l3"), LedgerIdentity: "ledger-1"},
		{AuthorityMode: "dev", GrantsDir: filepath.Join(dir, "g4"), LedgerDir: filepath.Join(dir, "l4"), RegistryDir: filepath.Join(dir, "reg4")},
	}
	for _, c := range good {
		if err := c.Validate(); err != nil {
			t.Fatalf("coherent config refused by Validate: %+v: %v", c, err)
		}
		if _, err := ComposeGateway(t.Context(), nil, c, gwLog()); err != nil {
			t.Fatalf("coherent config refused by ComposeGateway: %+v: %v", c, err)
		}
	}
	gw, err := ComposeGateway(t.Context(), nil, GatewayConfig{}, gwLog())
	if err != nil || gw != nil {
		t.Fatalf("empty composition = %v, %v; want nil, nil", gw, err)
	}
}

// TestGatewayF10DevAuthoritySingleProjectionWiring (FNDW8-02): DevAuthority
// declares the registry store it reads generations from (ProjectionBacked), so
// halgw.RequireSingleProjection can prove the composition's authority and the
// adapter gate on one store. A mismatched store fails loudly; ComposeGateway
// constructs DevAuthority over the same store it hands the adapter and runs
// the seam.
func TestGatewayF10DevAuthoritySingleProjectionWiring(t *testing.T) {
	regA, err := registry.Open("")
	if err != nil {
		t.Fatal(err)
	}
	regB, err := registry.Open("")
	if err != nil {
		t.Fatal(err)
	}
	authA, err := NewDevAuthority(filepath.Join(t.TempDir(), "grants"), regA, func() time.Time { return gwFixtureNow })
	if err != nil {
		t.Fatal(err)
	}
	// Compile-time proof of ProjectionBacked; the runtime check that follows
	// asserts it declares the store it reads from.
	pb := halgw.ProjectionBacked(authA)
	if pb.RegistryStore() != regA {
		t.Fatal("DevAuthority declares a registry store it does not read from")
	}
	err = halgw.RequireSingleProjection(regB, authA)
	if err == nil || !strings.Contains(err.Error(), "one projection") {
		t.Fatalf("mismatched projection check = %v, want a one-projection error", err)
	}
	if err := halgw.RequireSingleProjection(regA, authA); err != nil {
		t.Fatalf("matching projection check refused: %v", err)
	}

	gc := GatewayConfig{AuthorityMode: "dev",
		GrantsDir: filepath.Join(t.TempDir(), "grants"), LedgerDir: filepath.Join(t.TempDir(), "ledger")}
	gw, err := ComposeGateway(t.Context(), nil, gc, gwLog())
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	compAuth, ok := gw.Authority.(halgw.ProjectionBacked)
	if !ok {
		t.Fatal("composed authority is not ProjectionBacked")
	}
	if compAuth.RegistryStore() != gw.Registry {
		t.Fatal("composed authority and adapter registry are not one store")
	}
	if err := halgw.RequireSingleProjection(gw.Registry, gw.Authority); err != nil {
		t.Fatalf("composed wiring failed the single-projection check: %v", err)
	}
}

// TestGatewayF10LeaseScopedRendererEffectFailsClosed: scene/render/wallconfig/
// asset.put effects are lease-scoped (FNDW6-02) — even with a valid covering
// grant they are refused until the claim names a fenced lease and a lease
// authority is installed. The composition ships no lease authority (F10
// open), so renderer-content effects fail closed with LEASE_LOST
// (lease-required): the installed composition never sends them. Device-control
// verbs (media.play etc.) are the effect surface the composition can send
// today.
func TestGatewayF10LeaseScopedRendererEffectFailsClosed(t *testing.T) {
	dir := t.TempDir()
	reg, err := registry.Open("")
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Apply(t.Context(), registry.Observation{
		Object: registry.ObjectID("ipad-b.panel"), Generation: "mock-g1",
		Address:      "hal://fleet/ipad-b/render",
		Capabilities: []registry.Capability{registry.AvailableCap("panel.render", "display-output")},
		ObservedAtMS: gwFixtureNow.UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	g := gwGrant("grant-render-1")
	g.EntityID, g.CapabilityID, g.Operations = "ipad-b.panel", "panel.render", []string{"render"}
	g.Generation = "mock-g1"
	if err := WriteGrantFile(dir, g.GrantID, g); err != nil {
		t.Fatal(err)
	}
	auth, err := NewDevAuthority(dir, reg, func() time.Time { return gwFixtureNow })
	if err != nil {
		t.Fatal(err)
	}
	// A scene.present claim with everything except the lease fence.
	claim := halgw.EffectClaim{
		PrincipalID: gwPrincipal, EntityID: "ipad-b.panel", CapabilityID: "panel.render",
		ObservedGeneration: "mock-g1", Endpoint: "hal://fleet/ipad-b/render",
		Method: "scene.present", ActionID: "render-lease-1",
		RequestDigest: "sha256:" + strings.Repeat("b", 64),
		ExpiresAtMS:   gwGrantWindow - 600000, GrantID: g.GrantID,
	}
	err = halgw.VerifyEffect(t.Context(), auth, gwEnforcer, claim, gwFixtureNow)
	if err == nil {
		t.Fatal("a lease-scoped renderer effect without a lease fence was verified: must fail closed")
	}
	var denial *halgw.Denial
	if !errors.As(err, &denial) {
		t.Fatalf("err = %v, want a Denial", err)
	}
	if denial.Reason != "lease-required" {
		t.Fatalf("reason = %q, want lease-required", denial.Reason)
	}
}
