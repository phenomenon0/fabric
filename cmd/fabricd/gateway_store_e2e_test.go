package main

// gateway_store_e2e_test.go exercises the store-backed authority mode of the
// F10 composition (cmd/fabricd/gateway_store.go): StoreAuthority resolves the
// journaled grant/lease records the store's coordinator issuance surface wrote
// (store/authority.go), maps them onto halgw.ScopedGrant, and reads object
// generations/withdrawal from the same registry projection the adapter gates
// on (ProjectionBacked -> RequireSingleProjection).
//
// Every scenario runs against a REAL protected (journaled) store over the
// fabricd recovery harness's three-replica NATS cluster (OpenProtectedStore +
// lifecycleCluster), with a real fabric worker + halgw adapter composed with
// the store-backed authority, and a fake gateway counting wire calls.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/adapters/halgw"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/registry"
	"github.com/phenomenon0/fabric/store"
)

const (
	sbEPHal    = "hal://fleet/ipad-b/hal"
	sbEPRender = "hal://fleet/ipad-b/render"
)

func sbEntityHal() string    { return "ipad-b.hal" }
func sbEntityRender() string { return "ipad-b.panel" }

// sbObs builds a registry observation for one object.
func sbObs(entity, address, gen, capID string) registry.Observation {
	return registry.Observation{
		Object: registry.ObjectID(entity), Generation: gen, Address: address,
		Capabilities: []registry.Capability{registry.AvailableCap(capID, "device")},
		ObservedAtMS: gwFixtureNow.UnixMilli(),
	}
}

// sbFake is a two-door fake gateway.
type sbFake struct {
	*httptest.Server
	calls []string
}

func sbNewFake(t *testing.T) *sbFake {
	t.Helper()
	f := &sbFake{}
	mux := http.NewServeMux()
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": []map[string]any{
			{"endpoint": sbEPHal, "kind": "hal", "node": "ipad-b", "service": "nodehald", "reachable": true},
			{"endpoint": sbEPRender, "kind": "render", "node": "ipad-b", "service": "nodehald", "reachable": true},
		}})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.calls = append(f.calls, body.Method)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "ms": 1.0, "boot_id": "boot-1",
			"result": map[string]any{"ok": true}})
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

// sbInstall is one live store-backed composition.
type sbInstall struct {
	st     *store.Store
	gw     *Gateway
	f      *fabric.Fabric
	fake   *sbFake
	ledger string
}

func sbOpenProtectedStore(t *testing.T, dir string) *store.Store {
	t.Helper()
	urls := lifecycleCluster(t)
	b, err := natsbus.Open(t.Context(), natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	st, err := OpenProtectedStore(t.Context(), b, "home", filepath.Join(dir, "fabric.db"), 1, true, true, true, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func sbCompose(t *testing.T, dir string, st *store.Store) *Gateway {
	t.Helper()
	rosterPath := filepath.Join(dir, "roster.json")
	if err := WriteObservationsFile(rosterPath, []registry.Observation{
		sbObs(sbEntityHal(), sbEPHal, "mock-g1", "ipad-b.hal.control"),
		sbObs(sbEntityRender(), sbEPRender, "mock-g1", "panel.render"),
	}); err != nil {
		t.Fatal(err)
	}
	gw, err := ComposeGateway(t.Context(), st, GatewayConfig{
		AuthorityMode: "store-backed", LedgerDir: filepath.Join(dir, "sendledger"),
		EnforcerID: gwEnforcer, RosterFile: rosterPath,
		Now: func() time.Time { return gwFixtureNow },
	}, gwLog())
	if err != nil {
		t.Fatalf("compose store-backed: %v", err)
	}
	if _, ok := gw.Authority.(*StoreAuthority); !ok {
		t.Fatalf("authority = %T, want *StoreAuthority", gw.Authority)
	}
	if err := halgw.RequireSingleProjection(gw.Registry, gw.Authority); err != nil {
		t.Fatalf("composed wiring failed single projection: %v", err)
	}
	return gw
}

func sbOpenInstall(t *testing.T) *sbInstall {
	t.Helper()
	dir := t.TempDir()
	st := sbOpenProtectedStore(t, dir)
	gw := sbCompose(t, dir, st)
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-sb", Objects: filepath.Join(dir, "obj"), Store: filepath.Join(dir, "worker.db"),
		Resources: fabric.Resources{"cpu_milli": 8000}, Log: gwLog(),
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close(); cancel(); st.Close() })
	fake := sbNewFake(t)
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.URL, Token: "tok", Log: gwLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
		Now: func() time.Time { return gwFixtureNow }, Refresh: time.Hour,
	}); err != nil {
		t.Fatalf("register adapter: %v", err)
	}
	return &sbInstall{st: st, gw: gw, f: f, fake: fake, ledger: gw.LedgerDir}
}

func sbIssueGrant(t *testing.T, st *store.Store, id string, ops ...string) {
	t.Helper()
	if err := st.IssueGrant(gwFixtureNow, store.Grant{
		GrantID: id, IssuerID: "coordinator-1", Subject: gwPrincipal,
		Audience: []string{gwEnforcer}, EntityID: sbEntityHal(),
		CapabilityID: "ipad-b.hal.control", Generation: "mock-g1",
		Operations: ops, NotBeforeMS: 1757000000000, ExpiresAtMS: gwGrantWindow,
	}); err != nil {
		t.Fatal(err)
	}
}

func sbClaim(actionID, grantID string) map[string]any {
	return map[string]any{
		"endpoint": sbEPHal, "method": "media.play",
		"action_id": actionID, "request_digest": "sha256:" + strings.Repeat("c", 64),
		"expires_at_ms": gwGrantWindow - 600000, "grant_id": grantID,
		"principal_id": gwPrincipal, "entity_id": sbEntityHal(),
		"capability_id": "ipad-b.hal.control", "observed_generation": "mock-g1",
	}
}

// sbCall drives one device.command effect over the Command lane and returns
// (code, message); "" code means success.
func sbCall(t *testing.T, in *sbInstall, req map[string]any) (string, string) {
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

func sbDoReply(t *testing.T, in *sbInstall, req map[string]any) (*structpb.Struct, error) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	return fabric.Do[*structpb.Struct](ctx, in.f, halgw.CapCommand, payload)
}

// TestGatewayStoreBackedControlEffectPath: grant issued through the store
// issuance surface → one wire send + sent ledger row; duplicate id → recorded
// status no resend; revoke (durable epoch bump) → UNAUTHORIZED zero wire;
// advanced registry generation → LEASE_LOST zero wire.
func TestGatewayStoreBackedControlEffectPath(t *testing.T) {
	in := sbOpenInstall(t)
	sbIssueGrant(t, in.st, "sb-control-1", "control")

	if code, msg := sbCall(t, in, sbClaim("sb-send-1", "sb-control-1")); code != "" {
		t.Fatalf("granted effect refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 || in.fake.calls[0] != "media.play" {
		t.Fatalf("wire calls = %v, want exactly media.play", in.fake.calls)
	}
	status, ok := gwLedgerStatus(t, in.ledger, "sb-send-1")
	if !ok || status != "sent" {
		t.Fatalf("ledger row = %q (present %v), want sent", status, ok)
	}

	// Duplicate same id + digest: recorded status, no resend.
	reply, err := sbDoReply(t, in, sbClaim("sb-send-1", "sb-control-1"))
	if err != nil {
		t.Fatalf("duplicate errored: %v", err)
	}
	rec := reply.GetFields()["receipt"].GetStructValue()
	if rec == nil || !rec.GetFields()["duplicate"].GetBoolValue() || rec.GetFields()["state"].GetStringValue() != "sent" {
		t.Fatalf("duplicate reply = %v, want recorded sent", reply.AsMap())
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("wire calls after duplicate = %d, want 1", len(in.fake.calls))
	}

	// Revoke (durable epoch bump): refused, zero wire.
	if err := in.st.RevokeGrant(gwFixtureNow, "sb-control-1", "operator revoked"); err != nil {
		t.Fatal(err)
	}
	if code, msg := sbCall(t, in, sbClaim("sb-rev-1", "sb-control-1")); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("revoked effect = %q (%s), want UNAUTHORIZED", code, msg)
	}

	// Advanced registry generation on a second live grant: LEASE_LOST.
	sbIssueGrant(t, in.st, "sb-control-2", "control")
	if code, msg := sbCall(t, in, sbClaim("sb-stale-0", "sb-control-2")); code != "" {
		t.Fatalf("baseline before generation advance refused: %s %s", code, msg)
	}
	if err := in.gw.Registry.Apply(t.Context(), sbObs(sbEntityHal(), sbEPHal, "mock-g2", "ipad-b.hal.control")); err != nil {
		t.Fatal(err)
	}
	if code, msg := sbCall(t, in, sbClaim("sb-stale-1", "sb-control-2")); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("stale-generation effect = %q (%s), want LEASE_LOST", code, msg)
	}
	if n := len(in.fake.calls); n != 2 {
		t.Fatalf("wire calls = %d, want 2 (send + baseline)", n)
	}
}

// TestGatewayStoreBackedLeaseScopedRenderer: a store-issued lease + lease-
// scoped renderer grant sends scene.present when the claim carries the fenced
// lease; omitting the lease fence is refused (lease-required); after the
// lease is released the same claim is refused LEASE_LOST.
func TestGatewayStoreBackedLeaseScopedRenderer(t *testing.T) {
	in := sbOpenInstall(t)
	if err := in.st.IssueLease(gwFixtureNow, store.Lease{
		LeaseID: "ls-render-1", EntityID: sbEntityRender(), CapabilityID: "panel.render",
		HolderPrincipalID: gwPrincipal, AuthorityTerm: 1, ResourceEpoch: 1,
		ExpiresAtMS: gwGrantWindow,
	}); err != nil {
		t.Fatal(err)
	}
	if err := in.st.IssueGrant(gwFixtureNow, store.Grant{
		GrantID: "sb-render-1", IssuerID: "coordinator-1", Subject: gwPrincipal,
		Audience: []string{gwEnforcer}, EntityID: sbEntityRender(),
		CapabilityID: "panel.render", Generation: "mock-g1",
		Operations: []string{"render"}, NotBeforeMS: 1757000000000, ExpiresAtMS: gwGrantWindow,
		LeaseID: "ls-render-1", LeaseTerm: 1, LeaseEpoch: 1,
	}); err != nil {
		t.Fatal(err)
	}
	claim := func(actionID string) map[string]any {
		return map[string]any{
			"endpoint": sbEPRender, "method": "scene.present",
			"action_id": actionID, "request_digest": "sha256:" + strings.Repeat("d", 64),
			"expires_at_ms": gwGrantWindow - 600000, "grant_id": "sb-render-1",
			"principal_id": gwPrincipal, "entity_id": sbEntityRender(),
			"capability_id": "panel.render", "observed_generation": "mock-g1",
		}
	}
	// Without the lease fence: lease-required refusal, zero wire.
	if code, msg := sbCall(t, in, claim("sb-ls-no-1")); code != fabric.ErrLeaseLost.Code || !strings.Contains(msg, "lease") {
		t.Fatalf("no-lease claim = %q (%s), want LEASE_LOST lease-required", code, msg)
	}
	// With the fenced lease: sent.
	withLease := claim("sb-ls-yes-1")
	withLease["lease_id"] = "ls-render-1"
	withLease["authority_term"] = float64(1)
	withLease["resource_epoch"] = float64(1)
	if code, msg := sbCall(t, in, withLease); code != "" {
		t.Fatalf("fenced lease-scoped effect refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 || in.fake.calls[0] != "scene.present" {
		t.Fatalf("wire calls = %v, want exactly scene.present", in.fake.calls)
	}
	// Release the lease: the same fenced claim is refused LEASE_LOST.
	if err := in.st.ReleaseLease(gwFixtureNow, "ls-render-1"); err != nil {
		t.Fatal(err)
	}
	if code, msg := sbCall(t, in, withLease); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("released-lease claim = %q (%s), want LEASE_LOST", code, msg)
	}
}

// TestGatewayStoreBackedAuthorityRestart: a fresh StoreAuthority over the same
// journal store (reopened) enforces identically — the live grant still
// verifies, the revoked grant stays refused, and re-issuance on the reopened
// store works.
func TestGatewayStoreBackedAuthorityRestart(t *testing.T) {
	dir := t.TempDir()
	urls := lifecycleCluster(t)
	b, err := natsbus.Open(t.Context(), natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	db := filepath.Join(dir, "fabric.db")
	st, err := OpenProtectedStore(t.Context(), b, "home", db, 1, true, true, true, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := registry.Open("")
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Apply(t.Context(), sbObs(sbEntityHal(), sbEPHal, "mock-g1", "ipad-b.hal.control")); err != nil {
		t.Fatal(err)
	}
	auth1, err := NewStoreAuthority(st, reg, func() time.Time { return gwFixtureNow })
	if err != nil {
		t.Fatal(err)
	}
	sbIssueGrant(t, st, "restart-live", "control")
	sbIssueGrant(t, st, "restart-dead", "control")
	if err := st.RevokeGrant(gwFixtureNow, "restart-dead", "revoked before restart"); err != nil {
		t.Fatal(err)
	}
	verify := func(auth halgw.GrantAuthority, grantID string) error {
		return halgw.VerifyEffect(t.Context(), auth, gwEnforcer, halgw.EffectClaim{
			PrincipalID: gwPrincipal, EntityID: sbEntityHal(), CapabilityID: "ipad-b.hal.control",
			ObservedGeneration: "mock-g1", Endpoint: sbEPHal, Method: "media.play",
			ActionID: "restart-act", RequestDigest: "sha256:" + strings.Repeat("e", 64),
			ExpiresAtMS: gwGrantWindow - 600000, GrantID: grantID,
		}, gwFixtureNow)
	}
	if err := verify(auth1, "restart-live"); err != nil {
		t.Fatalf("live grant refused pre-restart: %v", err)
	}
	if err := verify(auth1, "restart-dead"); err == nil {
		t.Fatal("revoked grant verified pre-restart")
	}
	// Reopen the same protected store (journal replay) and rebuild the
	// authority over the same records.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := OpenProtectedStore(t.Context(), b, "home", db, 2, false, true, false, "", nil, nil)
	if err != nil {
		t.Fatalf("reopen protected store: %v", err)
	}
	defer st2.Close()
	auth2, err := NewStoreAuthority(st2, reg, func() time.Time { return gwFixtureNow })
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(auth2, "restart-live"); err != nil {
		t.Fatalf("live grant refused after restart: %v", err)
	}
	if err := verify(auth2, "restart-dead"); err == nil {
		t.Fatal("revoked grant verified after restart: revocation did not survive replay")
	}
	sbIssueGrant(t, st2, "restart-after", "control")
	if err := verify(auth2, "restart-after"); err != nil {
		t.Fatalf("grant issued on the reopened store refused: %v", err)
	}
	if err := verify(auth2, "restart-never"); err == nil {
		t.Fatal("unknown grant verified")
	}
}

// TestGatewayStoreBackedLeaseBoundCrossObject (FNDW9-01): StoreAuthority
// implements halgw.LeaseBound, so VerifyEffect's cross-object lease check runs
// against real journaled leases. A live lease on object B can never satisfy a
// lease-scoped fence for object A, even with correct term/epoch; the matching
// lease sends.
func TestGatewayStoreBackedLeaseBoundCrossObject(t *testing.T) {
	in := sbOpenInstall(t)
	// Lease A covers the renderer object; grant GA is lease-scoped on it.
	if err := in.st.IssueLease(gwFixtureNow, store.Lease{
		LeaseID: "ls-a-render", EntityID: "ipad-b.panel", CapabilityID: "panel.render",
		HolderPrincipalID: gwPrincipal, AuthorityTerm: 1, ResourceEpoch: 1,
		ExpiresAtMS: gwGrantWindow,
	}); err != nil {
		t.Fatal(err)
	}
	if err := in.st.IssueGrant(gwFixtureNow, store.Grant{
		GrantID: "ga-render", IssuerID: "coordinator-1", Subject: gwPrincipal,
		Audience: []string{gwEnforcer}, EntityID: "ipad-b.panel", CapabilityID: "panel.render",
		Generation: "mock-g1", Operations: []string{"render"},
		NotBeforeMS: 1757000000000, ExpiresAtMS: gwGrantWindow,
		LeaseID: "ls-a-render", LeaseTerm: 1, LeaseEpoch: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// An attacker's live lease on the HAL object B (same term/epoch shape).
	if err := in.st.IssueLease(gwFixtureNow, store.Lease{
		LeaseID: "ls-b-hal", EntityID: "ipad-b.hal", CapabilityID: "ipad-b.hal.control",
		HolderPrincipalID: gwPrincipal, AuthorityTerm: 1, ResourceEpoch: 1,
		ExpiresAtMS: gwGrantWindow,
	}); err != nil {
		t.Fatal(err)
	}
	claim := func(actionID, leaseID string) map[string]any {
		c := map[string]any{
			"endpoint": sbEPRender, "method": "scene.present",
			"action_id": actionID, "request_digest": "sha256:" + strings.Repeat("f", 64),
			"expires_at_ms": gwGrantWindow - 600000, "grant_id": "ga-render",
			"principal_id": gwPrincipal, "entity_id": "ipad-b.panel",
			"capability_id": "panel.render", "observed_generation": "mock-g1",
		}
		if leaseID != "" {
			c["lease_id"] = leaseID
			c["authority_term"] = float64(1)
			c["resource_epoch"] = float64(1)
		}
		return c
	}
	// Matching lease: sent.
	if code, msg := sbCall(t, in, claim("sb-bound-1", "ls-a-render")); code != "" {
		t.Fatalf("matching lease-scoped effect refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 || in.fake.calls[0] != "scene.present" {
		t.Fatalf("wire calls = %v, want exactly scene.present", in.fake.calls)
	}
	// Cross-object lease (B against grant for A): refused LEASE_LOST, zero wire.
	if code, msg := sbCall(t, in, claim("sb-cross-1", "ls-b-hal")); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("cross-object lease = %q (%s), want LEASE_LOST", code, msg)
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("cross-object lease reached the wire: calls=%d", len(in.fake.calls))
	}
}
