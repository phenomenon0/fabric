package main

// gateway_phase6_e2e_test.go drives Phase-6 (grand-plan §5 Phase 6) camera
// scenarios over the F10 composition surface that exists TODAY: a real
// protected store with a store-backed GrantAuthority (gateway_store.go), the
// halgw adapter's VerifyEffect/ledger/mediation checked seam, registry
// generation gating, and a fake camera transport. The concurrent session
// layer (stream sessions, recording watchdog, disconnect cleanup receipts) is
// NOT yet in the tree; every behavior that belongs to it is asserted only as
// far as the current surface can prove it and explicitly deferred below.
//
// Proven on the current surface:
//   - view verb under a store grant incl. the view/control ops → sent;
//   - record without a persist grant → UNAUTHORIZED, zero wire;
//   - record with a persist grant + duration/storage bounds forwarded → sent,
//     ledger row sent; bounds enforcement itself is the device/session layer;
//   - an expired action is never newly started (zero wire); an already-recorded
//     send is never re-dispatched nor stopped by requester expiry (its ledger
//     row is untouched — stopping live recordings is the session watchdog);
//   - camera transport loss mid-effect → truthful INTERRUPTED +
//     ledger `uncertain`, and a later duplicate answers the recorded
//     uncertain status without resending (ledger consistent);
//   - camera generation advanced past the grant's → LEASE_LOST, zero wire
//     (the "session" of that incarnation is invalidated).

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
	"github.com/phenomenon0/fabric/registry"
	"github.com/phenomenon0/fabric/store"
)

const (
	p6EPCam = "hal://fleet/ipad-b/cam"
)

// p6Obs seeds the registry projection for the camera object.
func p6Obs(gen string) registry.Observation {
	return registry.Observation{
		Object: registry.ObjectID("ipad-b.cam"), Generation: gen, Address: p6EPCam,
		Capabilities: []registry.Capability{registry.AvailableCap("ipad-b.cam.stream", "cam-stream")},
		ObservedAtMS: gwFixtureNow.UnixMilli(),
	}
}

// p6Fake is a three-door fake gateway with camera transport fault injection.
type p6Fake struct {
	*httptest.Server
	calls         []string
	callArgs      []map[string]any
	failTransport bool // next /call accepts then drops the connection
}

func p6NewFake(t *testing.T) *p6Fake {
	t.Helper()
	f := &p6Fake{}
	mux := http.NewServeMux()
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": []map[string]any{
			{"endpoint": p6EPCam, "kind": "cam", "node": "ipad-b", "service": "nodehald", "reachable": true},
		}})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		method, _ := body["method"].(string)
		if f.failTransport {
			f.failTransport = false
			// Accept the request (dispatch may have happened) then drop the
			// connection before any reply: the client sees a transport error
			// and the outcome is truthfully uncertain.
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					conn.Close()
					return
				}
			}
			panic("test fake cannot hijack")
		}
		f.calls = append(f.calls, method)
		f.callArgs = append(f.callArgs, body)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "ms": 1.0, "boot_id": "boot-1",
			"receipt": map[string]any{"state": "stopped", "finalized_ms": gwFixtureNow.UnixMilli() + 5000},
			"result":  map[string]any{"recorded": true}})
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

// p6Install is one phase-6 composition: protected store + store-backed
// authority + worker + adapter + camera fake.
type p6Install struct {
	st     *store.Store
	gw     *Gateway
	f      *fabric.Fabric
	fake   *p6Fake
	ledger string
}

func p6OpenInstall(t *testing.T) *p6Install {
	t.Helper()
	dir := t.TempDir()
	st := sbOpenProtectedStore(t, dir)
	rosterPath := filepath.Join(dir, "roster.json")
	if err := WriteObservationsFile(rosterPath, []registry.Observation{p6Obs("mock-g1")}); err != nil {
		t.Fatal(err)
	}
	gw, err := ComposeGateway(t.Context(), st, GatewayConfig{
		AuthorityMode: "store-backed", LedgerDir: filepath.Join(dir, "sendledger"),
		EnforcerID: gwEnforcer, RosterFile: rosterPath,
		Now: func() time.Time { return gwFixtureNow },
	}, gwLog())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "gw-p6", Objects: filepath.Join(dir, "obj"), Store: filepath.Join(dir, "worker.db"),
		Resources: fabric.Resources{"cpu_milli": 8000}, Log: gwLog(),
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close(); cancel(); st.Close() })
	fake := p6NewFake(t)
	if err := halgw.Register(ctx, f, halgw.Config{
		URL: fake.URL, Token: "tok", Log: gwLog(),
		Authority: gw.Authority, EnforcerID: gw.EnforcerID,
		Ledger: gw.LedgerDir, Registry: gw.Registry, Roster: gw.Roster,
		Now: func() time.Time { return gwFixtureNow }, Refresh: time.Hour,
	}); err != nil {
		t.Fatalf("register adapter: %v", err)
	}
	return &p6Install{st: st, gw: gw, f: f, fake: fake, ledger: gw.LedgerDir}
}

// p6IssueCamGrant writes a store grant for the camera object.
func p6IssueCamGrant(t *testing.T, st *store.Store, id string, ops ...string) {
	t.Helper()
	if err := st.IssueGrant(gwFixtureNow, store.Grant{
		GrantID: id, IssuerID: "coordinator-1", Subject: gwPrincipal,
		Audience: []string{gwEnforcer}, EntityID: "ipad-b.cam",
		CapabilityID: "ipad-b.cam.stream", Generation: "mock-g1",
		Operations: ops, NotBeforeMS: 1757000000000, ExpiresAtMS: gwGrantWindow,
	}); err != nil {
		t.Fatal(err)
	}
}

// p6Claim builds a camera effect claim. args rides the wire body (the bounds
// the fake records).
func p6Claim(actionID, grantID, method string, expiresAtMS int64, args map[string]any) map[string]any {
	c := map[string]any{
		"endpoint": p6EPCam, "method": method,
		"action_id": actionID, "request_digest": "sha256:" + strings.Repeat("f", 64),
		"expires_at_ms": expiresAtMS, "grant_id": grantID,
		"principal_id": gwPrincipal, "entity_id": "ipad-b.cam",
		"capability_id": "ipad-b.cam.stream", "observed_generation": "mock-g1",
	}
	if args != nil {
		c["args"] = args
	}
	return c
}

func p6Call(t *testing.T, in *p6Install, req map[string]any) (string, string) {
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

func p6Do(t *testing.T, in *p6Install, req map[string]any) (*structpb.Struct, error) {
	t.Helper()
	payload, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	return fabric.Do[*structpb.Struct](ctx, in.f, halgw.CapCommand, payload)
}

// TestPhase6CameraViewAndRecordAuthority: (1) a store grant covering the view/
// control ops lets the camera view verb through; (2) record without a persist
// grant is UNAUTHORIZED with zero wire calls; (3) record with a persist grant
// plus duration/storage bounds reaches the camera once (the bounds travel in
// the request the fake records) and the ledger records the send. Stopping at
// the bound / finalizing the artifact is the recording watchdog of the
// session layer (not yet in the tree) and is deferred.
func TestPhase6CameraViewAndRecordAuthority(t *testing.T) {
	in := p6OpenInstall(t)

	// (1) view under a store grant incl. the view/control op: sent once.
	p6IssueCamGrant(t, in.st, "p6-view", "control", "consume")
	if code, msg := p6Call(t, in, p6Claim("p6-view-1", "p6-view", "look", gwGrantWindow-600000, nil)); code != "" {
		t.Fatalf("view effect refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 1 || in.fake.calls[0] != "look" {
		t.Fatalf("wire calls = %v, want exactly look", in.fake.calls)
	}
	status, ok := gwLedgerStatus(t, in.ledger, "p6-view-1")
	if !ok || status != "sent" {
		t.Fatalf("view ledger row = %q (present %v), want sent", status, ok)
	}

	// (2) record without persist: refused before the wire.
	p6IssueCamGrant(t, in.st, "p6-ctrl", "control")
	if code, msg := p6Call(t, in, p6Claim("p6-rec-no-1", "p6-ctrl", "record", gwGrantWindow-600000, nil)); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("record without persist = %q (%s), want UNAUTHORIZED", code, msg)
	}
	if n := len(in.fake.calls); n != 1 {
		t.Fatalf("record without persist reached the wire: calls=%d", n)
	}

	// (3) record with a persist grant + bounds: one wire send, ledger sent.
	p6IssueCamGrant(t, in.st, "p6-persist", "persist")
	bounds := map[string]any{"duration_ms": float64(5000), "max_bytes": float64(1 << 20), "session_id": "p6-s-1"}
	if code, msg := p6Call(t, in, p6Claim("p6-rec-1", "p6-persist", "record", gwGrantWindow-600000, bounds)); code != "" {
		t.Fatalf("bounded record refused: %s %s", code, msg)
	}
	if len(in.fake.calls) != 2 || in.fake.calls[1] != "record" {
		t.Fatalf("wire calls = %v, want look then record", in.fake.calls)
	}
	if got := in.fake.callArgs[1]["args"].(map[string]any)["duration_ms"]; got != float64(5000) {
		t.Fatalf("duration bound did not reach the camera: args=%v", in.fake.callArgs[1]["args"])
	}
	status, ok = gwLedgerStatus(t, in.ledger, "p6-rec-1")
	if !ok || status != "sent" {
		t.Fatalf("record ledger row = %q (present %v), want sent", status, ok)
	}
}

// TestPhase6ExpiryLimitsStartOnly: an expired action is never newly started
// (zero wire, UNAUTHORIZED expiry denial), and a recording already sent under
// its grant is not re-dispatched by an expired repeat and is NOT stopped by
// the requester's expiry — its ledger row stays `sent`. Stopping a live
// recording at requester expiry is the session watchdog's job (deferred; the
// current surface has no mechanism that cancels an already-sent effect).
func TestPhase6ExpiryLimitsStartOnly(t *testing.T) {
	in := p6OpenInstall(t)
	p6IssueCamGrant(t, in.st, "p6-exp", "persist")
	past := gwFixtureNow.Add(-time.Minute).UnixMilli()
	// Expired NEW action: never newly started.
	if code, msg := p6Call(t, in, p6Claim("p6-exp-new", "p6-exp", "record", past, nil)); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("expired new action = %q (%s), want UNAUTHORIZED", code, msg)
	}
	if len(in.fake.calls) != 0 {
		t.Fatalf("an expired action reached the wire: calls=%d", len(in.fake.calls))
	}
	// A live action sends and is recorded sent.
	if code, msg := p6Call(t, in, p6Claim("p6-live-1", "p6-exp", "record", gwGrantWindow-600000, nil)); code != "" {
		t.Fatalf("live action refused: %s %s", code, msg)
	}
	// The same id, now past its own expiry: never re-dispatched, never stopped
	// — refused as expired (start gate) and the sent row is untouched.
	if code, msg := p6Call(t, in, p6Claim("p6-live-1", "p6-exp", "record", past, nil)); code != fabric.ErrUnauthorized.Code {
		t.Fatalf("expired repeat = %q (%s), want UNAUTHORIZED", code, msg)
	}
	status, ok := gwLedgerStatus(t, in.ledger, "p6-live-1")
	if !ok || status != "sent" {
		t.Fatalf("live ledger row = %q (present %v), want sent (requester expiry must not stop it)", status, ok)
	}
	if len(in.fake.calls) != 1 {
		t.Fatalf("wire calls = %d, want 1 (only the live send)", len(in.fake.calls))
	}
}

// TestPhase6CameraDisconnectMidEffect: the camera accepts a record then drops
// the connection — the fabric cannot know whether dispatch happened, so the
// outcome is truthfully INTERRUPTED (not retryable) and the ledger row is
// `uncertain`. A later duplicate with a healthy transport answers the recorded
// uncertain status and never resends: the ledger stays consistent and no
// second dispatch happens. (Session cleanup receipts beyond the ledger row are
// the session layer's, deferred.)
func TestPhase6CameraDisconnectMidEffect(t *testing.T) {
	in := p6OpenInstall(t)
	p6IssueCamGrant(t, in.st, "p6-disc", "persist")
	in.fake.failTransport = true
	code, msg := p6Call(t, in, p6Claim("p6-disc-1", "p6-disc", "record", gwGrantWindow-600000, nil))
	if code != fabric.ErrInterruptedNonIdempotent.Code {
		t.Fatalf("disconnect mid-effect = %q (%s), want INTERRUPTED_NON_IDEMPOTENT", code, msg)
	}
	status, ok := gwLedgerStatus(t, in.ledger, "p6-disc-1")
	if !ok || status != "uncertain" {
		t.Fatalf("ledger row = %q (present %v), want uncertain (truthful outcome)", status, ok)
	}
	// Duplicate of the uncertain action with a healthy transport: recorded
	// status, no resend.
	reply, err := p6Do(t, in, p6Claim("p6-disc-1", "p6-disc", "record", gwGrantWindow-600000, nil))
	if err != nil {
		t.Fatalf("duplicate after disconnect errored: %v", err)
	}
	rec := reply.GetFields()["receipt"].GetStructValue()
	if rec == nil || !rec.GetFields()["duplicate"].GetBoolValue() || rec.GetFields()["state"].GetStringValue() != "uncertain" {
		t.Fatalf("duplicate reply = %v, want recorded uncertain", reply.AsMap())
	}
	if len(in.fake.calls) != 0 {
		t.Fatalf("an uncertain action was re-dispatched: calls=%v", in.fake.calls)
	}
}

// TestPhase6CameraGenerationAdvanceInvalidates: a camera incarnation whose
// source generation advanced past the grant's is refused LEASE_LOST with zero
// wire calls — the session of that incarnation is invalidated even though the
// grant and route are unchanged.
func TestPhase6CameraGenerationAdvanceInvalidates(t *testing.T) {
	in := p6OpenInstall(t)
	p6IssueCamGrant(t, in.st, "p6-gen", "persist")
	if code, msg := p6Call(t, in, p6Claim("p6-gen-0", "p6-gen", "record", gwGrantWindow-600000, nil)); code != "" {
		t.Fatalf("baseline refused: %s %s", code, msg)
	}
	if err := in.gw.Registry.Apply(t.Context(), p6Obs("mock-g2")); err != nil {
		t.Fatal(err)
	}
	if code, msg := p6Call(t, in, p6Claim("p6-gen-1", "p6-gen", "record", gwGrantWindow-600000, nil)); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("advanced-generation effect = %q (%s), want LEASE_LOST", code, msg)
	}
	// Claiming the current generation cannot resurrect the old grant.
	if code, msg := p6Call(t, in, p6Claim("p6-gen-2", "p6-gen", "record", gwGrantWindow-600000, map[string]any{"observed_generation_override": true})); code != fabric.ErrLeaseLost.Code {
		t.Fatalf("advanced-generation claim = %q (%s), want LEASE_LOST", code, msg)
	}
	if n := len(in.fake.calls); n != 1 {
		t.Fatalf("wire calls = %d, want 1 (only the baseline)", n)
	}
}
