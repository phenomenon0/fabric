package halgw

// End-to-end send-boundary mediation tests: the checked seam (G5) driven
// through the real handler and the fake gateway. Every negative asserts zero
// wire calls — a refused effect must never reach POST /call — and every
// positive asserts the durable ledger recorded the send.

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
)

// seedGrant registers one current grant for ipad-b.panel/render under mock-g1
// for the standard principal, and returns it.
func seedGrant(m *memAuthority, id, ops string) *ScopedGrant {
	g := fixtureGrant(id, "principal-ops-1", ops)
	g.EntityID = "ipad-b.panel"
	g.CapabilityID = "panel.render"
	m.grants[id] = g
	m.gens[g.EntityID] = g.Generation
	return g
}

// leaseRender binds a fenced renderer lease on m, covering entity, for the
// scene-group claims (FNDW8-03: the lease must cover the granted object).
func leaseRender(m *memAuthority, entity string) {
	m.leases["lease-render-1"] = memLease{entity: entity, term: 1, epoch: 7, held: true}
}

// sceneFullClaim is fullClaim plus the mandatory fenced-lease claim: the
// scene/render/wallconfig/asset.put group is lease-scoped (FNDW6-02), so a
// scene.present effect must name a lease with term/epoch.
func sceneFullClaim(ep, method, actionID string) map[string]any {
	req := fullClaim(ep, method, actionID)
	req["lease_id"] = "lease-render-1"
	req["authority_term"] = 1
	req["resource_epoch"] = 7
	return req
}

// fullClaim is a request that satisfies the effect send gates: action proofs
// plus the object binding and principal the grant verification reads.
func fullClaim(ep, method, actionID string) map[string]any {
	return mergeMaps(effectProofs(actionID), map[string]any{
		"endpoint": ep, "method": method,
		"principal_id":        "principal-ops-1",
		"entity_id":           "ipad-b.panel",
		"capability_id":       "panel.render",
		"observed_generation": "mock-g1",
	})
}

// TestAnEffectWithoutAuthorityNeverReachesTheWire: no grant authority
// installed — the send boundary fails closed (fail-closed authority).
func TestEffectWithoutAuthorityFailsClosed(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "render"))
	// Config without Authority and without Ledger: newAdapter directly (no
	// register() test doubles).
	a, err := newAdapter(f, Config{URL: s.URL, Token: "tok", Log: quiet(),
		EnforcerID: "enforcer-halgw"})
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	if _, err := a.refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	_, err = call(t, a, CapCommand, fullClaim("hal://fleet/ipad-b/render", "scene.present", "no-auth-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrUnauthorized.Code {
		t.Fatalf("err = %v, want UNAUTHORIZED (no authority installed)", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("the wire saw %v without any authority", s.calls)
	}
}

func TestApprovalObjectIsNeverAuthority(t *testing.T) {
	m := newMemAuthority()
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})
	ep := "hal://fleet/ipad-b/render"

	// An approval object with no grant claim at all: refused, not forwarded
	// as proof.
	req := fullClaim(ep, "scene.present", "approval-only-1")
	delete(req, "grant_id")
	req["approval"] = map[string]any{"grant": "test", "approved": true}
	_, err := call(t, a, CapCommand, req)
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrUnauthorized.Code {
		t.Fatalf("approval-only err = %v, want UNAUTHORIZED", err)
	}
	if !strings.Contains(err.Error(), "not authority") {
		t.Fatalf("err = %v, want it to name that approval is not authority", err)
	}

	// An approval object plus an unknown grant id: still refused.
	req = fullClaim(ep, "scene.present", "approval-only-2")
	req["approval"] = map[string]any{"grant": "test"}
	_, err = call(t, a, CapCommand, req) // grant-approval-only-2 not recorded
	if !asFabric(err, &fe) || fe.Code != fabric.ErrUnauthorized.Code {
		t.Fatalf("unknown-grant err = %v, want UNAUTHORIZED", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("the wire saw %v; an approval object never authorizes a send", s.calls)
	}
}

func TestStrictGrantScopeRefusalsNeverReachTheWire(t *testing.T) {
	m := newMemAuthority()
	ep := "hal://fleet/ipad-b/render"
	halEP := "hal://fleet/ipad-b/hal"
	s := newFake(t, pad("ipad-b", "render"), pad("ipad-b", "hal"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	assertDenied := func(actionID, ep, method string, wantCode string, mutate func(map[string]any)) {
		t.Helper()
		req := fullClaim(ep, method, actionID)
		if mutate != nil {
			mutate(req)
		}
		_, err := call(t, a, CapCommand, req)
		var fe *fabric.Error
		if !asFabric(err, &fe) {
			t.Fatalf("%s: err = %v, want a fabric.Error", actionID, err)
		}
		if fe.Code != wantCode {
			t.Fatalf("%s: code = %s, want %s (msg %q)", actionID, fe.Code, wantCode, fe.Message)
		}
	}

	// operation-not-granted: the seeded grant covers render, media.play needs
	// control. grant-op-neg-1 must exist for action id op-neg-1.
	seedGrant(m, "grant-op-neg-1", "render")
	assertDenied("op-neg-1", halEP, "media.play", fabric.ErrUnauthorized.Code, nil)

	// object-mismatch: claim pins the camera, the grant covers the panel.
	seedGrant(m, "grant-obj-neg-1", "render")
	assertDenied("obj-neg-1", ep, "scene.present", fabric.ErrUnauthorized.Code,
		func(r map[string]any) {
			r["entity_id"] = "ipad-b.cam"
			r["capability_id"] = "camera.capture"
		})

	// subject-mismatch.
	seedGrant(m, "grant-sub-neg-1", "render")
	assertDenied("sub-neg-1", ep, "scene.present", fabric.ErrUnauthorized.Code,
		func(r map[string]any) { r["principal_id"] = "principal-mallory" })

	// grant-expired: grant window already closed at the send instant.
	seedGrant(m, "grant-expired-1", "render").ExpiresAtMS = 1757000499999
	assertDenied("expired-1", ep, "scene.present", fabric.ErrUnauthorized.Code, nil)

	// grant-revoked: enforced epoch advanced past the grant's epoch.
	seedGrant(m, "grant-revoked-1", "render")
	m.revoked["grant-revoked-1"] = 1
	assertDenied("revoked-1", ep, "scene.present", fabric.ErrUnauthorized.Code, nil)

	// stale-generation (G1): the object rotated to mock-g2; grant pinned g1.
	seedGrant(m, "grant-stale-1", "render")
	m.gens["ipad-b.panel"] = "mock-g2"
	assertDenied("stale-1", ep, "scene.present", fabric.ErrLeaseLost.Code, nil)

	// No wire call happened in any refusal.
	if len(s.calls) != 0 {
		t.Fatalf("the wire saw %v across refused sends", s.calls)
	}
}

func TestValidGrantEffectSendsAndLedgerRecordsIt(t *testing.T) {
	m := newMemAuthority()
	leaseRender(m, "ipad-b.panel")
	seedGrant(m, "grant-ok-1", "render")
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	out, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "ok-1"))
	if err != nil {
		t.Fatalf("valid effect refused: %v", err)
	}
	if len(s.calls) != 1 || s.calls[0] != "scene.present" {
		t.Fatalf("wire calls = %v, want exactly scene.present", s.calls)
	}
	if got := out.GetFields()["action_id"].GetStringValue(); got != "" {
		t.Logf("reply action_id = %q", got)
	}
	entries := a.ledger.Entries()
	e, ok := entries["ok-1"]
	if !ok {
		t.Fatalf("ledger has no row for ok-1: %v", entries)
	}
	if e.Status != StatusSent {
		t.Fatalf("ledger status = %q, want sent", e.Status)
	}
}

func TestDuplicateSameIdReturnsRecordedStatusWithoutResending(t *testing.T) {
	m := newMemAuthority()
	leaseRender(m, "ipad-b.panel")
	seedGrant(m, "grant-dup-1", "render")
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	if _, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "dup-1")); err != nil {
		t.Fatalf("first send: %v", err)
	}
	// Coordinator retry: same action id, same digest.
	out, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "dup-1"))
	if err != nil {
		t.Fatalf("duplicate send errored instead of returning the recorded status: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want 1: a duplicate same-ID request must never resend", s.calls)
	}
	receipt := out.GetFields()["receipt"].GetStructValue()
	if receipt == nil || receipt.GetFields()["duplicate"].GetBoolValue() != true {
		t.Fatalf("duplicate reply = %v, want receipt.duplicate=true", out.AsMap())
	}
	if got := receipt.GetFields()["state"].GetStringValue(); got != StatusSent {
		t.Fatalf("recorded status = %q, want sent", got)
	}
}

func TestChangedDigestConflicts(t *testing.T) {
	m := newMemAuthority()
	leaseRender(m, "ipad-b.panel")
	seedGrant(m, "grant-conflict-1", "render")
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	if _, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "conflict-1")); err != nil {
		t.Fatalf("first send: %v", err)
	}
	req := sceneFullClaim(ep, "scene.present", "conflict-1")
	req["request_digest"] = "sha256:" + strings.Repeat("b", 64)
	_, err := call(t, a, CapCommand, req)
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrSchemaMismatch.Code {
		t.Fatalf("changed-digest err = %v, want SCHEMA_MISMATCH conflict", err)
	}
	if !strings.Contains(err.Error(), "changed-digest") {
		t.Fatalf("err = %v, want the changed-digest reason named", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want 1: changed content must never dispatch", s.calls)
	}
}

func TestExpiredWorkIsNeverNewlySent(t *testing.T) {
	m := newMemAuthority()
	seedGrant(m, "grant-late-1", "render")
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	req := fullClaim(ep, "scene.present", "late-1")
	req["expires_at_ms"] = nowFixture.Add(-time.Minute).UnixMilli()
	_, err := call(t, a, CapCommand, req)
	var fe *fabric.Error
	if !asFabric(err, &fe) {
		t.Fatalf("err = %v, want a fabric.Error", err)
	}
	if !strings.Contains(err.Error(), "never newly sent") {
		t.Fatalf("err = %v, want the never-newly-sent rule named", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("wire calls = %v, want 0: expired work must not send", s.calls)
	}
	// Expired at admission: refused before any intent is recorded — there is
	// nothing to record, and the action can never become sendable later.
	if got := a.ledger.Entries()["late-1"]; got.ActionID != "" {
		t.Fatalf("an expired-at-admission action was recorded: %+v", got)
	}
}

func TestLeaseStealIsNeverSentByTheGateway(t *testing.T) {
	m := newMemAuthority()
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	_, err := call(t, a, CapAdmin, fullClaim(ep, "lease.steal", "steal-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrUnauthorized.Code {
		t.Fatalf("lease.steal err = %v, want UNAUTHORIZED", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("the wire saw lease.steal %v; this gateway never steals (G2/G5)", s.calls)
	}
}

func TestG3UncertainSurfaceDispatchQuarantinesUntilObservedStop(t *testing.T) {
	m := newMemAuthority()
	leaseRender(m, "ipad-b.panel")
	seedGrant(m, "grant-q-1", "render")
	seedGrant(m, "grant-q-2", "render")
	ep := "hal://fleet/ipad-b/render"
	s := newFake(t, pad("ipad-b", "render"))
	f := openFabric(t)

	clock := nowFixture
	// observed holds validated stop evidence per endpoint, keyed by time of
	// the observation (the hook's second result says whether a record exists).
	observed := map[string]bool{}
	a := register(t, f, s, Config{
		Authority:  m,
		EnforcerID: "enforcer-halgw",
		Now:        func() time.Time { return clock },
		ObservedStopped: func(e string) (StopEvidence, bool) {
			if !observed[e] {
				return StopEvidence{}, false
			}
			return StopEvidence{
				ObservedStopped: true,
				Provenance:      "cap://obs/1",
				Method:          "screen-capture-observer",
				ObservedAt:      clock, // observed at the current admission instant
			}, true
		},
	})

	// First scene.present dies in transport: dispatch may have happened, so
	// the outcome is uncertain and the surface is quarantined.
	a.cfg.HTTP = &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection reset after request write")
	})}
	_, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "q-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrInterruptedNonIdempotent.Code {
		t.Fatalf("uncertain send err = %v, want INTERRUPTED_NON_IDEMPOTENT", err)
	}
	if e := a.ledger.Entries()["q-1"]; e.Status != StatusUncertain {
		t.Fatalf("ledger = %+v, want the uncertain outcome recorded", e)
	}
	if quarantined, _ := a.guard.Quarantined(ep, clock); !quarantined {
		t.Fatal("the surface was not quarantined after an uncertain dispatch")
	}

	// FNDW6-06: while quarantined, a duplicate of the already-recorded action
	// is answered from the ledger (recorded uncertain status), not refused by
	// the surface guard — nothing new reaches the wire.
	a.cfg.HTTP = s.Client() // gateway reachable again
	out, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "q-1"))
	if err != nil {
		t.Fatalf("duplicate of a recorded action under quarantine errored: %v", err)
	}
	receipt := out.GetFields()["receipt"].GetStructValue()
	if receipt == nil || receipt.GetFields()["duplicate"].GetBoolValue() != true ||
		receipt.GetFields()["state"].GetStringValue() != StatusUncertain {
		t.Fatalf("quarantined duplicate reply = %v, want recorded uncertain status", out.AsMap())
	}
	if len(s.calls) != 0 {
		t.Fatalf("a quarantined duplicate reached the wire: %v", s.calls)
	}
	if _, has := a.ledger.Entries()["q-1"]; !has {
		t.Fatal("the duplicate lookup lost the recorded row")
	}

	// A second (new) surface effect is refused while quarantined — inside the
	// window even validated stop evidence does not admit — and the refusal
	// does NOT consume the action id.
	observed[ep] = true
	_, err = call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "q-2"))
	if !asFabric(err, &fe) || fe.Code != fabric.ErrLeaseLost.Code {
		t.Fatalf("quarantined new send err = %v, want LEASE_LOST (surface-quarantined)", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("the wire saw %v while the surface was quarantined", s.calls)
	}
	if _, has := a.ledger.Entries()["q-2"]; has {
		t.Fatal("a guard-refused new action consumed its action id; a later retry must still be a first send")
	}

	// Window elapses but the observation hook reports no record: still refused
	// (G3: renderer expiry / elapsed window alone never admits).
	clock = clock.Add(MinQuarantineWindow + time.Second)
	observed[ep] = false
	_, err = call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "q-2"))
	if !asFabric(err, &fe) || fe.Code != fabric.ErrLeaseLost.Code {
		t.Fatalf("window-elapsed send err = %v, want LEASE_LOST until observed stop", err)
	}

	// Validated stopped/released evidence after the window: admitted and sent.
	observed[ep] = true
	if _, err := call(t, a, CapCommand, sceneFullClaim(ep, "scene.present", "q-2")); err != nil {
		t.Fatalf("observed-stop admission refused: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want exactly the post-admission send", s.calls)
	}
	if e := a.ledger.Entries()["q-2"]; e.Status != StatusSent {
		t.Fatalf("ledger = %+v, want q-2 recorded sent", e)
	}
}

func TestG5EveryEffectVerbIsMediated(t *testing.T) {
	for _, m := range EffectMethods() {
		if query[m] {
			t.Errorf("%q is read-only yet listed as an effect verb", m)
		}
		if LaneOf(m) == CapQuery {
			t.Errorf("%q can ride the query lane; it is effectful and must be mediated", m)
		}
		if !effectRequiresGrant(m) {
			t.Errorf("%q is an effect verb that does not require a scoped grant", m)
		}
		affects, needs := MediationEntry(m)
		_ = affects
		if !needs {
			t.Errorf("MediationEntry(%q) reports no grant requirement", m)
		}
	}
	// The read lane is deliberately not an actuation surface.
	for m := range query {
		if !query[m] {
			continue
		}
		if effectRequiresGrant(m) {
			t.Errorf("read verb %q requires a grant; reads are not actuations", m)
		}
	}
	// The renderer surface list is a subset of the effect surface (G5).
	for m := range surfaceAffecting {
		if !effectRequiresGrant(m) {
			t.Errorf("surface verb %q is not a mediated effect", m)
		}
	}
}

func TestReadLaneNeedsNoGrantOrLedger(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	// No authority, no ledger: reads must still work (the checked seam only
	// governs effect lanes).
	a, err := newAdapter(f, Config{URL: s.URL, Token: "tok", Log: quiet(),
		EnforcerID: "enforcer-halgw"})
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	if _, err := a.refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if _, err := call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "time.now"}); err != nil {
		t.Fatalf("a read was refused by the effect gate: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want the one read", s.calls)
	}
}

// A camera record effect needs a `persist` grant: a control/consume grant can
// drive the camera but must never authorize recording (CT25; scoped-grants §5).
func TestRecordRequiresAPersistGrantAtTheSendBoundary(t *testing.T) {
	m := newMemAuthority()
	seedCam := func(id, ops string) {
		g := fixtureGrant(id, "principal-ops-1", ops)
		g.EntityID, g.CapabilityID = "ipad-b.cam", "camera.capture"
		m.grants[id] = g
		m.gens[g.EntityID] = g.Generation
	}
	seedCam("grant-rec-neg-1", "control")
	seedCam("grant-rec-ok-1", "persist")
	ep := "hal://fleet/ipad-b/cam"
	s := newFake(t, pad("ipad-b", "cam"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: m, EnforcerID: "enforcer-halgw"})

	claim := func(actionID string) map[string]any {
		return mergeMaps(effectProofs(actionID), map[string]any{
			"endpoint": ep, "method": "record",
			"principal_id":        "principal-ops-1",
			"entity_id":           "ipad-b.cam",
			"capability_id":       "camera.capture",
			"observed_generation": "mock-g1",
		})
	}
	_, err := call(t, a, CapCommand, claim("rec-neg-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrUnauthorized.Code {
		t.Fatalf("record under a control grant err = %v, want UNAUTHORIZED (operation-not-granted)", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("recording started under a non-persist grant: %v", s.calls)
	}

	if _, err := call(t, a, CapCommand, claim("rec-ok-1")); err != nil {
		t.Fatalf("record under a persist grant refused: %v", err)
	}
	if len(s.calls) != 1 || s.calls[0] != "record" {
		t.Fatalf("wire calls = %v, want exactly one record", s.calls)
	}
	if e := a.ledger.Entries()["rec-ok-1"]; e.Status != StatusSent {
		t.Fatalf("ledger = %+v, want the record send recorded as sent", e)
	}
}
