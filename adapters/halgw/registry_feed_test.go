package halgw

// Registry-feed tests (wave 7): the adapter's effect sends resolve through the
// registry projection — stable identity + observed generation + capability
// set — while the raw /list probe stays only the transport observation source.
// Deterministic: registry.SliceSource rosters with observer-supplied clocks,
// fake gateway, fixed adapter clock.

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/registry"
)

// obs builds one registry observation for a render-door object: available caps
// (with the panel.render descriptor) when available is true, empty (withdraw)
// otherwise.
func obs(obj, gen, addr string, at int64, available bool) registry.Observation {
	caps := []registry.Capability{}
	if available {
		caps = []registry.Capability{registry.AvailableCap("panel.render", "display-output")}
	}
	return registry.Observation{
		Object:       registry.ObjectID(obj),
		Generation:   gen,
		Address:      addr,
		Capabilities: caps,
		ObservedAtMS: at,
	}
}

// regRequest is a registry-aware effect claim for obj at its endpoint under a
// generation, carrying a distinct action id (grant id = grant-<action>).
func regRequest(obj, ep, method, actionID, gen string) map[string]any {
	return mergeMaps(effectProofs(actionID), map[string]any{
		"endpoint": ep, "method": method,
		"principal_id":        "principal-ops-1",
		"entity_id":           obj,
		"capability_id":       "panel.render",
		"observed_generation": gen,
	})
}

// findEndpointInAdvert reports whether any advert instance carries the
// endpoint attribute.
func findEndpointInAdvert(t *testing.T, f *fabric.Fabric, ep string) bool {
	t.Helper()
	for _, c := range f.Advert().GetCaps() {
		if c.GetAttrs()["endpoint"] == ep {
			return true
		}
	}
	return false
}

func TestRegistryFeedEffectSucceedsWhenIdentityGenerationMatchGrant(t *testing.T) {
	obj, ep, gen := "obj-ipad-a-render", "hal://fleet/ipad-a/render", "boot-1"
	m := newMemAuthority()
	leaseRender(m, obj)                      // scene.present is lease-scoped; the lease must cover the registry object (FNDW8-03)
	seedGrant(m, "grant-reg-ok-1", "render") // entity ipad-b.panel by default — rebind below
	g := m.grants["grant-reg-ok-1"]
	g.EntityID = obj
	g.Generation = gen
	m.gens[obj] = gen

	src := registry.NewSliceSource(obs(obj, gen, ep, 100, true))
	s := newFake(t, pad("ipad-a", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{
		Authority:  m,
		EnforcerID: "enforcer-halgw",
		Roster:     src,
	})
	ctx := context.Background()
	if changed, err := a.syncRoster(ctx); err != nil || !changed {
		t.Fatalf("first registry sync changed=%v err=%v", changed, err)
	}

	// Identity and generation in the request match the grant and the registry:
	// the effect is verified against the registry-observed generation, and the
	// lease-scoped send carries its fenced lease claim.
	req := regRequest(obj, ep, "scene.present", "reg-ok-1", gen)
	req["lease_id"] = "lease-render-1"
	req["authority_term"] = 1
	req["resource_epoch"] = 7
	if _, err := call(t, a, CapCommand, req); err != nil {
		t.Fatalf("registry-verified effect refused: %v", err)
	}
	if len(s.calls) != 1 || s.calls[0] != "scene.present" {
		t.Fatalf("wire calls = %v, want exactly one scene.present", s.calls)
	}
	if e := a.ledger.Entries()["reg-ok-1"]; e.Status != StatusSent {
		t.Fatalf("ledger = %+v, want the registry-verified send recorded", e)
	}
}

func TestRegistryFeedStaleGenerationRefusedDespiteIdenticalAddress(t *testing.T) {
	obj, ep := "obj-ipad-a-render", "hal://fleet/ipad-a/render"
	src := registry.NewSliceSource(obs(obj, "boot-1", ep, 100, true))
	s := newFake(t, pad("ipad-a", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: permissiveAuthority{}, EnforcerID: "enforcer-halgw", Roster: src})
	ctx := context.Background()
	if _, err := a.syncRoster(ctx); err != nil {
		t.Fatalf("first sync: %v", err)
	}

	// Dispatch planned under boot-1 works once.
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-stale-1", "boot-1")); err != nil {
		t.Fatalf("initial dispatch refused: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want 1", s.calls)
	}

	// The camera process restarts; the registry re-observes the object at
	// boot-2 on the SAME address. The caller still holds its boot-1 plan.
	src.Set(obs(obj, "boot-2", ep, 200, true)) // byte-identical address
	if changed, err := a.syncRoster(ctx); err != nil || !changed {
		t.Fatalf("re-observation sync changed=%v err=%v", changed, err)
	}
	if v, ok := a.rowForAddress(ep); !ok || v.Generation != "boot-2" {
		t.Fatalf("row after re-observation = %+v ok=%v, want boot-2", v, ok)
	}

	_, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-stale-2", "boot-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrLeaseLost.Code {
		t.Fatalf("stale-generation dispatch err = %v, want LEASE_LOST", err)
	}
	if !strings.Contains(err.Error(), "generation advanced") {
		t.Fatalf("err = %v, want the registry stale-generation refusal named", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("a stale-generation dispatch reached the wire: %v (a returned address never proves the same object)", s.calls)
	}

	// A fresh plan under boot-2 succeeds.
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-stale-3", "boot-2")); err != nil {
		t.Fatalf("dispatch under the fresh generation refused: %v", err)
	}
	if len(s.calls) != 2 {
		t.Fatalf("wire calls = %v, want 2", s.calls)
	}
}

func TestRegistryFeedWithdrawalRefusesDespiteLiveProbeAndOffersNothing(t *testing.T) {
	objA, epA := "obj-ipad-a-render", "hal://fleet/ipad-a/render"
	objB, epB := "obj-ipad-b-render", "hal://fleet/ipad-b/render"
	src := registry.NewSliceSource(
		obs(objA, "boot-1", epA, 100, true),
		obs(objB, "boot-1", epB, 100, true),
	)
	s := newFake(t, pad("ipad-a", "render"), pad("ipad-b", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: permissiveAuthority{}, EnforcerID: "enforcer-halgw", Roster: src})
	ctx := context.Background()
	if _, err := a.syncRoster(ctx); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if err := a.provide(); err != nil {
		t.Fatalf("provide: %v", err)
	}
	if !findEndpointInAdvert(t, f, epA) || !findEndpointInAdvert(t, f, epB) {
		t.Fatal("both objects should be offered before the withdrawal")
	}

	// Both dispatch fine.
	if _, err := call(t, a, CapCommand, regRequest(objA, epA, "scene.present", "reg-wd-a1", "boot-1")); err != nil {
		t.Fatalf("A dispatch: %v", err)
	}
	if _, err := call(t, a, CapCommand, regRequest(objB, epB, "scene.present", "reg-wd-b1", "boot-1")); err != nil {
		t.Fatalf("B dispatch: %v", err)
	}
	if len(s.calls) != 2 {
		t.Fatalf("wire calls = %v, want 2", s.calls)
	}

	// The registry withdraws A (empty capability set at a newer observation)
	// while the raw probe still answers for A.
	src.Set(
		obs(objA, "boot-1", epA, 200, false), // withdrawal: empty caps
		obs(objB, "boot-1", epB, 100, true),
	)
	if changed, err := a.syncRoster(ctx); err != nil || !changed {
		t.Fatalf("withdrawal sync changed=%v err=%v", changed, err)
	}
	// The raw probe /list still reports A reachable.
	if !a.onRoster(epA) {
		t.Fatal("test lost its point: the raw probe dropped A; it must stay up")
	}

	// An effect send to A is refused with nothing on the wire.
	_, err := call(t, a, CapCommand, regRequest(objA, epA, "scene.present", "reg-wd-a2", "boot-1"))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrLeaseLost.Code {
		t.Fatalf("withdrawn-object dispatch err = %v, want LEASE_LOST", err)
	}
	if len(s.calls) != 2 {
		t.Fatalf("a withdrawn object reached the wire: %v (offer nothing, send nothing)", s.calls)
	}
	// B is untouched and still dispatches.
	if _, err := call(t, a, CapCommand, regRequest(objB, epB, "scene.present", "reg-wd-b2", "boot-1")); err != nil {
		t.Fatalf("B dispatch after A's withdrawal: %v", err)
	}

	// The advert offers nothing for A once republished, while B stays.
	if err := a.provide(); err != nil {
		t.Fatalf("republish: %v", err)
	}
	if findEndpointInAdvert(t, f, epA) {
		t.Fatal("the withdrawn object is still offered in the advert")
	}
	if !findEndpointInAdvert(t, f, epB) {
		t.Fatal("the still-available object disappeared from the advert")
	}
	// Offline identity semantics preserved: List keeps A with Available=false.
	var stillListed bool
	for _, v := range a.reg.List(ctx) {
		if string(v.Object) == objA {
			stillListed = true
			if v.Available {
				t.Fatalf("withdrawn A still reports available: %+v", v)
			}
		}
	}
	if !stillListed {
		t.Fatal("withdrawal dropped A's identity; offline objects keep their identity")
	}
}

func TestRegistryFeedRejoinAfterFreshObservationSucceeds(t *testing.T) {
	obj, ep := "obj-ipad-a-render", "hal://fleet/ipad-a/render"
	src := registry.NewSliceSource(obs(obj, "boot-1", ep, 100, true))
	s := newFake(t, pad("ipad-a", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{Authority: permissiveAuthority{}, EnforcerID: "enforcer-halgw", Roster: src})
	ctx := context.Background()
	if _, err := a.syncRoster(ctx); err != nil {
		t.Fatal(err)
	}

	// Withdraw, then rejoin with a fresh observation of a new generation.
	src.Set(obs(obj, "boot-1", ep, 200, false))
	if _, err := a.syncRoster(ctx); err != nil {
		t.Fatalf("withdraw sync: %v", err)
	}
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-rejoin-1", "boot-1")); err == nil {
		t.Fatal("withdrawn object dispatched")
	}
	if len(s.calls) != 0 {
		t.Fatalf("wire calls = %v, want 0 during withdrawal", s.calls)
	}

	src.Set(obs(obj, "boot-3", ep, 300, true)) // fresh observation, new generation
	if changed, err := a.syncRoster(ctx); err != nil || !changed {
		t.Fatalf("rejoin sync changed=%v err=%v", changed, err)
	}
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-rejoin-2", "boot-3")); err != nil {
		t.Fatalf("dispatch after rejoin refused: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want the single post-rejoin dispatch", s.calls)
	}
}

func TestRegistryFeedClockRegressionRefusedLoudly(t *testing.T) {
	obj, ep := "obj-ipad-a-render", "hal://fleet/ipad-a/render"
	src := registry.NewSliceSource(obs(obj, "boot-2", ep, 200, true))
	var buf strings.Builder
	s := newFake(t, pad("ipad-a", "render"))
	f := openFabric(t)
	a := register(t, f, s, Config{
		Authority:  permissiveAuthority{},
		EnforcerID: "enforcer-halgw",
		Roster:     src,
		Log:        slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	ctx := context.Background()
	if _, err := a.syncRoster(ctx); err != nil {
		t.Fatalf("first sync: %v", err)
	}

	// The registry feed regresses its clock and replays an older observation:
	// the projection refuses it, nothing is applied, and the refusal is loud.
	src.Set(obs(obj, "boot-1", ep, 100, true))
	if changed, err := a.syncRoster(ctx); err == nil {
		t.Fatalf("clock regression accepted (changed=%v); want ErrStaleObservation", changed)
	} else if !errors.Is(err, registry.ErrStaleObservation) {
		t.Fatalf("sync err = %v, want ErrStaleObservation", err)
	}
	if err := a.lastRosterError(); !errors.Is(err, registry.ErrStaleObservation) {
		t.Fatalf("lastRosterError = %v, want the regression kept readable", err)
	}
	if !strings.Contains(buf.String(), "registry sync refused") {
		t.Fatalf("the regression was not logged loudly; log = %q", buf.String())
	}

	// The projection kept its newer state: the object is still boot-2, and a
	// dispatch planned under boot-2 (the verified state) still works.
	if v, ok := a.rowForAddress(ep); !ok || v.Generation != "boot-2" {
		t.Fatalf("row after regression = %+v ok=%v, want the newer boot-2 state untouched", v, ok)
	}
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-clock-1", "boot-2")); err != nil {
		t.Fatalf("dispatch under the pre-regression verified state refused: %v", err)
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want 1", s.calls)
	}
	// A replay plan under the regressed boot-1 is still refused (the row did
	// not regress).
	if _, err := call(t, a, CapCommand, regRequest(obj, ep, "scene.present", "reg-clock-2", "boot-1")); err == nil {
		t.Fatal("a regressed-generation plan dispatched")
	}
	if len(s.calls) != 1 {
		t.Fatalf("wire calls = %v, want still 1", s.calls)
	}
}

// projAuth wraps any GrantAuthority and declares the registry projection it is
// backed by, for the FNDW7-02 single-projection seam.
type projAuth struct {
	GrantAuthority
	reg *registry.Store
}

func (p projAuth) RegistryStore() *registry.Store { return p.reg }

// FNDW7-02: an authority that declares a registry projection different from
// the adapter's is a loud configuration error at construction — never a
// spurious transient stale-generation refusal at send time.
func TestRegistryFeedMismatchedProjectionFailsLoudlyAtConstruction(t *testing.T) {
	f := openFabric(t)
	other := mustStore(t)
	shared0 := mustStore(t)
	src := registry.NewSliceSource(obs("obj-a", "boot-1", "hal://fleet/ipad-a/render", 100, true))
	m := newMemAuthority()

	_, err := newAdapter(f, Config{
		Authority:  projAuth{GrantAuthority: m, reg: other}, // declared projection differs
		EnforcerID: "enforcer-halgw",
		Roster:     src,
		Registry:   shared0, // another, different projection
		Log:        quiet(),
	})
	if err == nil || !strings.Contains(err.Error(), "one projection") {
		t.Fatalf("mismatched projection newAdapter err = %v, want the single-projection error", err)
	}
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrSchemaMismatch.Code {
		t.Fatalf("mismatch err = %v, want SCHEMA_MISMATCH (loud configuration error)", err)
	}

	// The same store on both sides constructs cleanly.
	shared := mustStore(t)
	a, err := newAdapter(f, Config{
		Authority:  projAuth{GrantAuthority: m, reg: shared},
		EnforcerID: "enforcer-halgw",
		Roster:     src,
		Registry:   shared,
		Log:        quiet(),
	})
	if err != nil {
		t.Fatalf("matching single projection refused: %v", err)
	}
	if a.reg != shared {
		t.Fatal("adapter did not adopt the shared projection")
	}
}

// mustStore opens a fresh in-memory registry store for tests that need a
// second projection.
func mustStore(t *testing.T) *registry.Store {
	t.Helper()
	st, err := registry.Open("")
	if err != nil {
		t.Fatalf("registry open: %v", err)
	}
	return st
}
