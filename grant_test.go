package fabric_test

// Wave-9 packet B root-seam tests (FNDW9-05 repair): coordinator-credential
// issuance over a journal-backed store is reached through the coordinator-only
// surface — an Issuer obtained from a coordinator-bound Fabric (the shape
// fabricd builds via Attach), never from a bare store handle. Issuance
// persists and replays, revocation bumps the epoch every later read sees,
// parent narrowing is enforced at issuance, and a non-coordinator caller
// (zero Issuer, or a store without a coordinator behind it) cannot mint or
// revoke. The carrier test pins the effect-request field names the adapter's
// claim decoder reads.

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

var grantNow = time.Unix(1757000000, 0)

func grantTermRecord(t *testing.T, l transitionlog.Log, term uint64) {
	t.Helper()
	h, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(t.Context(), transitionlog.Record{Version: 1, CommandID: store.NewID(grantNow),
		Term: term, ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm}); err != nil {
		t.Fatal(err)
	}
}

func openGrantStore(t *testing.T, l transitionlog.Log, path string, imp bool) *store.Store {
	t.Helper()
	s, err := store.OpenJournal(t.Context(), path, store.JournalConfig{Log: l, Term: 1, Import: imp})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// coordinatorIssuer builds the coordinator path fabricd runs: a journal store,
// a coordinator over it, and the coordinator-bound Fabric (Attach). The
// coordinator is not started — issuance touches only the store's authority —
// but the Issuer is only obtainable from that bound surface. Reads use
// fabric.Grant against any journaled projection; mint/revoke need the Issuer.
func coordinatorIssuer(t *testing.T, l transitionlog.Log, path string, imp bool) (fabric.Issuer, *store.Store) {
	t.Helper()
	s := openGrantStore(t, l, path, imp)
	co := sched.New(sched.Config{Store: s, Bus: inproc.New(), Cell: "home",
		Now: func() time.Time { return grantNow }})
	f, err := fabric.Attach(t.Context(), fabric.Config{Cell: "home",
		Objects: filepath.Join(t.TempDir(), "objects")}, s, co, 1)
	if err != nil {
		t.Fatalf("attach coordinator surface: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f.Issuer(), s
}

func effectGrant(id, ops string) fabric.EffectGrant {
	subject := "principal-ops-1"
	return fabric.EffectGrant{
		GrantID: id, Subject: subject, Audience: []string{"enforcer-halgw"},
		EntityID: "ipad-b.hal", CapabilityID: "ipad-b.hal.control", Generation: "mock-g1",
		Operations: []string{ops}, Destinations: []string{"ipad-b.hal"},
		DataClasses: []string{"display_content"},
		NotBeforeMS: grantNow.UnixMilli() - 1,
		ExpiresAtMS: grantNow.Add(48 * time.Hour).UnixMilli(),
	}
}

// TestCoordinatorIssuancePersistsAndRevocationSurvivesReplay: a grant issued
// under the coordinator credential lands in the journal, a revocation bumps
// its epoch, and a fresh-disk full replay reconstructs the revoked grant at
// epoch 1 (never resurrected).
func TestCoordinatorIssuancePersistsAndRevocationSurvivesReplay(t *testing.T) {
	l := transitionlog.NewMemory()
	grantTermRecord(t, l, 1)
	iss, s := coordinatorIssuer(t, l, filepath.Join(t.TempDir(), "orig.db"), true)
	if err := iss.Issue(grantNow, effectGrant("grant-live", "control")); err != nil {
		t.Fatalf("issue: %v", err)
	}
	g, err := fabric.Grant(s, "grant-live")
	if err != nil {
		t.Fatal(err)
	}
	if g.Revoked || g.RevocationEpoch != 0 || g.IssuerID != fabric.GrantIssuerCoordinator {
		t.Fatalf("issued grant = %+v", g)
	}
	if err := iss.Revoke(grantNow.Add(time.Minute), "grant-live", "cancelled"); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := s.Close(); err != nil { // host lost
		t.Fatal(err)
	}

	full := openGrantStore(t, l, filepath.Join(t.TempDir(), "full.db"), false)
	got, err := fabric.Grant(full, "grant-live")
	if err != nil {
		t.Fatal(err)
	}
	if !got.Revoked || got.RevocationEpoch != 1 {
		t.Fatalf("grant after replay = revoked %v epoch %d, want revoked at epoch 1", got.Revoked, got.RevocationEpoch)
	}
}

// TestNonCoordinatorCallerCannotMint (FNDW9-05): issuance is coordinator-only
// by construction. A caller that holds only the store handle cannot mint or
// revoke: the zero Issuer refuses, and a Fabric attached over the store
// without a coordinator yields the zero Issuer too (the guard is the
// coordinator binding, not possession of the store). Nothing is journaled.
func TestNonCoordinatorCallerCannotMint(t *testing.T) {
	l := transitionlog.NewMemory()
	grantTermRecord(t, l, 1)
	s := openGrantStore(t, l, filepath.Join(t.TempDir(), "bare.db"), true)

	// Zero Issuer: no coordinator-bound store behind it.
	var bare fabric.Issuer
	if err := bare.Issue(grantNow, effectGrant("forged-1", "control")); !errors.Is(err, fabric.ErrNotCoordinator) {
		t.Fatalf("zero Issuer Issue = %v, want ErrNotCoordinator", err)
	}
	if err := bare.Revoke(grantNow, "forged-1", "forged"); !errors.Is(err, fabric.ErrNotCoordinator) {
		t.Fatalf("zero Issuer Revoke = %v, want ErrNotCoordinator", err)
	}

	// A Fabric that has the store but no coordinator is still not an issuer:
	// Attach's surface is only mint-capable when a coordinator is bound.
	noCoord, err := fabric.Attach(t.Context(), fabric.Config{Cell: "home",
		Objects: filepath.Join(t.TempDir(), "objects")}, s, nil, 0)
	if err != nil {
		t.Fatalf("attach without coordinator: %v", err)
	}
	t.Cleanup(func() { _ = noCoord.Close() })
	iss := noCoord.Issuer()
	if err := iss.Issue(grantNow, effectGrant("forged-2", "control")); !errors.Is(err, fabric.ErrNotCoordinator) {
		t.Fatalf("coordinator-less Issuer Issue = %v, want ErrNotCoordinator", err)
	}
	if err := iss.Revoke(grantNow, "forged-2", "forged"); !errors.Is(err, fabric.ErrNotCoordinator) {
		t.Fatalf("coordinator-less Issuer Revoke = %v, want ErrNotCoordinator", err)
	}

	// Nothing was minted or revoked: the forged ids are not durable rows.
	if _, err := s.ResolveGrant("forged-1"); !errors.Is(err, store.ErrGrantNotFound) {
		t.Fatalf("forged-1 resolved after refused mints: %v", err)
	}
	if _, err := s.ResolveGrant("forged-2"); !errors.Is(err, store.ErrGrantNotFound) {
		t.Fatalf("forged-2 resolved after refused mints: %v", err)
	}
}

// TestCoordinatorIssuanceEnforcesParentNarrowing: a delegated grant must stay
// within its parent's operations/lifetime — widening fails closed at issuance.
func TestCoordinatorIssuanceEnforcesParentNarrowing(t *testing.T) {
	l := transitionlog.NewMemory()
	grantTermRecord(t, l, 1)
	iss, _ := coordinatorIssuer(t, l, filepath.Join(t.TempDir(), "orig.db"), true)
	parent := effectGrant("grant-parent", "control")
	if err := iss.Issue(grantNow, parent); err != nil {
		t.Fatal(err)
	}
	narrow := effectGrant("grant-child", "control")
	narrow.ParentGrantID = "grant-parent"
	if err := iss.Issue(grantNow.Add(time.Second), narrow); err != nil {
		t.Fatalf("narrow child refused: %v", err)
	}
	wide := effectGrant("grant-wide", "persist")
	wide.ParentGrantID = "grant-parent"
	if err := iss.Issue(grantNow.Add(2*time.Second), wide); err == nil {
		t.Fatal("a child grant that widens operations beyond its parent was accepted")
	} else if !errors.Is(err, store.ErrGrantInvalid) {
		t.Fatalf("widening refusal = %v, want ErrGrantInvalid", err)
	}
	// Revoked parents cannot delegate.
	if err := iss.Revoke(grantNow.Add(3*time.Second), "grant-parent", "stop"); err != nil {
		t.Fatal(err)
	}
	if err := iss.Issue(grantNow.Add(4*time.Second), narrow); err == nil {
		t.Fatal("a child of a revoked parent was accepted")
	}
}

// TestEffectRequestCarrierCarriesTheClaimFields: the effect request builder
// emits every claim field the adapter's send boundary reads, with the values
// the requester supplied after issuance.
func TestEffectRequestCarrierCarriesTheClaimFields(t *testing.T) {
	r := fabric.EffectRequest{
		GrantID: "grant-live", PrincipalID: "principal-ops-1",
		EntityID: "ipad-b.hal", CapabilityID: "ipad-b.hal.control",
		ObservedGeneration: "mock-g1", ActionID: "action-1",
		RequestDigest: "sha256:aaaa", ExpiresAtMS: 42,
	}
	f := r.Fields()
	want := []string{
		fabric.EffectFieldGrantID, fabric.EffectFieldPrincipalID, fabric.EffectFieldEntityID,
		fabric.EffectFieldCapabilityID, fabric.EffectFieldObservedGeneration,
		fabric.EffectFieldActionID, fabric.EffectFieldRequestDigest, fabric.EffectFieldExpiresAtMS,
		fabric.EffectFieldDataClass, fabric.EffectFieldDestinationID, fabric.EffectFieldLeaseID,
		fabric.EffectFieldAuthorityTerm, fabric.EffectFieldResourceEpoch,
	}
	for _, k := range want {
		if _, ok := f[k]; !ok {
			t.Fatalf("effect request missing claim field %q", k)
		}
	}
	if f[fabric.EffectFieldGrantID] != "grant-live" || f[fabric.EffectFieldActionID] != "action-1" {
		t.Fatalf("effect request fields = %v", f)
	}
}
