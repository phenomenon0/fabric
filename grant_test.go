package fabric_test

// Wave-9 packet B root-seam tests: coordinator-credential issuance
// (fabric.IssueGrant/RevokeGrant/Grant over a journal-backed store) persists
// and replays, revocation bumps the epoch every later read sees, and parent
// narrowing is enforced at issuance. The carrier test pins the effect-request
// field names the adapter's claim decoder reads.

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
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
	s := openGrantStore(t, l, filepath.Join(t.TempDir(), "orig.db"), true)
	if err := fabric.IssueGrant(s, grantNow, effectGrant("grant-live", "control")); err != nil {
		t.Fatalf("issue: %v", err)
	}
	g, err := fabric.Grant(s, "grant-live")
	if err != nil {
		t.Fatal(err)
	}
	if g.Revoked || g.RevocationEpoch != 0 || g.IssuerID != fabric.GrantIssuerCoordinator {
		t.Fatalf("issued grant = %+v", g)
	}
	if err := fabric.RevokeGrant(s, grantNow.Add(time.Minute), "grant-live", "cancelled"); err != nil {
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

// TestCoordinatorIssuanceEnforcesParentNarrowing: a delegated grant must stay
// within its parent's operations/lifetime — widening fails closed at issuance.
func TestCoordinatorIssuanceEnforcesParentNarrowing(t *testing.T) {
	l := transitionlog.NewMemory()
	grantTermRecord(t, l, 1)
	s := openGrantStore(t, l, filepath.Join(t.TempDir(), "orig.db"), true)
	parent := effectGrant("grant-parent", "control")
	if err := fabric.IssueGrant(s, grantNow, parent); err != nil {
		t.Fatal(err)
	}
	narrow := effectGrant("grant-child", "control")
	narrow.ParentGrantID = "grant-parent"
	if err := fabric.IssueGrant(s, grantNow.Add(time.Second), narrow); err != nil {
		t.Fatalf("narrow child refused: %v", err)
	}
	wide := effectGrant("grant-wide", "persist")
	wide.ParentGrantID = "grant-parent"
	if err := fabric.IssueGrant(s, grantNow.Add(2*time.Second), wide); err == nil {
		t.Fatal("a child grant that widens operations beyond its parent was accepted")
	} else if !errors.Is(err, store.ErrGrantInvalid) {
		t.Fatalf("widening refusal = %v, want ErrGrantInvalid", err)
	}
	// Revoked parents cannot delegate.
	if err := fabric.RevokeGrant(s, grantNow.Add(3*time.Second), "grant-parent", "stop"); err != nil {
		t.Fatal(err)
	}
	if err := fabric.IssueGrant(s, grantNow.Add(4*time.Second), narrow); err == nil {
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
	_ = context.Background() // ensure ctx import stays honest across edits
}
