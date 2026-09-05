package halgw

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// nowFixture is the admission clock used across authority tests; it matches
// the freeze fixture pack's check clocks (grants.json now_ms = 1757000500000,
// grant windows 1757000000000..1757003600000).
var nowFixture = time.UnixMilli(1757000500000)

// memAuthority is an in-memory GrantAuthority double: recorded grants, current
// observed generations per entity, enforced revocation epochs, and fenced
// lease state. It is the deterministic stand-in for the coordinator-controlled
// authority (F10 mechanics stay open).
type memAuthority struct {
	grants    map[string]*ScopedGrant
	gens      map[string]string
	withdrawn map[string]bool
	revoked   map[string]uint64
	leases    map[string]memLease
}

type memLease struct {
	term, epoch uint64
	held        bool
}

func newMemAuthority() *memAuthority {
	return &memAuthority{
		grants:    map[string]*ScopedGrant{},
		gens:      map[string]string{},
		withdrawn: map[string]bool{},
		revoked:   map[string]uint64{},
		leases:    map[string]memLease{},
	}
}

func (m *memAuthority) Grant(_ context.Context, id string) (*ScopedGrant, error) {
	g, ok := m.grants[id]
	if !ok {
		return nil, fmt.Errorf("no recorded grant %q", id)
	}
	return g, nil
}

func (m *memAuthority) ObservedGeneration(_ context.Context, entity string) (string, bool, error) {
	if m.withdrawn[entity] {
		return "", false, nil
	}
	if g, ok := m.gens[entity]; ok {
		return g, true, nil
	}
	return "", true, nil
}

func (m *memAuthority) RevocationEpoch(_ context.Context, id string) (uint64, error) {
	return m.revoked[id], nil
}

func (m *memAuthority) Lease(_ context.Context, id string) (uint64, uint64, bool, error) {
	l, ok := m.leases[id]
	if !ok {
		return 0, 0, true, nil // an unmentioned lease is current (caller never claims one)
	}
	return l.term, l.epoch, l.held, nil
}

// fixtureGrant builds a coordinator-issued grant with fixture-shaped defaults
// bound to the mic-B object under mock-g1. The operation set and the method of
// the paired claim must line up with grantOpsFor (control verbs need
// "control", scene verbs need "render", record needs "persist").
func fixtureGrant(id, subject, ops string) *ScopedGrant {
	return &ScopedGrant{
		SchemaVersion:   "fabric.contracts/v0.1",
		GrantID:         id,
		IssuerID:        "coordinator-1",
		IssuerKind:      "coordinator-key",
		Subject:         subject,
		Audience:        []string{"enforcer-halgw"},
		EntityID:        "mic-B",
		CapabilityID:    "mic-B.stream",
		Generation:      "mock-g1",
		Operations:      strings.Fields(ops),
		NotBeforeMS:     1757000000000,
		ExpiresAtMS:     1757003600000,
		RevocationEpoch: 0,
	}
}

// fixtureClaim pairs with fixtureGrant: a control-op effect claim on mic-B
// under the same validity window, carrying the fixture identity proofs.
func fixtureClaim(grantID string) EffectClaim {
	return EffectClaim{
		PrincipalID:        "principal-ops-1",
		EntityID:           "mic-B",
		CapabilityID:       "mic-B.stream",
		ObservedGeneration: "mock-g1",
		Endpoint:           "ep://mic-B/capture",
		Method:             "media.play", // needs "control"
		ActionID:           "act-1",
		RequestDigest:      "sha256:" + strings.Repeat("a", 64),
		ExpiresAtMS:        1757003600000,
		GrantID:            grantID,
	}
}

// seed adds a grant plus the object's current generation.
func seed(m *memAuthority, g *ScopedGrant) *memAuthority {
	m.grants[g.GrantID] = g
	m.gens[g.EntityID] = g.Generation
	return m
}

// expectReason runs VerifyEffect and asserts the denial reason ("" = pass).
func expectReason(t *testing.T, m GrantAuthority, enforcer string, c EffectClaim, want string) {
	t.Helper()
	err := VerifyEffect(context.Background(), m, enforcer, c, nowFixture)
	if want == "" {
		if err != nil {
			t.Fatalf("claim refused: %v", err)
		}
		return
	}
	var d *Denial
	if !errors.As(err, &d) {
		t.Fatalf("err = %v, want denial %q", err, want)
	}
	if d.Reason != want {
		t.Fatalf("reason = %q, want %q (err=%v)", d.Reason, want, err)
	}
}

func TestVerifyEffectAcceptsACoveringGrant(t *testing.T) {
	m := seed(newMemAuthority(), fixtureGrant("grant-valid-1", "principal-ops-1", "control"))
	expectReason(t, m, "enforcer-halgw", fixtureClaim("grant-valid-1"), "")
}

// The freeze fixture pack's admission-check negatives (grants.json
// reason_code values) as direct VerifyEffect cases.
func TestVerifyEffectFixtureNegatives(t *testing.T) {
	base := func(grantID string) EffectClaim { return fixtureClaim(grantID) }

	// grant-invalid-audience-mismatch.
	t.Run("audience-mismatch", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-1", "principal-ops-1", "control"))
		m.grants["grant-neg-1"].Audience = []string{"enforcer-cam"}
		expectReason(t, m, "enforcer-halgw", base("grant-neg-1"), ReasonAudienceMismatch)
	})
	// grant-invalid-operation-not-granted: a consume grant cannot run a
	// control verb.
	t.Run("operation-not-granted", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-2", "principal-ops-1", "consume"))
		expectReason(t, m, "enforcer-halgw", base("grant-neg-2"), ReasonOperationNotGranted)
	})
	// grant-invalid-object-mismatch: a mic grant never authorizes the camera.
	t.Run("object-mismatch", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-3", "principal-ops-1", "control"))
		c := base("grant-neg-3")
		c.EntityID, c.CapabilityID = "node-x.cam", "node-x.camera"
		expectReason(t, m, "enforcer-halgw", c, ReasonObjectMismatch)
	})
	// grant-invalid-expired.
	t.Run("grant-expired", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-4", "principal-ops-1", "control"))
		m.grants["grant-neg-4"].ExpiresAtMS = 1757000000001
		expectReason(t, m, "enforcer-halgw", base("grant-neg-4"), ReasonGrantExpired)
	})
	// grant-invalid-revoked.
	t.Run("grant-revoked", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-5", "principal-ops-1", "control"))
		m.revoked["grant-neg-5"] = 1 // enforced epoch advanced past the grant's 0
		expectReason(t, m, "enforcer-halgw", base("grant-neg-5"), ReasonGrantRevoked)
	})
	// grant-invalid-destination-not-authorized: a TV grant covers the TV
	// branch, never the iPad branch (CT05).
	t.Run("destination-not-authorized", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-6", "principal-7b-1", "render"))
		g := m.grants["grant-neg-6"]
		g.EntityID, g.CapabilityID = "living-room-tv.panel", "tv.receive"
		g.Destinations = []string{"living-room-tv.panel"}
		g.DataClasses = []string{"display_content"}
		m.gens["living-room-tv.panel"] = "mock-g1"
		c := base("grant-neg-6")
		c.PrincipalID = "principal-7b-1"
		c.EntityID, c.CapabilityID = "living-room-tv.panel", "tv.receive"
		c.Method = "scene.present" // needs "render"
		c.DestinationID = "ipad.panel"
		expectReason(t, m, "enforcer-halgw", c, ReasonDestinationNotAuthorized)
	})
	// data-class separation follows CT05 even though it is not a separate
	// fixture negative.
	t.Run("data-class-not-authorized", func(t *testing.T) {
		m := seed(newMemAuthority(), fixtureGrant("grant-neg-7", "principal-ops-1", "control"))
		m.grants["grant-neg-7"].DataClasses = []string{"display_content"}
		c := base("grant-neg-7")
		c.DataClass = "raw_audio"
		expectReason(t, m, "enforcer-halgw", c, ReasonDataClassNotAuthorized)
	})
}

// G1 and object rotation: a grant pinned to a rotated/withdrawn generation is
// refused at the send boundary; the recheck passes only for the current one.
func TestVerifyEffectStaleGenerationAndWithdrawal(t *testing.T) {
	m := seed(newMemAuthority(), fixtureGrant("grant-stale-1", "principal-ops-1", "control"))
	m.gens["mic-B"] = "mock-g2" // object replaced; mock-g1 no longer observed
	expectReason(t, m, "enforcer-halgw", fixtureClaim("grant-stale-1"), ReasonStaleGeneration)

	// A claim naming the stale generation is refused too.
	c := fixtureClaim("grant-stale-1")
	c.ObservedGeneration = "mock-g1"
	expectReason(t, m, "enforcer-halgw", c, ReasonStaleGeneration)

	// Empty withdrawal removes availability atomically (CT02).
	m.withdrawn["mic-B"] = true
	expectReason(t, m, "enforcer-halgw", c, ReasonObjectWithdrawn)
}

func TestVerifyEffectEnforcesLeaseFencing(t *testing.T) {
	m := seed(newMemAuthority(), fixtureGrant("grant-lease-1", "principal-ops-1", "control"))
	m.leases["lease-7"] = memLease{term: 2, epoch: 1, held: true}

	c := fixtureClaim("grant-lease-1")
	c.LeaseID = "lease-7"
	c.AuthorityTerm, c.ResourceEpoch = 1, 1 // stale: the authority fences term 2
	expectReason(t, m, "enforcer-halgw", c, ReasonLeaseStale)

	c.AuthorityTerm, c.ResourceEpoch = 2, 1
	expectReason(t, m, "enforcer-halgw", c, "")

	m.leases["lease-7"] = memLease{held: false} // released: old tokens never regain access
	expectReason(t, m, "enforcer-halgw", c, ReasonLeaseNotHeld)
}

func TestVerifyEffectTimeRevocationDigestScope(t *testing.T) {
	// grant-not-yet-valid.
	m := seed(newMemAuthority(), fixtureGrant("grant-future-1", "principal-ops-1", "control"))
	m.grants["grant-future-1"].NotBeforeMS = 1757001000000
	expectReason(t, m, "enforcer-halgw", fixtureClaim("grant-future-1"), ReasonGrantNotYetValid)

	// grant-expired at the send instant.
	m2 := seed(newMemAuthority(), fixtureGrant("grant-late-1", "principal-ops-1", "control"))
	m2.grants["grant-late-1"].ExpiresAtMS = 1757000499999
	expectReason(t, m2, "enforcer-halgw", fixtureClaim("grant-late-1"), ReasonGrantExpired)

	// revoked flag on the grant record itself.
	m3 := seed(newMemAuthority(), fixtureGrant("grant-rev-1", "principal-ops-1", "control"))
	m3.grants["grant-rev-1"].Revoked = true
	expectReason(t, m3, "enforcer-halgw", fixtureClaim("grant-rev-1"), ReasonGrantRevoked)

	// digest-scope mismatch: the grant is bound to one specific action.
	m4 := seed(newMemAuthority(), fixtureGrant("grant-digest-1", "principal-ops-1", "control"))
	m4.grants["grant-digest-1"].ActionDigest = "sha256:" + strings.Repeat("b", 64)
	expectReason(t, m4, "enforcer-halgw", fixtureClaim("grant-digest-1"), ReasonDigestScopeMismatch)
}

func TestVerifyEffectSubjectParentWorkerMint(t *testing.T) {
	// subject-mismatch: the grant names principal-alice.
	m := seed(newMemAuthority(), fixtureGrant("grant-subject-1", "principal-alice", "control"))
	expectReason(t, m, "enforcer-halgw", fixtureClaim("grant-subject-1"), ReasonSubjectMismatch)

	// grant-invalid-worker-minted: worker credentials never mint grants.
	m2 := seed(newMemAuthority(), fixtureGrant("grant-worker-1", "principal-ops-1", "control"))
	m2.grants["grant-worker-1"].IssuerKind = "worker-key"
	expectReason(t, m2, "enforcer-halgw", fixtureClaim("grant-worker-1"), ReasonWorkerMinted)

	// grant-exceeds-parent-scope: the child widens operations beyond the parent.
	m3 := seed(newMemAuthority(), fixtureGrant("grant-child-1", "principal-ops-1", "control render"))
	m3.grants["grant-child-1"].ParentGrantID = "grant-parent-1"
	m3.grants["grant-child-1"].ParentScope = &ParentScope{
		Operations: []string{"control"}, ExpiresAtMS: 1757003600000,
	}
	expectReason(t, m3, "enforcer-halgw", fixtureClaim("grant-child-1"), ReasonExceedsParentScope)
}

func TestVerifyEffectIdentityAndExpiryGates(t *testing.T) {
	m := seed(newMemAuthority(), fixtureGrant("grant-1", "principal-ops-1", "control"))
	c := fixtureClaim("grant-1")

	c.RequestDigest = ""
	expectReason(t, m, "enforcer-halgw", c, ReasonMalformedDigest)

	c = fixtureClaim("grant-1")
	c.ActionID = ""
	expectReason(t, m, "enforcer-halgw", c, ReasonMissingIdentity)

	c = fixtureClaim("grant-1")
	c.ExpiresAtMS = 1757000000000 // == now: the send window has closed
	expectReason(t, m, "enforcer-halgw", c, ReasonActionExpired)

	c = fixtureClaim("grant-1")
	c.GrantID = ""
	expectReason(t, m, "enforcer-halgw", c, ReasonNoGrantClaimed)

	c = fixtureClaim("grant-1")
	c.RequestDigest = "not-a-digest"
	expectReason(t, m, "enforcer-halgw", c, ReasonMalformedDigest)

	c = fixtureClaim("grant-unknown-99")
	expectReason(t, m, "enforcer-halgw", c, ReasonUnknownGrant)

	// No authority installed: fail closed.
	expectReason(t, nil, "enforcer-halgw", fixtureClaim("grant-1"), ReasonAuthorityUnavailable)
}
