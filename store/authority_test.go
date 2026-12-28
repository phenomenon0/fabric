package store

// Durable grant/lease authority tests (schema rev 3): issue/resolve/revoke
// lifecycle, parent narrowing, lease fencing (term/epoch/expiry/no revival),
// lease-scoped grants, journaled recovery (fresh-DB replay + checkpoint) and
// the rev-2 shape refusal.

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

var authNow = time.Unix(1800000000, 0)

func testGrant(over ...func(*Grant)) Grant {
	g := Grant{
		GrantID:      "grant-1",
		IssuerID:     "coordinator",
		Subject:      "principal-a",
		Audience:     []string{"send-boundary"},
		EntityID:     "display-1",
		CapabilityID: "display.render",
		Generation:   "gen-1",
		Operations:   []string{"render"},
		Destinations: []string{"display-1"},
		DataClasses:  []string{"display_content"},
		ExpiresAtMS:  authNow.Add(time.Hour).UnixMilli(),
	}
	for _, f := range over {
		f(&g)
	}
	return g
}

func mustIssueGrant(t *testing.T, s *Store, g Grant) {
	t.Helper()
	if err := s.IssueGrant(authNow, g); err != nil {
		t.Fatalf("issue grant %s: %v", g.GrantID, err)
	}
}

// --- local-store refusal (no journaled rows outside protected mode) ---

func TestAuthorityRefusedOnLocalStore(t *testing.T) {
	s := open(t)
	g := testGrant()
	if err := s.IssueGrant(authNow, g); !errors.Is(err, ErrAuthorityLocal) {
		t.Fatalf("IssueGrant on local store = %v, want ErrAuthorityLocal", err)
	}
	if err := s.RevokeGrant(authNow, "grant-1", "x"); !errors.Is(err, ErrAuthorityLocal) {
		t.Fatalf("RevokeGrant on local store = %v", err)
	}
	l := Lease{LeaseID: "lease-1", EntityID: "display-1", CapabilityID: "display.render",
		HolderPrincipalID: "principal-a", AuthorityTerm: 1, ResourceEpoch: 3, ExpiresAtMS: authNow.Add(time.Minute).UnixMilli()}
	if err := s.IssueLease(authNow, l); !errors.Is(err, ErrAuthorityLocal) {
		t.Fatalf("IssueLease on local store = %v", err)
	}
}

// --- grant lifecycle: issue/resolve/duplicate/revoke epoch ---

func TestGrantIssueResolveAndRevokeLifecycle(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	mustIssueGrant(t, s, testGrant())
	got, err := s.ResolveGrant("grant-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Subject != "principal-a" || got.IssuerID != "coordinator" ||
		got.EntityID != "display-1" || got.Generation != "gen-1" ||
		len(got.Operations) != 1 || got.Operations[0] != "render" ||
		got.Destinations[0] != "display-1" || got.DataClasses[0] != "display_content" ||
		got.Audience[0] != "send-boundary" || got.RevocationEpoch != 0 || got.Revoked {
		t.Fatalf("resolved grant = %+v", got)
	}
	if _, err := s.ResolveGrant("missing"); !errors.Is(err, ErrGrantNotFound) {
		t.Fatalf("resolve missing = %v", err)
	}
	// Duplicate issuance by id conflicts, even for identical content.
	if err := s.IssueGrant(authNow, testGrant()); !errors.Is(err, ErrGrantConflict) {
		t.Fatalf("duplicate grant id = %v, want ErrGrantConflict", err)
	}
	// Revocation bumps the epoch durably; the bump is visible to ResolveGrant.
	if err := s.RevokeGrant(authNow.Add(time.Second), "grant-1", "operator revoke"); err != nil {
		t.Fatal(err)
	}
	got, err = s.ResolveGrant("grant-1")
	if err != nil {
		t.Fatal(err)
	}
	if !got.Revoked || got.RevocationEpoch != 1 || got.RevocationReason != "operator revoke" {
		t.Fatalf("revoked grant = %+v, want epoch 1 revoked", got)
	}
	if err := s.RevokeGrant(authNow.Add(2*time.Second), "grant-1", "again"); !errors.Is(err, ErrGrantRevoked) {
		t.Fatalf("double revoke = %v, want ErrGrantRevoked", err)
	}
	if err := s.RevokeGrant(authNow, "missing", "x"); !errors.Is(err, ErrGrantNotFound) {
		t.Fatalf("revoke missing = %v", err)
	}
}

// --- parent narrowing ---

func TestGrantParentNarrowingValidation(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	parent := testGrant(func(g *Grant) {
		g.GrantID = "parent"
		g.Operations = []string{"render", "consume", "persist"}
		g.Destinations = []string{"display-1", "display-2"}
		g.DataClasses = []string{"display_content", "derived_result"}
	})
	mustIssueGrant(t, s, parent)
	child := testGrant(func(g *Grant) {
		g.GrantID = "child-ok"
		g.ParentGrantID = "parent"
		g.Operations = []string{"render"}
		g.Destinations = []string{"display-1"}
		g.DataClasses = []string{"display_content"}
		g.ExpiresAtMS = authNow.Add(30 * time.Minute).UnixMilli() // narrower lifetime
	})
	mustIssueGrant(t, s, child)
	resolved, err := s.ResolveGrant("child-ok")
	if err != nil {
		t.Fatal(err)
	}
	if resolved.ParentScope == nil || len(resolved.ParentScope.Operations) != 3 ||
		resolved.ParentScope.ExpiresAtMS != parent.ExpiresAtMS {
		t.Fatalf("child parent scope = %+v", resolved.ParentScope)
	}
	// Widening each dimension is refused.
	wideOps := testGrant(func(g *Grant) {
		g.GrantID = "child-wide-op"
		g.ParentGrantID = "parent"
		g.Operations = []string{"control"} // not in parent's set
	})
	if err := s.IssueGrant(authNow, wideOps); !errors.Is(err, ErrGrantInvalid) {
		t.Fatalf("widened ops = %v, want ErrGrantInvalid", err)
	}
	wideDest := testGrant(func(g *Grant) {
		g.GrantID = "child-wide-dest"
		g.ParentGrantID = "parent"
		g.Destinations = []string{"display-9"}
	})
	if err := s.IssueGrant(authNow, wideDest); !errors.Is(err, ErrGrantInvalid) {
		t.Fatalf("widened destination = %v", err)
	}
	longChild := testGrant(func(g *Grant) {
		g.GrantID = "child-outlives"
		g.ParentGrantID = "parent"
		g.ExpiresAtMS = authNow.Add(48 * time.Hour).UnixMilli()
	})
	if err := s.IssueGrant(authNow, longChild); !errors.Is(err, ErrGrantInvalid) {
		t.Fatalf("child outliving parent = %v", err)
	}
	// Different issuer or object is refused.
	otherIssuer := testGrant(func(g *Grant) {
		g.GrantID = "child-issuer"
		g.ParentGrantID = "parent"
		g.IssuerID = "someone-else"
	})
	if err := s.IssueGrant(authNow, otherIssuer); !errors.Is(err, ErrGrantInvalid) {
		t.Fatalf("different issuer = %v", err)
	}
	// Revoked parent refuses delegation.
	if err := s.RevokeGrant(authNow, "parent", "revoked"); err != nil {
		t.Fatal(err)
	}
	afterRevoke := testGrant(func(g *Grant) {
		g.GrantID = "child-after-revoke"
		g.ParentGrantID = "parent"
	})
	if err := s.IssueGrant(authNow, afterRevoke); !errors.Is(err, ErrGrantRevoked) {
		t.Fatalf("child under revoked parent = %v, want ErrGrantRevoked", err)
	}
}

// --- lease fencing: issue/renew/release/revoke/expiry, no revival ---

func testLease(grantIDs ...string) Lease {
	return Lease{
		LeaseID:           "lease-1",
		EntityID:          "display-1",
		CapabilityID:      "display.render",
		HolderPrincipalID: "principal-a",
		GrantIDs:          grantIDs,
		AuthorityTerm:     5,
		ResourceEpoch:     3,
		ExpiresAtMS:       authNow.Add(10 * time.Minute).UnixMilli(),
	}
}

func TestLeaseIssueRenewReleaseFencing(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	mustIssueGrant(t, s, testGrant())
	if err := s.IssueLease(authNow, testLease("grant-1")); err != nil {
		t.Fatal(err)
	}
	term, epoch, held, err := s.ResolveLease(authNow.Add(time.Minute), "lease-1")
	if err != nil || !held || term != 5 || epoch != 3 {
		t.Fatalf("resolve lease = term %d epoch %d held %v err %v", term, epoch, held, err)
	}
	// Duplicate lease id conflicts.
	if err := s.IssueLease(authNow, testLease("grant-1")); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("duplicate lease = %v, want ErrLeaseConflict", err)
	}
	// Missing/revoked grant references refused.
	if err := s.IssueLease(authNow, func() Lease {
		x := testLease("grant-1")
		x.LeaseID = "l-missing"
		x.GrantIDs = []string{"nope"}
		return x
	}()); !errors.Is(err, ErrLeaseInvalid) {
		t.Fatalf("lease on missing grant = %v", err)
	}
	// Renewal bumps the authority term (monotonic fence) and moves expiry.
	if err := s.RenewLease(authNow.Add(2*time.Minute), "lease-1", authNow.Add(20*time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	term, _, held, err = s.ResolveLease(authNow.Add(3*time.Minute), "lease-1")
	if err != nil || !held || term != 6 {
		t.Fatalf("after renew = term %d held %v err %v", term, held, err)
	}
	// Expiry is honored: beyond expires_at_ms the lease is not held.
	_, _, held, err = s.ResolveLease(authNow.Add(30*time.Minute), "lease-1")
	if err != nil || held {
		t.Fatalf("expired lease held=%v err=%v", held, err)
	}
	// Renewal of an expired lease is refused (no revival).
	if err := s.RenewLease(authNow.Add(30*time.Minute), "lease-1", authNow.Add(40*time.Minute).UnixMilli()); !errors.Is(err, ErrLeaseState) {
		t.Fatalf("renew expired = %v, want ErrLeaseState", err)
	}
	// Release makes it terminal; nothing can revive it.
	if err := s.ReleaseLease(authNow.Add(time.Minute), "lease-1"); err != nil {
		t.Fatal(err)
	}
	_, _, held, err = s.ResolveLease(authNow.Add(90*time.Second), "lease-1")
	if err != nil || held {
		t.Fatalf("released lease held=%v err=%v", held, err)
	}
	if err := s.RenewLease(authNow.Add(90*time.Second), "lease-1", authNow.Add(2*time.Hour).UnixMilli()); !errors.Is(err, ErrLeaseState) {
		t.Fatalf("renew released = %v, want ErrLeaseState", err)
	}
	if err := s.ReleaseLease(authNow, "lease-1"); !errors.Is(err, ErrLeaseState) {
		t.Fatalf("double release = %v", err)
	}
	// Revocation path on a separate lease.
	if err := s.IssueLease(authNow, func() Lease { x := testLease("grant-1"); x.LeaseID = "lease-revoke"; return x }()); err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeLease(authNow.Add(1*time.Minute), "lease-revoke", "fence"); err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeLease(authNow, "lease-revoke", "again"); !errors.Is(err, ErrLeaseState) {
		t.Fatalf("double revoke lease = %v", err)
	}
	if _, _, held, err := s.ResolveLease(authNow, "lease-revoke"); err != nil || held {
		t.Fatalf("revoked lease held=%v err=%v", held, err)
	}
}

// --- lease-scoped grants ---

func TestLeaseScopedGrantPinsFencedLease(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	mustIssueGrant(t, s, testGrant())
	if err := s.IssueLease(authNow, testLease("grant-1")); err != nil {
		t.Fatal(err)
	}
	scoped := testGrant(func(g *Grant) {
		g.GrantID = "grant-scoped"
		g.LeaseID = "lease-1"
		g.LeaseTerm = 5
		g.LeaseEpoch = 3
	})
	if err := s.IssueGrant(authNow, scoped); err != nil {
		t.Fatal(err)
	}
	got, err := s.ResolveGrant("grant-scoped")
	if err != nil || got.LeaseID != "lease-1" || got.LeaseTerm != 5 || got.LeaseEpoch != 3 {
		t.Fatalf("resolved lease-scoped grant = %+v err %v", got, err)
	}
	// Pinning a stale term/epoch is refused.
	stale := testGrant(func(g *Grant) {
		g.GrantID = "grant-stale-lease"
		g.LeaseID = "lease-1"
		g.LeaseTerm = 999
		g.LeaseEpoch = 999
	})
	if err := s.IssueGrant(authNow, stale); !errors.Is(err, ErrGrantInvalid) {
		t.Fatalf("stale lease pin = %v, want ErrGrantInvalid", err)
	}
}

// --- journaled recovery: full replay + checkpoint reconstruct grants/leases ---

func TestAuthoritySurvivesJournalAndCheckpointRecovery(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, path := openJournalAt(t, l, 1, true, nil)
	mustIssueGrant(t, s, testGrant(func(g *Grant) { g.GrantID = "g-live" }))
	if err := s.RevokeGrant(authNow.Add(time.Second), "g-live", "revoked"); err != nil {
		t.Fatal(err)
	}
	mustIssueGrant(t, s, testGrant(func(g *Grant) { g.GrantID = "g-lease" }))
	if err := s.IssueLease(authNow, func() Lease { x := testLease("g-lease"); x.LeaseID = "lease-a"; return x }()); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil { // host lost
		t.Fatal(err)
	}
	assertRecovered := func(t *testing.T, recovered *Store) {
		t.Helper()
		digest, err := recovered.StateDigest(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if digest != wantDigest {
			t.Fatalf("recovered authority state diverged: %s vs %s", digest, wantDigest)
		}
		// The revoked grant replays as revoked at epoch 1 — never resurrected.
		g, err := recovered.ResolveGrant("g-live")
		if err != nil || !g.Revoked || g.RevocationEpoch != 1 {
			t.Fatalf("revoked grant after recovery = %+v err %v", g, err)
		}
		// The live lease is held with its fenced term/epoch.
		term, epoch, held, err := recovered.ResolveLease(authNow.Add(5*time.Minute), "lease-a")
		if err != nil || !held || term != 5 || epoch != 3 {
			t.Fatalf("lease after recovery = term %d epoch %d held %v err %v", term, epoch, held, err)
		}
	}
	// Fresh-DB full replay.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	assertRecovered(t, full)
	// Checkpoint recovery onto a fresh host.
	e := newCkEngine(t, 0, nil)
	reopened, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Build(t.Context(), reopened, l); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "rec.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	assertRecovered(t, recovered)
}

// --- schema rev 3 shape: rev-2 projections refused; rev-3 opens clean ---

// rev2ShapeSQL is the canonical schema truncated before the rev-3 authority
// tables (grants/leases) — the rev-2 canonical shape, built in the test from
// the embedded schema without mutating the file.
func rev2ShapeSQL(t *testing.T) string {
	t.Helper()
	idx := strings.Index(schemaSQL, "-- \u00a75.2 authority (schema rev 3)")
	if idx <= 0 {
		t.Fatal("rev-3 marker not found in schema.sql")
	}
	return schemaSQL[:idx]
}

func TestSchemaRevision3OpensCleanAndRev2ShapeRefused(t *testing.T) {
	// A rev-3 protected projection (fresh genesis) opens and records rev 3.
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	if rev, err := s.SchemaRevision(); err != nil || rev != CurrentSchemaRevision {
		t.Fatalf("rev-3 open revision = %d %v, want %d", rev, err, CurrentSchemaRevision)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A rev-2 canonical-shape projection (no grants/leases tables) is refused
	// with the migration-required sentinel, consistent with FNDW4-01.
	path := filepath.Join(t.TempDir(), "rev2.db")
	db, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(rev2ShapeSQL(t)); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('contract_origin','current')`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision','2')`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	// The shape gate refuses before the stored schema hash is ever compared,
	// so a placeholder fingerprint of the right shape is sufficient.
	const placeholderFP = "0000000000000000000000000000000000000000000000000000000000000000"
	if _, err := db.Exec(`CREATE TABLE fabric_projection (singleton INTEGER PRIMARY KEY CHECK(singleton=1), applied_seq INTEGER NOT NULL, schema_hash TEXT NOT NULL, origin_hash TEXT NOT NULL, applied_hash TEXT NOT NULL)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	barrier, err := l.Read(t.Context(), 1, 1)
	if err != nil || len(barrier) != 1 {
		db.Close()
		t.Fatal("barrier read")
	}
	if _, err := db.Exec(`INSERT INTO fabric_projection VALUES(1,1,?,?,?)`, placeholderFP, barrier[0].Receipt.Digest, barrier[0].Receipt.Digest); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	got, err := OpenJournal(t.Context(), path, JournalConfig{Log: l, Term: 1})
	if got != nil {
		got.Close()
	}
	if !errors.Is(err, ErrSchemaMigrationRequired) {
		t.Fatalf("rev-2-shape protected open = %v, want ErrSchemaMigrationRequired", err)
	}
	if !strings.Contains(err.Error(), "joint schema-migration tool") {
		t.Fatalf("refusal message %q does not name the joint migration tool", err)
	}
	// The refusal appended nothing to the journal (the rev-3 genesis already
	// put the head at 2; it must stay there).
	if h, _ := l.Head(t.Context()); h.Sequence != 2 {
		t.Fatalf("refused rev-2 open advanced the journal to %d", h.Sequence)
	}
}
