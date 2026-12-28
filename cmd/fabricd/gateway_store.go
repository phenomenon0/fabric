// gateway_store.go is the store-backed grant authority of the F10 composition
// (cmd/fabricd/gateway.go): halgw.GrantAuthority over the protected store's
// journaled grant/lease records (store/authority.go — IssueGrant/RevokeGrant/
// ResolveGrant, IssueLease/RevokeLease/ReleaseLease/RenewLease/ResolveLease).
//
// The store columns carry the frozen ScopedGrant / ResourceLease semantics and
// "the shapes match the halgw.ScopedGrant consumer contract so a store-backed
// GrantAuthority can resolve them without re-mapping" (store/authority.go). The
// mapping below is therefore mostly field-for-field; the two divergences are
// deliberate and documented:
//
//   - the store row has no issuer-kind column — issuance is only reachable
//     through the store methods (the coordinator issuance surface; workers can
//     never reach them), so the mapping pins IssuerKind to "coordinator-key",
//     which is exactly what halgw.VerifyEffect accepts and what "worker keys
//     never mint" structurally guarantees. This is a STRUCTURAL ASSUMPTION,
//     not a stored fact (FNDW9-03): any future non-coordinator writer of
//     store.IssueGrant would silently present as coordinator-key. Required
//     store change: an issuer_kind column on grants (default coordinator-key,
//     validated at issuance) mapped through here, or issuance gated behind a
//     coordinator-only caller proof;
//   - the store row has no schema-version column; the mapping pins the frozen
//     fixture schema id.
//
// Generation and withdrawal come live from the shared registry projection
// (ProjectionBacked, so halgw.RequireSingleProjection applies — the adapter
// and the authority must gate on one store). Lease fencing is resolved
// through the store's own lease records (ResolveLease), so lease-scoped
// renderer verbs verify against real journaled leases instead of failing
// closed.

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/phenomenon0/fabric/adapters/halgw"
	"github.com/phenomenon0/fabric/registry"
	"github.com/phenomenon0/fabric/store"
)

// storeGrantSchema is the schema id the mapping pins; the store row has no
// version column.
const storeGrantSchema = "fabric.contracts/v0.1"

// StoreAuthority is halgw.GrantAuthority over one protected store. It is a
// read-side enforcer: grants and leases are written through the store's
// coordinator issuance surface (IssueGrant/IssueLease), this type only
// resolves them at the send boundary. The store must be journal-backed
// (store/authority.go refuses local stores); NewStoreAuthority enforces that.
type StoreAuthority struct {
	st  *store.Store
	reg *registry.Store
	now func() time.Time
}

// NewStoreAuthority opens the store-backed authority. st must be a
// journal-backed projection (authority records exist only as journaled rows)
// and reg is the registry projection its ObservedGeneration reads from (the
// same one the adapter gates on — RequireSingleProjection proves it).
func NewStoreAuthority(st *store.Store, reg *registry.Store, now func() time.Time) (*StoreAuthority, error) {
	if st == nil {
		return nil, errors.New("fabricd: store-backed authority requires the protected store handle")
	}
	d, err := st.Durability()
	if err != nil {
		return nil, err
	}
	if d.Mode != "journal" {
		return nil, errors.New("fabricd: store-backed authority requires a journal-backed protected store " +
			"(grant/lease records exist only as journaled rows; store/authority.go ErrAuthorityLocal)")
	}
	if reg == nil {
		return nil, errors.New("fabricd: store-backed authority requires the registry projection (generation source)")
	}
	if now == nil {
		now = time.Now
	}
	return &StoreAuthority{st: st, reg: reg, now: now}, nil
}

// RegistryStore implements halgw.ProjectionBacked: the registry projection
// this authority reads observed generations from.
func (a *StoreAuthority) RegistryStore() *registry.Store { return a.reg }

// Grant resolves the recorded grant for id, mapping the journaled row onto
// the halgw.ScopedGrant consumer contract. Unknown ids fail closed.
func (a *StoreAuthority) Grant(_ context.Context, grantID string) (*halgw.ScopedGrant, error) {
	g, err := a.st.ResolveGrant(grantID)
	if err != nil {
		if errors.Is(err, store.ErrGrantNotFound) {
			return nil, fmt.Errorf("no recorded grant %q", grantID)
		}
		return nil, err
	}
	out := &halgw.ScopedGrant{
		SchemaVersion:   storeGrantSchema,
		GrantID:         g.GrantID,
		IssuerID:        g.IssuerID,
		IssuerKind:      "coordinator-key", // structural assumption (FNDW9-03): no issuer_kind column yet; issuance is coordinator-surface-only today
		Subject:         g.Subject,
		Audience:        g.Audience,
		ParentGrantID:   g.ParentGrantID,
		EntityID:        g.EntityID,
		CapabilityID:    g.CapabilityID,
		Generation:      g.Generation,
		Operations:      g.Operations,
		SessionID:       g.SessionID,
		ActionDigest:    g.ActionDigest,
		Destinations:    g.Destinations,
		DataClasses:     g.DataClasses,
		NotBeforeMS:     g.NotBeforeMS,
		ExpiresAtMS:     g.ExpiresAtMS,
		RevocationEpoch: g.RevocationEpoch,
		Revoked:         g.Revoked,
		ProofRef:        g.ProofRef,
	}
	if g.ParentScope != nil {
		out.ParentScope = &halgw.ParentScope{
			Operations:   g.ParentScope.Operations,
			Destinations: g.ParentScope.Destinations,
			DataClasses:  g.ParentScope.DataClasses,
			ExpiresAtMS:  g.ParentScope.ExpiresAtMS,
		}
	}
	return out, nil
}

// ObservedGeneration reports the registry projection's current generation of
// the object: ok=false when the object is unknown or withdrawn (fail closed).
func (a *StoreAuthority) ObservedGeneration(ctx context.Context, entityID string) (string, bool, error) {
	v, err := a.reg.Object(ctx, registry.ObjectID(entityID))
	if err != nil {
		return "", false, nil
	}
	if !v.Available {
		return "", false, nil
	}
	return v.Generation, true, nil
}

// RevocationEpoch reports the durably recorded revocation epoch of a grant.
// After store.RevokeGrant the row's epoch is bumped, so a fresh resolution
// refuses; resolving the row again keeps epoch/revoked consistent. A grant
// that vanished between reads (impossible: revoke never deletes) fails closed.
func (a *StoreAuthority) RevocationEpoch(_ context.Context, grantID string) (uint64, error) {
	g, err := a.st.ResolveGrant(grantID)
	if err != nil {
		if errors.Is(err, store.ErrGrantNotFound) {
			return 0, fmt.Errorf("no recorded grant %q", grantID)
		}
		return 0, err
	}
	return g.RevocationEpoch, nil
}

// Lease reports the current fenced term/epoch of a lease and whether it is
// held at the authority clock, resolved from the store's own lease records —
// the real fence for lease-scoped renderer verbs.
func (a *StoreAuthority) Lease(_ context.Context, leaseID string) (term, epoch uint64, held bool, err error) {
	return a.st.ResolveLease(a.now(), leaseID)
}

// LeaseEntity implements halgw.LeaseBound (FNDW9-01): the object entity the
// lease record covers, so VerifyEffect's cross-object lease check runs against
// the real journaled leases instead of being skipped. The lease row's
// entity_id is authoritative — a live lease on object B can never satisfy a
// lease-scoped fence for object A.
func (a *StoreAuthority) LeaseEntity(_ context.Context, leaseID string) (string, error) {
	return a.st.ResolveLeaseEntity(leaseID)
}

var _ halgw.GrantAuthority = (*StoreAuthority)(nil)
var _ halgw.ProjectionBacked = (*StoreAuthority)(nil)
var _ halgw.LeaseBound = (*StoreAuthority)(nil)
