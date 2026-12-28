package fabric

// Coordinator credential issuance (wave-9; FNDW9-05 repair): the seam between
// the store authority rows (store/authority.go, schema rev 3) and an effect
// requester. A grant issued here is minted under the coordinator credential —
// the store keeps issuance journaled and refuses it on a local, journal-less
// store — and carries the frozen scoped semantics: operations from the effect
// request's method mapping (resolved by the caller at its own vocabulary
// boundary), object/entity + generation from the request target, expiry per
// policy, and an optional parent grant whose narrowing the store revalidates
// atomically at issuance (widening refused). Cancellation/withdrawal of the
// approval or task calls Issuer.Revoke, which durably bumps the revocation
// epoch that every later effect request sees.
//
// Minting is coordinator-only by construction, not by caller convention
// (FNDW9-05): there is no exported function that mints from a bare
// *store.Store handle. Issue and Revoke are methods on Issuer, and the only
// way to obtain an Issuer is (*Fabric).Issuer(), which yields a usable value
// only on a Fabric that is bound to a store AND a coordinator — the shape
// Open builds when Config.Store is set, and the shape fabricd builds through
// Attach (the coordinator's own surface). A worker-only Fabric (no store), a
// coordinator-less wrapper, or the zero Issuer refuses every mint/revoke with
// ErrNotCoordinator. Reads stay open on any journaled projection: a grant row
// is durable public evidence, not an authority the reader holds.

import (
	"errors"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// GrantIssuerCoordinator is the issuer credential recorded on every grant
// minted through this seam. The store's authority methods are reachable only
// on a journal-backed projection (store.ErrAuthorityLocal otherwise) and are
// not exposed to worker-side paths.
const GrantIssuerCoordinator = "coordinator-key"

// ErrNotCoordinator is the mint/revoke guard's refusal: an Issuer with no
// coordinator-bound store behind it cannot mint or revoke. It is what makes
// coordinator-only issuance a property of the surface, not of callers.
var ErrNotCoordinator = errors.New("fabric: grant issuance is coordinator-only; the caller does not hold a coordinator-bound issuer")

// EffectGrant is the caller-facing issue shape. Fields mirror
// store.Grant/halgw.ScopedGrant; the store validates the operation vocabulary,
// audience/object pins, lease-scope references, and parent narrowing.
type EffectGrant struct {
	GrantID       string
	Subject       string // principal the grant authorizes
	Audience      []string
	ParentGrantID string
	EntityID      string
	CapabilityID  string
	Generation    string
	Operations    []string
	SessionID     string
	ActionDigest  string
	Destinations  []string
	DataClasses   []string
	NotBeforeMS   int64
	ExpiresAtMS   int64
	LeaseID       string // lease-scoped grants pin term/epoch
	LeaseTerm     uint64
	LeaseEpoch    uint64
	ProofRef      string
}

// Issuer is the coordinator-only grant surface. Its only meaningful value is
// produced by (*Fabric).Issuer(); the zero value (and every other value with
// no coordinator-bound store behind it) refuses Issue and Revoke with
// ErrNotCoordinator. st is unexported, so a bare store handle can never be
// turned into an issuer by a caller that holds only the store.
type Issuer struct {
	st *store.Store
}

// Issue mints one durable scoped grant under the coordinator credential.
// Parent narrowing, operation vocabulary, audience/object pins and lease-scope
// references are validated inside the store's journaled transaction; widening
// or a conflicting grant id fails closed.
func (i Issuer) Issue(now time.Time, g EffectGrant) error {
	if err := i.authorized(); err != nil {
		return err
	}
	return i.st.IssueGrant(now, store.Grant{
		GrantID: g.GrantID, IssuerID: GrantIssuerCoordinator, Subject: g.Subject,
		Audience: g.Audience, ParentGrantID: g.ParentGrantID,
		EntityID: g.EntityID, CapabilityID: g.CapabilityID, Generation: g.Generation,
		Operations: g.Operations, SessionID: g.SessionID, ActionDigest: g.ActionDigest,
		Destinations: g.Destinations, DataClasses: g.DataClasses,
		NotBeforeMS: g.NotBeforeMS, ExpiresAtMS: g.ExpiresAtMS,
		LeaseID: g.LeaseID, LeaseTerm: g.LeaseTerm, LeaseEpoch: g.LeaseEpoch,
		ProofRef: g.ProofRef,
	})
}

// Revoke durably revokes grantID: the store bumps the revocation epoch (0→1
// first) inside one journaled transaction, so every later effect request that
// claims the grant is refused until it is re-issued under a new id/epoch.
// Double revocation is an error (store.ErrGrantRevoked).
func (i Issuer) Revoke(now time.Time, grantID, reason string) error {
	if err := i.authorized(); err != nil {
		return err
	}
	return i.st.RevokeGrant(now, grantID, reason)
}

// authorized is the guard checked at each mint/revoke: only an issuer backed
// by a coordinator-bound store may write grant rows. Everything else — the
// zero value, a worker-only wrapper, a caller that reached for the type
// without the coordinator — refuses closed.
func (i Issuer) authorized() error {
	if i.st == nil {
		return ErrNotCoordinator
	}
	return nil
}

// Issuer returns this Fabric's coordinator-only grant surface. The Issuer is
// usable exactly when the Fabric is coordinator-bound — it holds a store and
// a coordinator, the shapes Open (with Config.Store) and Attach build. A
// worker-only Fabric (no store) or a wrapper with no coordinator yields the
// zero Issuer, whose Issue/Revoke refuse with ErrNotCoordinator: holding the
// store handle is not enough to mint.
func (f *Fabric) Issuer() Issuer {
	if f == nil || f.st == nil || f.coord == nil {
		return Issuer{}
	}
	return Issuer{st: f.st}
}

// Grant resolves the durable grant row and its current revocation epoch — the
// read an effect requester uses to learn the grant identity before carrying it
// on the effect request, and the input of the halgw-compatible view builders
// (see the fabric-worker composition's scopedFromStoreGrant mapping). Reading
// is not minting: a grant row is journaled public evidence, so any journaled
// projection may resolve it (store.ResolveGrant is open by design); only
// Issue/Revoke require the coordinator issuer.
func Grant(st *store.Store, grantID string) (store.Grant, error) {
	if st == nil {
		return store.Grant{}, errors.New("fabric: grant read needs a journaled store")
	}
	return st.ResolveGrant(grantID)
}
