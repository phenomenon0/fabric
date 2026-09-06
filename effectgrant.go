package fabric

// Coordinator credential issuance (wave-9): the seam between the store
// authority rows (store/authority.go, schema rev 3) and an effect requester.
// A grant issued here is minted under the coordinator credential — the store
// keeps issuance journaled and refuses it on a local, journal-less store — and
// carries the frozen scoped semantics: operations from the effect request's
// method mapping (resolved by the caller at its own vocabulary boundary),
// object/entity + generation from the request target, expiry per policy, and
// an optional parent grant whose narrowing the store revalidates atomically at
// issuance (widening refused). Cancellation/withdrawal of the approval or task
// calls RevokeGrant, which durably bumps the revocation epoch that every later
// effect request sees.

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

// IssueGrant mints one durable scoped grant under the coordinator credential.
// Parent narrowing, operation vocabulary, audience/object pins and lease-scope
// references are validated inside the store's journaled transaction; widening
// or a conflicting grant id fails closed.
func IssueGrant(st *store.Store, now time.Time, g EffectGrant) error {
	if st == nil {
		return errors.New("fabric: grant issuance needs a coordinator store")
	}
	return st.IssueGrant(now, store.Grant{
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

// RevokeGrant durably revokes grantID: the store bumps the revocation epoch
// (0→1 first) inside one journaled transaction, so every later effect request
// that claims the grant is refused until it is re-issued under a new id/epoch.
// Double revocation is an error (store.ErrGrantRevoked).
func RevokeGrant(st *store.Store, now time.Time, grantID, reason string) error {
	if st == nil {
		return errors.New("fabric: grant revocation needs a coordinator store")
	}
	return st.RevokeGrant(now, grantID, reason)
}

// Grant resolves the durable grant row and its current revocation epoch — the
// read an effect requester uses to learn the grant identity before carrying it
// on the effect request, and the input of the halgw-compatible view builders
// (see the fabric-worker composition's scopedFromStoreGrant mapping).
func Grant(st *store.Store, grantID string) (store.Grant, error) {
	if st == nil {
		return store.Grant{}, errors.New("fabric: grant read needs a coordinator store")
	}
	return st.ResolveGrant(grantID)
}
