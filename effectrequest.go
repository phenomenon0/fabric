package fabric

// Effect-request carrier (wave-9): an effectful device request travelling on
// the fabric lane is an opaque struct payload whose fields the adapter's
// send-boundary claim decoder reads by name (halgw claimFromFields). These
// constants are the producer side of that contract — the names the adapter
// consumes must stay in sync with this list — and EffectRequest builds the
// map an agent/operator composes after a grant is issued, so grant identity,
// principal, entity and observed generation arrive at the adapter claim.
// Endpoint and method are set by the adapter from the lane, not by the caller.

// Effect claim field names the adapter reads off the request payload.
const (
	EffectFieldGrantID            = "grant_id"
	EffectFieldPrincipalID        = "principal_id"
	EffectFieldEntityID           = "entity_id"
	EffectFieldCapabilityID       = "capability_id"
	EffectFieldObservedGeneration = "observed_generation"
	EffectFieldActionID           = "action_id"
	EffectFieldRequestDigest      = "request_digest"
	EffectFieldExpiresAtMS        = "expires_at_ms"
	EffectFieldDataClass          = "data_class"
	EffectFieldDestinationID      = "destination_id"
	EffectFieldLeaseID            = "lease_id"
	EffectFieldAuthorityTerm      = "authority_term"
	EffectFieldResourceEpoch      = "resource_epoch"
)

// EffectRequest is one effectful device request whose fields become the
// adapter-facing claim. Fields are optional at this level; the adapter's
// verification fails closed on whatever an effect needs and does not have.
type EffectRequest struct {
	GrantID            string
	PrincipalID        string
	EntityID           string
	CapabilityID       string
	ObservedGeneration string
	ActionID           string
	RequestDigest      string
	ExpiresAtMS        int64
	DataClass          string
	DestinationID      string
	LeaseID            string
	AuthorityTerm      uint64
	ResourceEpoch      uint64
	// Extra carries method-specific fields (method, args, ...) alongside the
	// claim fields.
	Extra map[string]any
}

// Fields returns the structpb-ready claim map for this request.
func (r EffectRequest) Fields() map[string]any {
	out := make(map[string]any, 13+len(r.Extra))
	out[EffectFieldGrantID] = r.GrantID
	out[EffectFieldPrincipalID] = r.PrincipalID
	out[EffectFieldEntityID] = r.EntityID
	out[EffectFieldCapabilityID] = r.CapabilityID
	out[EffectFieldObservedGeneration] = r.ObservedGeneration
	out[EffectFieldActionID] = r.ActionID
	out[EffectFieldRequestDigest] = r.RequestDigest
	out[EffectFieldExpiresAtMS] = r.ExpiresAtMS
	out[EffectFieldDataClass] = r.DataClass
	out[EffectFieldDestinationID] = r.DestinationID
	out[EffectFieldLeaseID] = r.LeaseID
	out[EffectFieldAuthorityTerm] = r.AuthorityTerm
	out[EffectFieldResourceEpoch] = r.ResourceEpoch
	for k, v := range r.Extra {
		out[k] = v
	}
	return out
}
