package halgw

// Send-boundary authority: scoped-grant verification for effectful gateway
// sends (grand-plan §5 Phase 5; docs/fixtures/phase1-freeze/grants.json as the
// executable semantics reference).
//
// The fabric gateway is the last layer that can refuse an effect before the
// wire: host/halgw (ipad-lab) already holds the transport lock and the device
// ledger, but it is read-only reference code here and its set_authorizer()
// seam is installed by this composition. Everything in this file is the Go
// half of that seam: before any command/admin POST /call leaves this process
// the adapter must prove, from a coordinator-controlled authority, that the
// requested grant covers audience, subject, operation, object, generation,
// time, revocation and lease fencing at send time. A caller-supplied
// `approval` object is never authority (scoped-grants-v1.md §2), and when the
// required authority cannot be verified the send fails closed (CT04).
//
// The issuer mechanics themselves (keys, revocation distribution, registry
// binding) remain OPEN F10; this file defines the enforcer-side contract that
// a coordinator-backed GrantAuthority satisfies. Tests drive fakes.

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/phenomenon0/fabric"
)

// GrantOperation tokens are the operation vocabulary of ScopedGrant.Operations
// (scoped-grants-v1.md §2/§5). Holding one operation never implies another:
// consume does not imply persist, render does not imply control.
var GrantOperation = []string{
	"query", "capture", "consume", "raw_export", "derived_export",
	"render", "relay", "layout", "contribute", "execute", "persist",
	"control", "stop",
}

func validOperation(op string) bool { return slices.Contains(GrantOperation, op) }

// ScopedGrant is the grant document the send boundary validates a claim
// against. Field names follow grants.json / contracts-v0.1.md §4; JSON tags
// exist so fixture documents can seed tests. A grant document is resolved from
// the GrantAuthority by id — never accepted from the request body.
type ScopedGrant struct {
	SchemaVersion   string   `json:"schema_version"`
	GrantID         string   `json:"grant_id"`
	IssuerID        string   `json:"issuer_id"`
	IssuerKind      string   `json:"issuer_credential_kind"` // coordinator-key issues; worker-key never mints
	Subject         string   `json:"subject_principal_id"`
	Audience        []string `json:"audience_enforcer_ids"`
	ParentGrantID   string   `json:"parent_grant_id,omitempty"`
	EntityID        string   `json:"entity_id"`
	CapabilityID    string   `json:"capability_id"`
	Generation      string   `json:"generation"`
	Operations      []string `json:"operations"`
	SessionID       string   `json:"session_id,omitempty"`
	ActionDigest    string   `json:"action_digest,omitempty"`
	Destinations    []string `json:"destination_entity_ids"`
	DataClasses     []string `json:"data_classes"`
	NotBeforeMS     int64    `json:"not_before_ms"`
	ExpiresAtMS     int64    `json:"expires_at_ms"`
	RevocationEpoch uint64   `json:"revocation_epoch"`
	Revoked         bool     `json:"revoked"`
	ProofRef        string   `json:"proof_ref"`
	// ParentScope summarizes the parent grant a delegation narrows; a child
	// may only narrow scope and lifetime (E2), never widen it.
	ParentScope *ParentScope `json:"parent_scope,omitempty"`

	// wildcard is a test-only escape: a grant marked wildcard stands in for a
	// coordinator that has already vetted every claim (transport/roster tests
	// that are not about authority). It is unexported and JSON-invisible, so
	// no fixture or outside-package authority can produce one; production
	// verification of a real grant never skips a check.
	wildcard bool
}

// ParentScope is the narrowing summary of the parent grant (grants.json
// `parent_scope`): operations, destinations and data classes plus the parent
// expiry. Child grants must stay within every listed bound.
type ParentScope struct {
	Operations   []string `json:"operations"`
	Destinations []string `json:"destination_entity_ids"`
	DataClasses  []string `json:"data_classes"`
	ExpiresAtMS  int64    `json:"expires_at_ms"`
}

// EffectClaim is what an effectful request asserts at the send boundary. Every
// field is taken from the request envelope by the adapter and verified against
// the resolved grant and the authority's current observation of the object.
// Fields that identify the action (ActionID / RequestDigest / ExpiresAtMS) are
// the durable identity the send ledger keys on (CT08); the object fields pin
// the grant to the concrete resource incarnation the caller means.
type EffectClaim struct {
	PrincipalID        string
	EntityID           string
	CapabilityID       string
	ObservedGeneration string
	Endpoint           string
	Method             string
	ActionID           string
	RequestDigest      string
	ExpiresAtMS        int64
	GrantID            string
	DataClass          string
	DestinationID      string
	LeaseID            string
	AuthorityTerm      uint64
	ResourceEpoch      uint64
}

// GrantAuthority is the coordinator-controlled view the send boundary
// consults. Implementations never trust caller-supplied documents: they
// resolve the recorded grant by id and report the current observed generation,
// revocation epoch and lease fencing the enforcer must enforce. The F10
// issuer/registry mechanics are out of scope here; a composition installs an
// implementation backed by the deployment's authority.
type GrantAuthority interface {
	// Grant resolves the recorded grant document for id. Unknown ids fail
	// closed (the caller-supplied document — if any — is never the grant).
	Grant(ctx context.Context, grantID string) (*ScopedGrant, error)
	// ObservedGeneration reports the currently observed generation of an
	// object entity, ok=false when the object has been withdrawn (stale
	// route/object; CT02/CT12).
	ObservedGeneration(ctx context.Context, entityID string) (generation string, ok bool, err error)
	// RevocationEpoch reports the current revocation epoch the enforcer must
	// enforce for the grant. A grant whose revocation_epoch is older is
	// revoked (CT20/CT21); equality means live.
	RevocationEpoch(ctx context.Context, grantID string) (uint64, error)
	// Lease reports the current fenced authority term / resource epoch of a
	// resource lease, held=false when the lease is not held (released,
	// expired, revoked or quarantined). A claimed lease whose term/epoch is
	// stale is refused under the dispatch lock (CT12).
	Lease(ctx context.Context, leaseID string) (term, epoch uint64, held bool, err error)
}

// Denial is a fail-closed verification refusal. Reason codes reuse the freeze
// fixture vocabulary (grants.json reason_code values) so fixtures and tests
// stay the executable semantics reference.
type Denial struct {
	Reason  string
	Message string
	Code    string
}

func (d *Denial) Error() string { return "fabric/halgw: " + d.Message }

// Denial reason codes (fixture vocabulary).
const (
	ReasonAuthorityUnavailable     = "authority-unavailable"
	ReasonNoGrantClaimed           = "no-grant-claimed"
	ReasonApprovalNotAuthority     = "approval-is-not-authority"
	ReasonUnknownGrant             = "unknown-grant"
	ReasonWorkerMinted             = "worker-minted-grant"
	ReasonAudienceMismatch         = "audience-mismatch"
	ReasonSubjectMismatch          = "subject-mismatch"
	ReasonOperationNotGranted      = "operation-not-granted"
	ReasonObjectMismatch           = "grant-object-mismatch"
	ReasonStaleGeneration          = "stale-generation"
	ReasonObjectWithdrawn          = "object-withdrawn"
	ReasonGrantNotYetValid         = "grant-not-yet-valid"
	ReasonGrantExpired             = "grant-expired"
	ReasonGrantRevoked             = "grant-revoked"
	ReasonExceedsParentScope       = "grant-exceeds-parent-scope"
	ReasonDestinationNotAuthorized = "destination-not-authorized"
	ReasonDataClassNotAuthorized   = "data-class-not-authorized"
	ReasonDigestScopeMismatch      = "digest-scope-mismatch"
	ReasonLeaseStale               = "lease-stale"
	ReasonLeaseNotHeld             = "lease-not-held"
	ReasonMalformedDigest          = "malformed-digest"
	ReasonMissingIdentity          = "missing-action-identity"
	ReasonActionExpired            = "action-expired"
	ReasonNeverSteals              = "lease-steal-never-mediated"
	ReasonNoLedger                 = "no-send-ledger"
	ReasonLedgerUnavailable        = "send-ledger-unavailable"
	ReasonSurfaceQuarantined       = "surface-quarantined"
	ReasonChangedDigest            = "changed-digest"
)

// newDenial maps a reason onto §4.2's vocabulary: authority/scope failures are
// UNAUTHORIZED, fence failures (generation, lease term/epoch, withdrawn
// object, quarantined surface) are LEASE_LOST, and malformed request identity
// is SCHEMA_MISMATCH.
func newDenial(reason, format string, args ...any) *Denial {
	code := fabric.ErrUnauthorized.Code
	switch reason {
	case ReasonStaleGeneration, ReasonObjectWithdrawn, ReasonLeaseStale, ReasonLeaseNotHeld,
		ReasonSurfaceQuarantined:
		code = fabric.ErrLeaseLost.Code
	case ReasonMalformedDigest, ReasonMissingIdentity:
		code = fabric.ErrSchemaMismatch.Code
	}
	return &Denial{Reason: reason, Code: code,
		Message: fmt.Sprintf(format, args...) + " (" + reason + ")"}
}

func unknownGrant(id string) *Denial {
	return newDenial(ReasonUnknownGrant, "no grant %q is recorded by the authority", id)
}

var digestRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ValidDigest reports whether requestDigest has the canonical digest shape the
// gateway accepts (sha256:<64 lowercase hex>).
func ValidDigest(digest string) bool { return digestRe.MatchString(digest) }

// grantOpsFor maps a reviewed wire method onto the ScopedGrant operation
// token(s) that authorize it at the send boundary. The table is deliberate
// data, not a name heuristic: an unreviewed verb never reaches this point
// (ContractOf refuses it first). Row granularity stops at the level the grant
// vocabulary supports — one capability type does not license a device-class
// sibling (CT05) — but exact per-mechanism op assignment (e.g. whether ptz is
// `control` or `capture` for a given firmware) is endpoint policy and lives in
// the composition's grant issuance.
func grantOpsFor(method string) []string {
	switch method {
	case "scene", "scene.prepare", "scene.present", "wallconfig", "asset.put":
		return []string{"render"}
	case "record":
		return []string{"persist"}
	case "lease.acquire", "lease.release", "lease.renew", "lease.steal":
		return []string{"control"}
	default:
		return []string{"control"}
	}
}

// EffectMethods lists every reviewed non-query verb: the actuation surface the
// checked seam must mediate (G5). Reads are excluded: device.query is
// read-only/idempotent and needs no grant.
func EffectMethods() []string {
	var out []string
	for m := range admin {
		out = append(out, m)
	}
	for m := range known {
		out = append(out, m)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// effectRequiresGrant reports whether a reviewed method needs a scoped grant at
// the send boundary. Streams and queries are not effect sends.
func effectRequiresGrant(method string) bool {
	switch {
	case method == "input.subscribe":
		return false
	case query[method]:
		return false
	case admin[method], known[method]:
		return true
	default:
		// An unreviewed verb never reaches mediation (ContractOf refuses it),
		// so refusing here is belt-and-braces only.
		return true
	}
}

// VerifyEffect is the send-boundary check (CT04/CT05/CT12). It fails closed on
// the first unverifiable property: identity and digest shape, claim of a
// grant, then audience, subject, operation, object, generation, time,
// revocation, delegation narrowing and lease fencing. A caller-supplied
// approval object never appears in this decision.
func VerifyEffect(ctx context.Context, auth GrantAuthority, enforcerID string, c EffectClaim, now time.Time) error {
	if c.ActionID == "" || c.ExpiresAtMS <= 0 {
		return newDenial(ReasonMissingIdentity,
			"effect %s requires action_id and expires_at_ms before it may be sent", c.Method)
	}
	if !ValidDigest(c.RequestDigest) {
		return newDenial(ReasonMalformedDigest,
			"effect %s has a malformed request_digest %q; expected sha256:<64 lowercase hex>", c.Method, c.RequestDigest)
	}
	if !now.Before(time.UnixMilli(c.ExpiresAtMS)) {
		return newDenial(ReasonActionExpired,
			"effect %s expired at %d; expired work is never newly sent", c.ActionID, c.ExpiresAtMS)
	}
	if c.GrantID == "" {
		// The approval object (if the caller supplied one) is deliberately not
		// consulted: it is never authority (scoped-grants-v1.md §2).
		return newDenial(ReasonNoGrantClaimed,
			"effect %s claims no grant; a caller-supplied approval object is not authority", c.ActionID)
	}
	if auth == nil {
		return newDenial(ReasonAuthorityUnavailable,
			"effect %s cannot be verified: no grant authority is installed", c.ActionID)
	}
	g, err := auth.Grant(ctx, c.GrantID)
	if err != nil {
		return newDenial(ReasonUnknownGrant, "effect %s: %v", c.ActionID, err)
	}
	if g == nil {
		return unknownGrant(c.GrantID)
	}
	if g.wildcard {
		// Test-only escape (see ScopedGrant.wildcard): the authority double has
		// already vetted the claim, so transport/roster tests stay about
		// transport. Proof-identity checks above (action identity, digest
		// shape, expiry, grant claimed) always run.
		return nil
	}
	if g.IssuerKind != "" && g.IssuerKind != "coordinator-key" {
		// Workers cannot mint grants (grand-plan §5 Phase 5; grants.json
		// grant-invalid-worker-minted). A grant issued under a worker
		// credential is refused wherever it is found.
		return newDenial(ReasonWorkerMinted,
			"grant %s was minted under %s; worker credentials never mint grants", g.GrantID, g.IssuerKind)
	}
	if enforcerID != "" && !slices.Contains(g.Audience, enforcerID) {
		return newDenial(ReasonAudienceMismatch,
			"grant %s does not name enforcer %q in its audience", g.GrantID, enforcerID)
	}
	if g.Subject != "" && g.Subject != c.PrincipalID {
		return newDenial(ReasonSubjectMismatch,
			"grant %s is issued to %q, not the claiming principal %q", g.GrantID, g.Subject, c.PrincipalID)
	}
	ops := grantOpsFor(c.Method)
	if len(ops) == 0 || !slices.ContainsFunc(g.Operations, func(o string) bool {
		return slices.Contains(ops, o)
	}) {
		return newDenial(ReasonOperationNotGranted,
			"grant %s (operations %v) does not authorize %s (needs %v)", g.GrantID, g.Operations, c.Method, ops)
	}
	if g.EntityID != "" && (g.EntityID != c.EntityID || g.CapabilityID != "" && g.CapabilityID != c.CapabilityID) {
		return newDenial(ReasonObjectMismatch,
			"grant %s is bound to %s/%s, not the claimed %s/%s", g.GrantID, g.EntityID, g.CapabilityID, c.EntityID, c.CapabilityID)
	}
	if g.ActionDigest != "" && g.ActionDigest != c.RequestDigest {
		return newDenial(ReasonDigestScopeMismatch,
			"grant %s is bound to action digest %s, not %s", g.GrantID, g.ActionDigest, c.RequestDigest)
	}
	gen, live, err := auth.ObservedGeneration(ctx, g.EntityID)
	if err != nil {
		return newDenial(ReasonObjectWithdrawn, "object %s generation unavailable: %v", g.EntityID, err)
	}
	if !live {
		return newDenial(ReasonObjectWithdrawn, "object %s has been withdrawn", g.EntityID)
	}
	if g.Generation != gen {
		return newDenial(ReasonStaleGeneration,
			"grant %s is pinned to generation %s but %s is now %s (G1: recheck the epoch before any reuse)",
			g.GrantID, g.Generation, g.EntityID, gen)
	}
	if c.ObservedGeneration != "" && c.ObservedGeneration != gen {
		return newDenial(ReasonStaleGeneration,
			"claim names stale generation %s; %s is now %s", c.ObservedGeneration, g.EntityID, gen)
	}
	if g.NotBeforeMS > 0 && now.Before(time.UnixMilli(g.NotBeforeMS)) {
		return newDenial(ReasonGrantNotYetValid,
			"grant %s is not valid before %d", g.GrantID, g.NotBeforeMS)
	}
	if g.ExpiresAtMS > 0 && !now.Before(time.UnixMilli(g.ExpiresAtMS)) {
		return newDenial(ReasonGrantExpired,
			"grant %s expired at %d", g.GrantID, g.ExpiresAtMS)
	}
	epoch, err := auth.RevocationEpoch(ctx, g.GrantID)
	if err != nil {
		return newDenial(ReasonGrantRevoked, "grant %s revocation state unavailable: %v", g.GrantID, err)
	}
	if g.Revoked || epoch > g.RevocationEpoch {
		return newDenial(ReasonGrantRevoked,
			"grant %s is revoked (enforced epoch %d > grant epoch %d)", g.GrantID, epoch, g.RevocationEpoch)
	}
	if c.DestinationID != "" && len(g.Destinations) > 0 && !slices.Contains(g.Destinations, c.DestinationID) {
		return newDenial(ReasonDestinationNotAuthorized,
			"grant %s does not authorize destination %s", g.GrantID, c.DestinationID)
	}
	if c.DataClass != "" && len(g.DataClasses) > 0 && !slices.Contains(g.DataClasses, c.DataClass) {
		return newDenial(ReasonDataClassNotAuthorized,
			"grant %s does not authorize data class %s", g.GrantID, c.DataClass)
	}
	if err := verifyParentNarrowing(ctx, auth, g); err != nil {
		return err
	}
	if c.LeaseID != "" {
		term, epoch, held, err := auth.Lease(ctx, c.LeaseID)
		if err != nil {
			return newDenial(ReasonLeaseNotHeld, "lease %s state unavailable: %v", c.LeaseID, err)
		}
		if !held {
			return newDenial(ReasonLeaseNotHeld, "lease %s is not held (released/expired/revoked)", c.LeaseID)
		}
		if term != c.AuthorityTerm || epoch != c.ResourceEpoch {
			return newDenial(ReasonLeaseStale,
				"lease %s is fenced at term %d/epoch %d, not the claimed %d/%d",
				c.LeaseID, term, epoch, c.AuthorityTerm, c.ResourceEpoch)
		}
	}
	return nil
}

// verifyParentNarrowing enforces the narrow-only delegation invariant (E2): a
// child grant may only narrow operations, destinations, data classes and
// lifetime relative to its recorded parent scope.
func verifyParentNarrowing(ctx context.Context, auth GrantAuthority, g *ScopedGrant) error {
	if g.ParentGrantID == "" || g.ParentScope == nil {
		return nil
	}
	ps := g.ParentScope
	if !containsAll(ps.Operations, g.Operations) {
		return newDenial(ReasonExceedsParentScope,
			"grant %s widens operations beyond parent %s", g.GrantID, g.ParentGrantID)
	}
	if !containsAll(ps.Destinations, g.Destinations) {
		return newDenial(ReasonExceedsParentScope,
			"grant %s widens destinations beyond parent %s", g.GrantID, g.ParentGrantID)
	}
	if !containsAll(ps.DataClasses, g.DataClasses) {
		return newDenial(ReasonExceedsParentScope,
			"grant %s widens data classes beyond parent %s", g.GrantID, g.ParentGrantID)
	}
	if ps.ExpiresAtMS > 0 && g.ExpiresAtMS > ps.ExpiresAtMS {
		return newDenial(ReasonExceedsParentScope,
			"grant %s outlives parent %s", g.GrantID, g.ParentGrantID)
	}
	return nil
}

// containsAll reports whether every want is present in have.
func containsAll(have, want []string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

// ---- test fixture helpers (in-package tests seed grants from grants.json) ----

// parseGrantDoc decodes one grants.json `doc` object into a ScopedGrant.
func parseGrantDoc(b []byte) (ScopedGrant, error) {
	var g ScopedGrant
	dec := json.NewDecoder(strings.NewReader(string(b)))
	if err := dec.Decode(&g); err != nil {
		return g, err
	}
	return g, nil
}
