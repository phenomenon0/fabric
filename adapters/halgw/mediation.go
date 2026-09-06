package halgw

// The checked seam (G5): every effectful actuation path funnels through
// adapter.mediate before the wire, and every effect send is settled against
// the durable ledger after it. This file holds the mediation logic; the
// handler (halgw.go) calls it at exactly one point, so no unmediated effect
// path exists by construction.

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/phenomenon0/fabric"
	"google.golang.org/protobuf/types/known/structpb"
)

// claimFromFields reads the send-boundary claim fields off a request. All
// fields are optional at the struct level; VerifyEffect fails closed on
// whatever an effect needs and does not have. The caller-supplied `approval`
// object is deliberately NOT read here — it is never authority.
func claimFromFields(ep, method string, fields map[string]*structpb.Value) EffectClaim {
	number := func(name string) int64 {
		if v := fields[name]; v != nil {
			return int64(v.GetNumberValue())
		}
		return 0
	}
	stringOf := func(name string) string {
		if v := fields[name]; v != nil {
			return v.GetStringValue()
		}
		return ""
	}
	return EffectClaim{
		PrincipalID:        stringOf("principal_id"),
		EntityID:           stringOf("entity_id"),
		CapabilityID:       stringOf("capability_id"),
		ObservedGeneration: stringOf("observed_generation"),
		Endpoint:           ep,
		Method:             method,
		ActionID:           stringOf("action_id"),
		RequestDigest:      stringOf("request_digest"),
		ExpiresAtMS:        number("expires_at_ms"),
		GrantID:            stringOf("grant_id"),
		DataClass:          stringOf("data_class"),
		DestinationID:      stringOf("destination_id"),
		LeaseID:            stringOf("lease_id"),
		AuthorityTerm:      uint64(number("authority_term")),
		ResourceEpoch:      uint64(number("resource_epoch")),
	}
}

// denialError converts a verification denial into §4.2 vocabulary.
func denialError(d *Denial) *fabric.Error {
	return &fabric.Error{Code: d.Code, Message: "fabric/halgw: " + d.Message,
		Hint: "reason: " + d.Reason, Retryable: false}
}

// mediate is the G5 seam for one effectful send. It returns:
//   - ready=true: the caller may send; the durable intent is recorded.
//   - ready=false with a non-nil reply: the caller returns the recorded status
//     of a duplicate action without sending (no blind resend).
//   - an error: the send must not happen (fail closed).
//
// Order matters: proofs and authority first (an unverifiable effect never
// touches the ledger or the wire), then the surface guard (a quarantined
// surface is refused before any intent is written), then the durable ledger
// (intent persisted before dispatch).
func (a *adapter) mediate(ctx context.Context, lane, ep, method, kind string,
	fields map[string]*structpb.Value) (ready bool, reply map[string]any, err error) {
	now := a.now()
	if method == "lease.steal" {
		// G2/G5: this gateway never steals a lease (halgw.go doc; "halgw never
		// steals"). There is deliberately no mediated path that sends it; the
		// staleness predicate StaleForSteal exists for the legacy ensemble's
		// replacement, not as a wire verb here.
		return false, nil, &fabric.Error{Code: fabric.ErrUnauthorized.Code,
			Message: "fabric/halgw: lease.steal is never sent by this gateway",
			Hint:    "verified staleness is StaleForSteal's job at the ensemble boundary, not a wire steal"}
	}
	claim := claimFromFields(ep, method, fields)
	// Registry half of the seam: the object must still hold the generation the
	// dispatch was planned under (a returned address never proves the same
	// physical object), and the generation handed to the grant checks below is
	// the registry-observed one — never a caller-supplied value.
	regGen, err := a.registryVerifyClaim(ctx, claim)
	if err != nil {
		return false, nil, err
	}
	if regGen != "" {
		claim.ObservedGeneration = regGen
	}
	if err := VerifyEffect(ctx, a.auth, a.enforcer, claim, now); err != nil {
		var d *Denial
		if errors.As(err, &d) {
			return false, nil, denialError(d)
		}
		return false, nil, err
	}
	if SurfaceAffected(method, kind) {
		if ok, why := a.guard.Admit(ep, now); !ok {
			return false, nil, denialError(newDenial(ReasonSurfaceQuarantined,
				"%s %s refused: %s", ep, method, why))
		}
	}
	if a.ledger == nil {
		return false, nil, &fabric.Error{Code: fabric.ErrUnauthorized.Code,
			Message: "fabric/halgw: effect send needs a durable send ledger (Config.Ledger)",
			Hint:    "an effect may not leave this process unless its action identity/digest is durable first (CT28)"}
	}
	out, err := a.ledger.Begin(LedgerEntry{
		ActionID:      claim.ActionID,
		RequestDigest: claim.RequestDigest,
		Endpoint:      ep,
		Method:        method,
		PrincipalID:   claim.PrincipalID,
		GrantID:       claim.GrantID,
		ExpiresAtMS:   claim.ExpiresAtMS,
	}, now)
	if err != nil {
		var conflict *LedgerConflictError
		if errors.As(err, &conflict) {
			return false, nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: " + conflict.Error(),
				Hint:    "reason: " + ReasonChangedDigest, Retryable: false}
		}
		return false, nil, &fabric.Error{Code: fabric.ErrUnauthorized.Code,
			Message: "fabric/halgw: " + err.Error(),
			Hint:    "reason: " + ReasonLedgerUnavailable}
	}
	switch {
	case out.Duplicate:
		// Same action identity, same digest: return the recorded status. Never
		// a new send, whatever the recorded status is.
		return false, recordedReply(out.Entry), nil
	case out.Expired:
		return false, nil, denialError(newDenial(ReasonActionExpired,
			"action %s expired at %d; expired work is never newly sent", claim.ActionID, claim.ExpiresAtMS))
	default:
		return true, nil, nil
	}
}

// recordedReply is the answer to a duplicate same-ID request: the recorded
// status, returned without touching the wire.
func recordedReply(e LedgerEntry) map[string]any {
	return map[string]any{
		"endpoint":       e.Endpoint,
		"method":         e.Method,
		"action_id":      e.ActionID,
		"request_digest": e.RequestDigest,
		"receipt": map[string]any{
			"state":     e.Status,
			"duplicate": true,
		},
	}
}

// settleOutcome records the post-send status of a mediated effect. When the
// outcome is uncertain and the effect mutates a renderer surface, the endpoint
// is quarantined (G3): the next surface effect is refused until the window
// elapses and an independent observation reports stopped/released.
func (a *adapter) settleOutcome(actionID, status string, receipt any, ep, method, kind string) {
	if actionID == "" || a.ledger == nil {
		return
	}
	var raw json.RawMessage
	if receipt != nil {
		if b, err := json.Marshal(receipt); err == nil {
			raw = b
		}
	}
	if err := a.ledger.Settle(actionID, status, raw, a.now()); err != nil {
		a.log.Warn("fabric/halgw: send ledger settle failed", "action_id", actionID,
			"status", status, "err", err)
	}
	if status == StatusUncertain && SurfaceAffected(method, kind) {
		a.guard.Quarantine(ep, "uncertain dispatch outcome", a.now())
	}
}
