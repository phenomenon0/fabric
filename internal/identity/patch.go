package identity

import (
	"errors"
	"fmt"

	"github.com/Neumenon/glyph/go/glyph"
)

// ErrBaseMissing is returned by PatchWithBase when the patch wire carries no
// "base" fingerprint. Glyph's ApplyPatch treats absence as opt-in ("not
// checked"); this verified seam refuses instead — a patch that does not say
// which state it was computed against cannot be checked, and an uncheckable
// optimistic write is a blind write.
var ErrBaseMissing = errors.New("identity: patch carries no base fingerprint")

// ErrBaseMismatch is returned when the patch's base fingerprint does not match
// the fingerprint of the current state: the patch was computed against a
// different (usually older) version of the value. It mirrors agent shared-state
// ETag semantics — If-Match against the stored fingerprint.
var ErrBaseMismatch = errors.New("identity: patch base fingerprint mismatch")

// PatchWithBase applies a glyph JSON patch (SPEC-CANON.md §7 wire form) to the
// current state given as JSON text, but only when the patch's base fingerprint
// matches the current state's value fingerprint. It is the optimistic
// concurrency primitive: refuse stale, apply fresh.
//
// base is JSON text of the current state; patch is the wire form
// {"glyph_patch":1,"ops":[…],"base":"<64 hex>"}. The patch must carry a base
// (ErrBaseMissing otherwise) and that base must equal ValueHash(base)
// (ErrBaseMismatch otherwise). On success the resulting value is returned as
// glyph-canon-json bytes, so the output is self-verifying: ValueHash(out)
// equals its own byte digest, and the next patch's base can be computed from
// it directly.
func PatchWithBase(base string, patch []byte) ([]byte, error) {
	gv, err := glyph.FromJSONLoose([]byte(base))
	if err != nil {
		return nil, fmt.Errorf("identity: base state: %w", err)
	}
	p, err := glyph.ParsePatch(string(patch))
	if err != nil {
		return nil, fmt.Errorf("identity: patch: %w", err)
	}
	if p.BaseFingerprint == "" {
		return nil, ErrBaseMissing
	}
	// ApplyPatch verifies the base itself and refuses on mismatch with a
	// *glyph.FingerprintMismatch; translate to our typed error so fabric
	// callers branch on one errors.Is.
	out, err := glyph.ApplyPatch(gv, p)
	if err != nil {
		var mm *glyph.FingerprintMismatch
		if errors.As(err, &mm) {
			return nil, fmt.Errorf("%w: got %s want %s", ErrBaseMismatch, mm.Got, mm.Want)
		}
		return nil, fmt.Errorf("identity: apply: %w", err)
	}
	return glyph.CanonJSON(out)
}
