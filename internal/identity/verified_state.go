package identity

import "bytes"

// VerifiedState is a versioned holder for one JSON value, mirroring agent
// shared-state ETag semantics (BLUEPRINT §13's "state is a value the handler
// mutates"): the holder stores {version fingerprint, state bytes}, and a patch
// is admitted only when its base fingerprint is the current version. A stale
// patch (computed against an older version) is refused with ErrBaseMismatch
// and leaves the state untouched.
//
// The state bytes are whatever the caller seeded; after the first successful
// Apply they are glyph-canon-json bytes, so the invariant
// Fingerprint() == ValueHash(state bytes) == byte digest of the state holds
// and any two nodes that have applied the same patch sequence hold
// byte-identical state.
type VerifiedState struct {
	fp    string
	state []byte
}

// NewVerifiedState seeds a verified state from raw JSON text. initial must be
// valid JSON; its value fingerprint becomes version 0.
func NewVerifiedState(initial []byte) (*VerifiedState, error) {
	fp, err := ValueHash(initial)
	if err != nil {
		return nil, err
	}
	return &VerifiedState{fp: fp, state: bytes.Clone(initial)}, nil
}

// Fingerprint returns the current version fingerprint: ValueHash of the state.
func (s *VerifiedState) Fingerprint() string { return s.fp }

// Bytes returns a copy of the current state bytes.
func (s *VerifiedState) Bytes() []byte { return bytes.Clone(s.state) }

// Apply admits a glyph JSON patch only when its base fingerprint is the
// current version (PatchWithBase). On success the state advances to the
// canonical bytes of the patched value and Fingerprint() advances with it. On
// failure — stale base (ErrBaseMismatch), missing base (ErrBaseMissing), or a
// patch that does not apply — the state is unchanged.
func (s *VerifiedState) Apply(patch []byte) error {
	out, err := PatchWithBase(string(s.state), patch)
	if err != nil {
		return err
	}
	fp, err := ValueHash(out)
	if err != nil {
		return err
	}
	s.state = out
	s.fp = fp
	return nil
}
