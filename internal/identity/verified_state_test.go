package identity_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/phenomenon0/fabric/internal/identity"
)

// TestVerifiedState is seam (c): the state-holder example that mirrors agent
// shared-state ETag semantics — {version fingerprint, state bytes}, patches
// admitted only against the current version, stale refused.
func TestVerifiedState(t *testing.T) {
	vs, err := identity.NewVerifiedState([]byte(baseState))
	if err != nil {
		t.Fatal(err)
	}
	initialFP := vs.Fingerprint()
	if fp, err := identity.ValueHash([]byte(baseState)); err != nil || fp != initialFP {
		t.Fatalf("seed fingerprint must be ValueHash of the seed state (fp %s, err %v)", fp, err)
	}
	if !bytes.Equal(vs.Bytes(), []byte(baseState)) {
		t.Fatalf("seed bytes must round-trip: %s", vs.Bytes())
	}

	// A patch computed against the current version advances the state.
	ok := patchWire(t, initialFP, "done")
	if err := vs.Apply(ok); err != nil {
		t.Fatalf("Apply(current): %v", err)
	}
	want := `{"attempt":1,"status":"done","task":"t1"}`
	if !bytes.Equal(vs.Bytes(), []byte(want)) {
		t.Fatalf("state after apply = %s, want canonical %s", vs.Bytes(), want)
	}
	if vs.Fingerprint() == initialFP {
		t.Fatal("fingerprint must advance after apply")
	}
	// Invariant: fingerprint of the holder == ValueHash of the bytes it holds
	// (the bytes are canonical, so this is also their raw sha256).
	if fp, err := identity.ValueHash(vs.Bytes()); err != nil || fp != vs.Fingerprint() {
		t.Fatalf("holder invariant broken: ValueHash(state)=%s Fingerprint()=%s (err %v)", fp, vs.Fingerprint(), err)
	}

	// Replaying the first patch (stale: its base is the seed version) is
	// refused with the typed error, and the state is untouched.
	if err := vs.Apply(ok); !errors.Is(err, identity.ErrBaseMismatch) {
		t.Fatalf("stale replay: want ErrBaseMismatch, got %v", err)
	}
	if !bytes.Equal(vs.Bytes(), []byte(want)) || vs.Fingerprint() == initialFP {
		t.Fatal("failed apply must not mutate the state")
	}

	// A fresh patch against the new version advances again.
	next := patchWire(t, vs.Fingerprint(), "failed")
	if err := vs.Apply(next); err != nil {
		t.Fatalf("Apply(next): %v", err)
	}
	if !bytes.Equal(vs.Bytes(), []byte(`{"attempt":1,"status":"failed","task":"t1"}`)) {
		t.Fatalf("state after second apply = %s", vs.Bytes())
	}
}

func TestVerifiedStateBadSeed(t *testing.T) {
	if _, err := identity.NewVerifiedState([]byte(`not json`)); err == nil {
		t.Fatal("a non-JSON seed must refuse to create a verified state")
	}
}

func TestVerifiedStateNoBasePatch(t *testing.T) {
	vs, err := identity.NewVerifiedState([]byte(baseState))
	if err != nil {
		t.Fatal(err)
	}
	if err := vs.Apply(patchWire(t, "", "done")); !errors.Is(err, identity.ErrBaseMissing) {
		t.Fatalf("an unverifiable patch must be refused: %v", err)
	}
	if got := string(vs.Bytes()); got != baseState {
		t.Fatalf("state mutated by refused patch: %s", got)
	}
}
