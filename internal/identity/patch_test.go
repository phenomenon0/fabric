package identity_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/internal/identity"
)

const baseState = `{"attempt":1,"status":"running","task":"t1"}`

// patchWire builds a glyph JSON patch (SPEC-CANON.md §7) that sets status and
// carries base as its base fingerprint; when base is "" the key is omitted.
func patchWire(t *testing.T, base, status string) []byte {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, `{"glyph_patch":1,"ops":[{"op":"=","path":["status"],"value":%q}]`, status)
	if base != "" {
		fmt.Fprintf(&b, `,"base":%q`, base)
	}
	b.WriteString("}")
	return []byte(b.String())
}

func TestPatchWithBaseApplies(t *testing.T) {
	baseFP, err := identity.ValueHash([]byte(baseState))
	if err != nil {
		t.Fatal(err)
	}
	out, err := identity.PatchWithBase(baseState, patchWire(t, baseFP, "done"))
	if err != nil {
		t.Fatal(err)
	}
	// Output is glyph-canon-json: keys sorted, compact, self-verifying.
	want := `{"attempt":1,"status":"done","task":"t1"}`
	if string(out) != want {
		t.Fatalf("patched state = %s, want %s", out, want)
	}
	// The fingerprint advances with the state: it is no longer the base's.
	fp, err := identity.ValueHash(out)
	if err != nil {
		t.Fatal(err)
	}
	if fp == baseFP {
		t.Fatalf("patched state must advance the fingerprint, still %s", fp)
	}
}

// TestPatchWithBaseRefusesStale is the optimistic-concurrency claim: a patch
// computed against an older version is refused with the typed error and the
// state is untouched (the mirror of ETag If-Match on agent shared state).
func TestPatchWithBaseRefusesStale(t *testing.T) {
	v1 := baseState
	v1FP, err := identity.ValueHash([]byte(v1))
	if err != nil {
		t.Fatal(err)
	}
	// Node A advances to v2.
	v2, err := identity.PatchWithBase(v1, patchWire(t, v1FP, "done"))
	if err != nil {
		t.Fatal(err)
	}
	// Node B, still on v1, tries to advance with the same patch. Refused.
	_, err = identity.PatchWithBase(string(v2), patchWire(t, v1FP, "done"))
	if !errors.Is(err, identity.ErrBaseMismatch) {
		t.Fatalf("stale patch: want ErrBaseMismatch, got %v", err)
	}
	// A patch whose base is a fingerprint of a different value entirely is
	// also refused, typed.
	fakeFP, err := identity.ValueHash([]byte(`{"task":"other"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, err = identity.PatchWithBase(string(v2), patchWire(t, fakeFP, "done"))
	if !errors.Is(err, identity.ErrBaseMismatch) {
		t.Fatalf("wrong base: want ErrBaseMismatch, got %v", err)
	}
}

func TestPatchWithBaseRequiresBase(t *testing.T) {
	// Glyph's ApplyPatch treats a missing base as opt-in ("not checked"); this
	// verified seam refuses an uncheckable patch instead.
	_, err := identity.PatchWithBase(baseState, patchWire(t, "", "done"))
	if !errors.Is(err, identity.ErrBaseMissing) {
		t.Fatalf("want ErrBaseMissing, got %v", err)
	}
}

func TestPatchWithBaseBadInputs(t *testing.T) {
	baseFP, err := identity.ValueHash([]byte(baseState))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := identity.PatchWithBase("not json", patchWire(t, baseFP, "done")); err == nil {
		t.Fatal("invalid base JSON must error")
	}
	if _, err := identity.PatchWithBase(baseState, []byte(`not a patch`)); err == nil {
		t.Fatal("invalid patch wire must error")
	}
	// A patch that parses but cannot apply must error without touching
	// anything: setting "x" under "status", which is a string, not an object.
	bad := []byte(fmt.Sprintf(`{"glyph_patch":1,"ops":[{"op":"=","path":["status","x"],"value":"v"}],"base":%q}`, baseFP))
	if _, err := identity.PatchWithBase(baseState, bad); err == nil {
		t.Fatal("a patch that cannot apply to the state must error")
	}
}

// TestPatchRoundTripAcrossNodes simulates the two-node flow: one node diffs
// and emits a patch against its state, the other applies it against the same
// logical state written by a different writer (byte-different JSON).
func TestPatchRoundTripAcrossNodes(t *testing.T) {
	// Node A's spelling of the shared state.
	nodeA := `{"status":"running","attempt":1,"task":"t1"}`
	// Node B restored the same value from a snapshot with different spelling.
	nodeB := `{"task": "t1", "attempt": 1, "status": "running"}`
	fpA, err := identity.ValueHash([]byte(nodeA))
	if err != nil {
		t.Fatal(err)
	}
	fpB, err := identity.ValueHash([]byte(nodeB))
	if err != nil {
		t.Fatal(err)
	}
	if fpA != fpB {
		t.Fatalf("nodes disagree on the shared state's fingerprint: %s vs %s", fpA, fpB)
	}
	// A's patch (based on fpA) applies cleanly to B's spelling.
	out, err := identity.PatchWithBase(nodeB, patchWire(t, fpA, "done"))
	if err != nil {
		t.Fatalf("cross-node patch refused: %v", err)
	}
	want := `{"attempt":1,"status":"done","task":"t1"}`
	if string(out) != want {
		t.Fatalf("cross-node patched state = %s, want %s", out, want)
	}
}
