package fabric

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Phase 0's deliverable is the frozen wire, and until this file existed the
// only thing any test read was the *generated* .pb.go. That left the .proto
// sources unguarded in three ways at once: a field could be renumbered or
// deleted (the coord_epoch of Invariant XV), a field could be added and
// committed without regenerating, and `buf lint` could go red — all with
// `go test ./...` fully green. §17 row 0's criterion is literally "buf lint +
// buf breaking green", so it is checked here, by the command that proves it,
// rather than asserted in prose.
//
// ponytail: shelling out to buf beats vendoring a proto compiler, and one test
// beats a CI file this repo has no remote to run. Move the same three commands
// into a workflow the day there is a remote.
const bufInstall = "go install github.com/bufbuild/buf/cmd/buf@v1.72.0 (BLUEPRINT §10 pins v1.72.0)"

func bufPath(t *testing.T) string {
	t.Helper()
	p, err := exec.LookPath("buf")
	if err != nil {
		// Deliberately fatal, not skipped: a skipped schema gate is an
		// unguarded schema, which is the thing this phase exists to prevent.
		t.Fatalf("buf not on PATH, so the wire is unguarded: %v\ninstall: %s", err, bufInstall)
	}
	return p
}

func runBuf(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.Command(bufPath(t), args...)
	cmd.Dir = "proto"
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("buf %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

func TestProtoLints(t *testing.T) {
	runBuf(t, "lint")
}

// buf breaking is Invariant IX. It catches what no fingerprint constant can
// explain: a renumbered or deleted field, or a renamed enum value, named, with
// its number.
//
// The baseline is a checked-in descriptor image rather than `--against
// .git#branch=main`: work here happens on main, so a git baseline is the
// working tree's own parent and an intentional break could never be committed
// green. An image makes the freeze an artifact — breaking it is a visible
// `make freeze` diff in the same commit, which is what "schema evolution is
// intentional" means.
func TestProtoIsNotBreakingAgainstFrozenImage(t *testing.T) {
	runBuf(t, "breaking", "--against", "frozen.binpb")
}

// The generated code must actually be the .proto's output. Without this, an
// edit to a .proto committed without `buf generate` leaves every other gate
// green — the fingerprint hashes the descriptor compiled into the .pb.go, so
// it cannot see the source at all. This is DeepData's api/contract drift test.
func TestGeneratedProtoIsUpToDate(t *testing.T) {
	out := t.TempDir()
	runBuf(t, "generate", "--output", out)

	got := filepath.Join(out, "fabric", "v0")
	entries, err := os.ReadDir(got)
	if err != nil {
		t.Fatalf("buf generate produced nothing at %s: %v", got, err)
	}
	if len(entries) == 0 {
		t.Fatal("buf generate produced no files")
	}
	for _, e := range entries {
		fresh, err := os.ReadFile(filepath.Join(got, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		committed, err := os.ReadFile(filepath.Join("proto", "fabric", "v0", e.Name()))
		if err != nil {
			t.Fatalf("%s is generated but not checked in: %v", e.Name(), err)
		}
		if string(fresh) != string(committed) {
			t.Errorf("proto/fabric/v0/%s is stale: regenerate with `make proto` "+
				"(%s) and commit the result in the same commit as the .proto edit", e.Name(), bufInstall)
		}
	}
}
