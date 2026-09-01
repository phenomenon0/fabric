package fabric

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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
// BLUEPRINT §10 pins both tools, and both are load-bearing rather than
// cosmetic: a different buf implements STANDARD lint and breaking-change
// detection differently, so an older one weakens this gate while still
// reporting green; and `buf generate` resolves protoc-gen-go from PATH, so a
// different plugin writes a different .pb.go preamble and the drift test below
// reports "stale, regenerate" for a file whose .proto never changed — advice
// that, followed, overwrites the committed code with the wrong generator's
// output. Version-check first so the failure names the real cause.
const (
	bufVersion         = "1.72.0"
	protocGenGoVersion = "v1.36.12"
	bufInstall         = "go install github.com/bufbuild/buf/cmd/buf@v" + bufVersion +
		" && go install google.golang.org/protobuf/cmd/protoc-gen-go@" + protocGenGoVersion + " (BLUEPRINT §10)"
)

// toolchain resolves buf once and verifies both pinned versions.
var toolchain = sync.OnceValues(func() (string, error) {
	buf, err := exec.LookPath("buf")
	if err != nil {
		return "", fmt.Errorf("buf not on PATH: %w", err)
	}
	for _, tool := range []struct{ path, want string }{
		{buf, bufVersion},
		{"protoc-gen-go", protocGenGoVersion},
	} {
		out, err := exec.Command(tool.path, "--version").CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("%s --version: %w", tool.path, err)
		}
		// buf prints "1.72.0"; protoc-gen-go prints "protoc-gen-go v1.36.12".
		if fields := strings.Fields(string(out)); len(fields) == 0 || fields[len(fields)-1] != tool.want {
			return "", fmt.Errorf("%s is %q, but the pinned version is %s",
				tool.path, strings.TrimSpace(string(out)), tool.want)
		}
	}
	return buf, nil
})

func bufPath(t *testing.T) string {
	t.Helper()
	p, err := toolchain()
	if err != nil {
		// Deliberately fatal, not skipped: a skipped schema gate is an
		// unguarded schema, which is the thing this phase exists to prevent.
		t.Fatalf("the wire is unguarded: %v\ninstall: %s", err, bufInstall)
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
	generated := map[string]bool{}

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
		generated[e.Name()] = true
	}

	// The loop above only walks what the generator produced, so a .pb.go whose
	// .proto is gone stays green forever: `buf breaking` catches the deletion
	// once, and stops catching it the moment `make freeze` records the
	// intentional break — which is the workflow §10 prescribes. The orphan keeps
	// compiling, keeps registering its file in protoregistry.GlobalFiles, and
	// keeps handing out a fingerprint for a type with no source.
	committed, err := os.ReadDir(filepath.Join("proto", "fabric", "v0"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range committed {
		if strings.HasSuffix(e.Name(), ".pb.go") && !generated[e.Name()] {
			t.Errorf("proto/fabric/v0/%s is generated code with no .proto left to generate it; delete it", e.Name())
		}
	}
}
