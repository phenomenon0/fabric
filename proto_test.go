package fabric

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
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
// BLUEPRINT §10 pins buf v1.72.0 and protoc-gen-go v1.36.12. The pin is not
// enforced by a version check here: the drift test below already fails when a
// different generator is on PATH, and a hard version gate would turn the day
// buf 1.73 ships — or a teammate's box running 1.71 — into a red suite for a
// repo where nothing is wrong, with "downgrade your tools" as the advertised
// fix. The versions are printed on the failure that can actually be caused by
// them instead.
const (
	bufVersion         = "1.72.0"
	protocGenGoVersion = "v1.36.12"
	bufInstall         = "go install github.com/bufbuild/buf/cmd/buf@v" + bufVersion +
		" && go install google.golang.org/protobuf/cmd/protoc-gen-go@" + protocGenGoVersion + " (BLUEPRINT §10)"
)

// toolVersions reports what buf and protoc-gen-go actually are, for the one
// failure they can cause: `buf generate` resolves protoc-gen-go from PATH, so a
// different plugin writes a different .pb.go and the drift test reports "stale,
// regenerate" for a file whose .proto never changed — advice that, followed,
// overwrites the committed code with the wrong generator's output.
func toolVersions() string {
	var b strings.Builder
	for _, tool := range []string{"buf", "protoc-gen-go"} {
		out, err := exec.Command(tool, "--version").CombinedOutput()
		if err != nil {
			fmt.Fprintf(&b, "%s: %v; ", tool, err)
			continue
		}
		fmt.Fprintf(&b, "%s %s; ", tool, strings.TrimSpace(string(out)))
	}
	return strings.TrimSuffix(b.String(), "; ")
}

func bufPath(t *testing.T) string {
	t.Helper()
	p, err := exec.LookPath("buf")
	if err != nil {
		// Deliberately fatal, not skipped: a skipped schema gate is an
		// unguarded schema, which is the thing this phase exists to prevent.
		t.Fatalf("the wire is unguarded: buf not on PATH: %v\ninstall: %s", err, bufInstall)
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

	// `buf breaking` compares file by file, so a baseline that is missing a
	// file narrows the gate instead of failing it: every rule scoped to that
	// file simply stops running, silently. An empty image is rejected by buf
	// itself; a partial one is not. The image is a binary blob whose git diff
	// reads "Bin 95588 -> 96344 bytes", so nothing else would notice either.
	now := filepath.Join(t.TempDir(), "now.binpb")
	runBuf(t, "build", "-o", now)
	if got, want := imageFiles(t, now), imageFiles(t, filepath.Join("proto", "frozen.binpb")); !slices.Equal(got, want) {
		t.Errorf("frozen.binpb covers a different file set than the sources do:\n now %v\nwant %v\n"+
			"a file missing from the baseline is a file `buf breaking` stops checking; run `make freeze`", got, want)
	}
}

// imageFiles is the sorted file-name set of a buf image (a FileDescriptorSet
// with extensions, so it decodes as one).
func imageFiles(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(b, &set); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	names := make([]string, 0, len(set.File))
	for _, f := range set.File {
		names = append(names, f.GetName())
	}
	slices.Sort(names)
	return names
}

// §10 gives Complete.cost_micro explicit presence so that "unreported" and
// "free" are different wires: §8.5 corrects a queue's spent_micro from the
// actual and must skip the field when an adapter reports nothing, or a metered
// capability bills zero and BUDGET_EXCEEDED never fires. That guarantee is only
// real if the generated Go type keeps the distinction — GetCostMicro() returns
// 0 for both, so the natural `spent += c.GetCostMicro()` reintroduces the bug
// with every other gate green. The pointer is the thing phase 1 must read.
func TestCompleteCostMicroDistinguishesUnreportedFromZero(t *testing.T) {
	if (&fabricv0.Complete{}).CostMicro != nil {
		t.Fatal("an unreported cost is not nil; §8.5 cannot tell it from a reported zero")
	}
	if (&fabricv0.Complete{CostMicro: proto.Int64(0)}).CostMicro == nil {
		t.Fatal("a reported cost of zero decoded as unreported; §8.5 must leave the estimate " +
			"standing only when the adapter said nothing")
	}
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
			t.Errorf("proto/fabric/v0/%s is stale: regenerate with `make proto` and commit the "+
				"result in the same commit as the .proto edit.\nThis toolchain is %s; "+
				"BLUEPRINT §10 pins buf %s and protoc-gen-go %s — if yours differ, that is the "+
				"likely cause and regenerating would commit the wrong generator's output "+
				"(%s)", e.Name(), toolVersions(), bufVersion, protocGenGoVersion, bufInstall)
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
