package fp_test

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/gofeaturespb"
)

// The wire identities frozen by phase 0. §17 row 0's criterion is that
// Envelope's fingerprint is identical across two clean builds; a constant
// recorded by one build and compared by every later one is that check, and it
// also catches the renumber `buf breaking` catches (belt and braces, but this
// half runs with nothing installed but Go).
//
// All three files are frozen, not just Envelope: §6 and §10 put request_fp /
// reply_fp on the wire per capability and placement filters on them, so
// task.proto's Assign/Cancel/Start and worker.proto's Advert/Capability are
// wire identities too.
var frozen = []struct {
	msg  proto.Message
	want string
}{
	{&fabricv0.Envelope{}, "afe9b9d79a0831913977b70d2e0997857236a1f5511cfc9196cb31e6d5b3160f"},
	{&fabricv0.Assign{}, "7b1e1f5b2b6832fc3b89798dfe9250693c25c7a86ea670b5f2e0465f4fe10a6b"},
	{&fabricv0.Advert{}, "28df123a2437bc8b612ee51d789a26fa7cb74f18a6916b46ca337745d0047971"},
}

func TestFingerprintsAreFrozen(t *testing.T) {
	for _, f := range frozen {
		name := string(f.msg.ProtoReflect().Descriptor().ParentFile().Path())
		got := hex.EncodeToString(fp.FingerprintOf(f.msg))
		if got != f.want {
			t.Errorf("%s fingerprint drifted\n got %s\nwant %s\n"+
				"If the .proto genuinely changed, this is the intentional schema break of "+
				"Invariant IX: update the constant in the same commit.", name, got, f.want)
		}
	}
}

// A fingerprint must cover the file's transitive imports, not just the file.
// A FileDescriptorProto names its imports by path only, so hashing one file
// alone would leave a wire-incompatible change to an imported type invisible —
// and Assign embeds Envelope, so placement's request_fp check would then admit
// a worker built against an incompatible Envelope. The silent misroute §10
// forbids.
func TestFingerprintCoversImportedFiles(t *testing.T) {
	env := protodesc.ToFileDescriptorProto((&fabricv0.Envelope{}).ProtoReflect().Descriptor().ParentFile())
	for _, m := range env.MessageType {
		if m.GetName() == "Envelope" {
			for _, f := range m.Field {
				if f.GetName() == "payload" {
					f.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum() // bytes -> string
				}
			}
		}
	}
	task := protodesc.ToFileDescriptorProto((&fabricv0.Assign{}).ProtoReflect().Descriptor().ParentFile())

	mutated := relink(t, task.GetName(), env, task)
	if bytes.Equal(fp.Fingerprint(mutated), fp.FingerprintOf(&fabricv0.Assign{})) {
		t.Fatal("changing Envelope.payload from bytes to string left Assign's fingerprint alone; " +
			"the fingerprint does not cover imports and placement would admit an incompatible worker")
	}
}

// The fingerprint must not move when only google.golang.org/protobuf moves.
// envelope.proto imports go_features.proto, which imports descriptor.proto,
// and those bytes are shipped by the runtime, not by this repo: descriptor.proto
// grew between protobuf-go v1.36.11 and v1.36.12 with no .proto edit here. If
// vendor bytes were hashed, omen on one patch release and depths-mac on another
// would compute different request_fp for a byte-identical wire, §8's filter
// (`RequestFP == t.requestFP`) would drop every worker, and phase 2 would get
// NO_WORKER plus a SCHEMA_MISMATCH event for a break that never happened. That
// is also what §17 row 0's "identical across two clean builds" has to mean: a
// clean build may resolve a different patch of a dependency.
//
// The import *path* must still count, or dropping a well-known import would be
// invisible.
func TestFingerprintIgnoresVendorDescriptorBytes(t *testing.T) {
	vendor := func(fields ...string) *descriptorpb.FileDescriptorProto {
		return synthFile("google/protobuf/probe.proto", "probe", fields...)
	}
	dep := func(importPath string) *descriptorpb.FileDescriptorProto {
		f := synthFile("fptest/dep.proto", "fptest", "x")
		f.Dependency = []string{importPath}
		return f
	}

	one := fp.Fingerprint(relink(t, "fptest/dep.proto", vendor("a"), dep("google/protobuf/probe.proto")))
	two := fp.Fingerprint(relink(t, "fptest/dep.proto", vendor("a", "b"), dep("google/protobuf/probe.proto")))
	if !bytes.Equal(one, two) {
		t.Fatal("a field added to a google/protobuf/* descriptor moved the fingerprint; " +
			"a protobuf-go patch bump would then read as an intentional schema break (Invariant IX inverted)")
	}

	other := fp.Fingerprint(relink(t, "fptest/dep.proto", synthFile("google/protobuf/other.proto", "probe", "a"), dep("google/protobuf/other.proto")))
	if bytes.Equal(one, other) {
		t.Fatal("changing which well-known file is imported left the fingerprint alone; " +
			"the import path must stay in the hash")
	}
}

// api_level chooses the generated Go struct API and has no wire meaning, but it
// is a file option and therefore inside the descriptor. If it were hashed,
// request_fp would answer "did this peer's Go plugin pick the same struct API"
// as well as "can this peer parse my request", so a peer that regenerated with
// API_HYBRID — or any non-Go implementation — would be unroutable and
// indistinguishable from a real mismatch. field_presence is wire-relevant and
// must keep moving it.
func TestFingerprintIgnoresGoAPILevelButNotWireFeatures(t *testing.T) {
	want := fp.FingerprintOf(&fabricv0.Envelope{})
	envFDP := func() *descriptorpb.FileDescriptorProto {
		return protodesc.ToFileDescriptorProto((&fabricv0.Envelope{}).ProtoReflect().Descriptor().ParentFile())
	}
	// Control: relinking without mutating must reproduce the frozen value, or
	// the two comparisons below would be measuring the relink, not the option.
	if got := fp.Fingerprint(relink(t, "fabric/v0/envelope.proto", envFDP())); !bytes.Equal(got, want) {
		t.Fatalf("relinked envelope.proto fingerprint %x != %x", got, want)
	}

	hybrid := envFDP()
	proto.SetExtension(hybrid.Options.Features, gofeaturespb.E_Go,
		&gofeaturespb.GoFeatures{ApiLevel: gofeaturespb.GoFeatures_API_HYBRID.Enum()})
	if got := fp.Fingerprint(relink(t, "fabric/v0/envelope.proto", hybrid)); !bytes.Equal(got, want) {
		t.Fatal("flipping api_level moved the fingerprint; a Go codegen choice is inside the wire identity")
	}

	explicit := envFDP()
	explicit.Options.Features.FieldPresence = descriptorpb.FeatureSet_EXPLICIT.Enum()
	if got := fp.Fingerprint(relink(t, "fabric/v0/envelope.proto", explicit)); bytes.Equal(got, want) {
		t.Fatal("flipping field_presence left the fingerprint alone; that one does change the wire")
	}
}

// relink links files (plus every dependency resolved from the global registry)
// into a private registry and returns want by path, so a test can fingerprint a
// mutated descriptor without touching the process-wide registry.
func relink(t *testing.T, want string, files ...*descriptorpb.FileDescriptorProto) protoreflect.FileDescriptor {
	t.Helper()
	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	for _, f := range files {
		seen[f.GetName()] = true
	}
	var add func(paths []string)
	add = func(paths []string) {
		for _, p := range paths {
			if seen[p] {
				continue
			}
			seen[p] = true
			fd, err := protoregistry.GlobalFiles.FindFileByPath(p)
			if err != nil {
				t.Fatalf("dependency %s: %v", p, err)
			}
			fdp := protodesc.ToFileDescriptorProto(fd)
			add(fdp.Dependency)
			set.File = append(set.File, fdp)
		}
	}
	for _, f := range files {
		add(f.Dependency)
	}
	set.File = append(set.File, files...)

	reg, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatalf("link descriptors: %v", err)
	}
	fd, err := reg.FindFileByPath(want)
	if err != nil {
		t.Fatalf("find %s: %v", want, err)
	}
	return fd
}

// synthFile is a throwaway proto3 file with one string field per name.
func synthFile(path, pkg string, fields ...string) *descriptorpb.FileDescriptorProto {
	msg := &descriptorpb.DescriptorProto{Name: proto.String("M")}
	for i, name := range fields {
		msg.Field = append(msg.Field, &descriptorpb.FieldDescriptorProto{
			Name:     proto.String(name),
			JsonName: proto.String(name),
			Number:   proto.Int32(int32(i + 1)),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		})
	}
	return &descriptorpb.FileDescriptorProto{
		Name:        proto.String(path),
		Package:     proto.String(pkg),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{msg},
	}
}

// The fingerprint identifies a type, not a value: it must not move when the
// same message carries different data, and in particular not when a map field
// is populated in a different order. Placement compares these across processes
// (§8), so a value-dependent fingerprint would filter out healthy workers.
func TestFingerprintIsStableAndValueIndependent(t *testing.T) {
	want := fp.FingerprintOf(&fabricv0.Envelope{})

	for i := 0; i < 100; i++ {
		if got := fp.FingerprintOf(&fabricv0.Envelope{}); !bytes.Equal(got, want) {
			t.Fatalf("call %d differs: %x != %x", i, got, want)
		}
	}

	a := &fabricv0.Envelope{
		Id:    "01J000000000000000000000",
		Trace: map[string]string{"traceparent": "00-a", "baggage": "k=v", "tracestate": "x"},
	}
	b := &fabricv0.Envelope{
		Id:    "01J111111111111111111111",
		Trace: map[string]string{"tracestate": "x", "baggage": "k=v", "traceparent": "00-a"},
	}
	if !bytes.Equal(fp.FingerprintOf(a), want) || !bytes.Equal(fp.FingerprintOf(b), want) {
		t.Fatal("fingerprint depends on the message value")
	}
}

// Every message declared in the same file shares that file's fingerprint —
// this is the documented ceiling of file-granularity fingerprinting.
func TestFingerprintIsPerFile(t *testing.T) {
	env := fp.FingerprintOf(&fabricv0.Envelope{})
	if e := fp.FingerprintOf(&fabricv0.Error{}); !bytes.Equal(env, e) {
		t.Fatal("Error is declared in envelope.proto; it must share the file fingerprint")
	}
	if a := fp.FingerprintOf(&fabricv0.Assign{}); bytes.Equal(env, a) {
		t.Fatal("task.proto and envelope.proto must not share a fingerprint")
	}
}

// A schema edit must be visible. If adding a field left the fingerprint alone,
// a worker built against the old .proto would pass placement's compatibility
// check and then misparse the payload — the silent misroute §10 forbids.
func TestFingerprintChangesWhenFieldAdded(t *testing.T) {
	before := fp.Fingerprint(buildFile(t, "a"))
	after := fp.Fingerprint(buildFile(t, "a", "b"))
	if bytes.Equal(before, after) {
		t.Fatal("adding a field did not change the fingerprint")
	}
	// Rebuilding the same descriptor must land on the same value, or the
	// comparison above would only be proving that descriptors are unstable.
	if !bytes.Equal(before, fp.Fingerprint(buildFile(t, "a"))) {
		t.Fatal("same descriptor, different fingerprint")
	}
}

// buildFile compiles a throwaway descriptor with one string field per name.
func buildFile(t *testing.T, fields ...string) protoreflect.FileDescriptor {
	t.Helper()
	fd, err := protodesc.NewFile(synthFile("fptest/a.proto", "fptest", fields...), nil)
	if err != nil {
		t.Fatalf("build descriptor: %v", err)
	}
	return fd
}
