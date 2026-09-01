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
	{&fabricv0.Envelope{}, "5bf413f75b63a0e857e1f6d6562a13e41ea3622432f6a182cb4d9cb8415770a4"},
	{&fabricv0.Assign{}, "bfdda00dd9e8de6a6c2e0a9c5ca360ca215b359e7f20551553ee3cd5ce7a30f0"},
	{&fabricv0.Advert{}, "4a1d7d6cedaa1d0e227fdf51f8b7abc40b8870b833c5c6a0367588875753ad98"},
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

	files, err := protodesc.NewFiles(mutatedSet(t, env, task))
	if err != nil {
		t.Fatalf("rebuild descriptors: %v", err)
	}
	mutated, err := files.FindFileByPath(task.GetName())
	if err != nil {
		t.Fatalf("find task.proto: %v", err)
	}
	if bytes.Equal(fp.Fingerprint(mutated), fp.FingerprintOf(&fabricv0.Assign{})) {
		t.Fatal("changing Envelope.payload from bytes to string left Assign's fingerprint alone; " +
			"the fingerprint does not cover imports and placement would admit an incompatible worker")
	}
}

// mutatedSet is env + task plus every file they import, resolved from the
// global registry so protodesc can link them.
func mutatedSet(t *testing.T, env, task *descriptorpb.FileDescriptorProto) *descriptorpb.FileDescriptorSet {
	t.Helper()
	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{env.GetName(): true, task.GetName(): true}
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
	add(env.Dependency)
	add(task.Dependency)
	set.File = append(set.File, env, task)
	return set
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
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("fptest/a.proto"),
		Package:     proto.String("fptest"),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{msg},
	}, nil)
	if err != nil {
		t.Fatalf("build descriptor: %v", err)
	}
	return fd
}
