package fp_test

import (
	"bytes"
	"encoding/hex"
	"runtime/debug"
	"slices"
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
	// Rotated by phase 3 round 1: Envelope gained stream_epoch / stream_end
	// (§12's fence and its end-of-stream marker). A frame is the one
	// worker-originated write with no fenced statement behind it, so the fence
	// has to be on the envelope itself.
	{&fabricv0.Envelope{}, "5722e45fd3cf77d96099936fa50f91aa3804c8beec727e1163faff6ed841773d"},
	// Rotated by the owner's batch-renew break (§21, between phase 0 and phase 1):
	// Renew's fields 1 and 2 changed meaning and LeaseRef / RenewAck were added,
	// all in task.proto, which is the file Assign is declared in.
	//
	// Rotated again by phase 3: Advert gained `cas_bloom` (§11's CAS summary for
	// placement's locality term). Assign moves with it because task.proto
	// imports worker.proto — the fingerprint is over the transitive closure, so
	// a field added to Advert is a schema change for every message that can
	// reach it. That is the property Invariant IX wants: a peer that disagrees
	// about Advert must not silently agree about Assign.
	// Rotated once more by the Envelope fields above: task.proto imports
	// envelope.proto too.
	// Rotated by phase 4 round 1: Assign gained `cap_attrs`, the attrs of the
	// capability instance placement chose (§8.2 — the model that was priced is
	// now the model that runs).
	// Rotated by stage R2 round 2: Assign gained `lease_ms`, the grant as a
	// duration. A worker that measured its deadline from `lease_until` was
	// subtracting the coordinator's clock from its own, which on a fleet whose
	// smallest node is days out of sync is either no deadline at all or an
	// instant one.
	// Rotated by phase 5 C3: task.proto gained RunAppend, §17 row 5's fenced
	// run-journal write (agentd's semantic events into the task's ledger).
	// Additive — buf breaking passes against the old image — but the file's
	// bytes moved, so every message whose closure contains task.proto moves
	// with it.
	// Rotated by phase 5 C4 read lane: task.proto gained RunRead/RunReadReply
	// (the coordinator-side journal read), an additive change whose file bytes
	// moved again (twice: the reply gained task_state/block_reason).
	// Rotated 2026-09-03 by RunRead's identity fields (epoch, worker_id):
	// closing §9.4's read hole, where any enrolled worker could ask for any
	// task's ledger. Additive, and again the file's bytes moved.
	// Rotated by the capability-contract carry: Assign now carries the rest of
	// the contract placement selected (reply_fp, request/reply type names,
	// capability_timeout_ms, contract_fp) so the worker can refuse a grant whose
	// provider re-registered between Submit and placement; Complete carries the
	// outcome's schema_fp/type_name so the coordinator checks the schema before
	// it commits; and RunRead/RunReadReply gained the paging bound (limit,
	// next_seq, has_more) that keeps one read from materializing an unbounded
	// transcript. All additive, but the file's bytes moved.
	// Rotated by scoped child delegation: Assign carries the parent run token,
	// and task.proto adds the fenced Delegate request/reply messages.
	// Rotated by the phase-3 residual wave: worker.proto (imported by this
	// file's closure) gained Capability.resumable + cancellation_policy — the
	// typed continuation marker that replaced the "agent.run" name sets in
	// worker/sched. Additive; worker.pb.go regenerated via buf.
	// Rotated by the wave-7 advert-generation carry: Assign gained
	// worker_generation (15) — the advert boot generation placement granted
	// against, which the worker rechecks at the send boundary (stale-self
	// fencing; see docs/evidence/journey7-placement/advert-generation).
	// Additive; task.pb.go regenerated via buf.
	{&fabricv0.Assign{}, "5eb49f5f47d4a5f86021b2607cfcae9b945682a9f5a1e1a7cf66dac13feabb74"},
	// Rotated with it: Capability gained request_type / reply_type, the full
	// names that let a refusal name the two types that disagree. The
	// fingerprints stay the routing authority; the names are for the error.
	// Rotated by Capability.delegates, the explicit child-capability allowlist.
	// Rotated by the phase-3 residual wave: Capability.resumable (14) and
	// cancellation_policy (15) — the typed continuation marker. Additive;
	// worker.pb.go regenerated via buf.
	{&fabricv0.Advert{}, "7060fcea26150de1995da32f1222500f5b459815fb8927e8d372ee99658a0038"},
}

// protobufVersion reports the resolved google.golang.org/protobuf, which is
// part of this hash's trust base (see fp.go): a rotation with no .proto edit is
// a dependency bump, not a wire break, and the failure above must not send the
// reader looking for a schema change that never happened.
func protobufVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "google.golang.org/protobuf (version unknown)"
	}
	for _, d := range info.Deps {
		if d.Path == "google.golang.org/protobuf" {
			return d.Path + " " + d.Version
		}
	}
	return "google.golang.org/protobuf (not in build info)"
}

func TestFingerprintsAreFrozen(t *testing.T) {
	for _, f := range frozen {
		name := string(f.msg.ProtoReflect().Descriptor().ParentFile().Path())
		got := hex.EncodeToString(fp.FingerprintOf(f.msg))
		if got != f.want {
			t.Errorf("%s fingerprint drifted\n got %s\nwant %s\n"+
				"If the .proto genuinely changed, this is the intentional schema break of "+
				"Invariant IX: update the constant in the same commit. If no .proto "+
				"changed, suspect the canonical form before the wire: this hash is "+
				"produced by %s's Deterministic marshaler, which upstream stabilises "+
				"within a release, not across releases.", name, got, f.want, protobufVersion())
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

// A peer that does not import go_features.proto at all must fingerprint the
// same. This is the inverse of the api_level test above and the half that
// matters for the claim both make: the option is cleared, but the *import* that
// carries it is a path string inside the importing file's own bytes, so leaving
// it in the hash would keep the Go codegen choice inside the wire identity by
// the other door. A non-Go implementation of fabric.v0 — or a Go peer
// regenerated without the option — writes exactly this descriptor, and §8 must
// route to it rather than filter it out with SCHEMA_MISMATCH for a wire that is
// byte-identical.
func TestFingerprintIgnoresTheGoFeaturesImport(t *testing.T) {
	noGo := protodesc.ToFileDescriptorProto((&fabricv0.Envelope{}).ProtoReflect().Descriptor().ParentFile())
	proto.ClearExtension(noGo.Options.Features, gofeaturespb.E_Go)
	before := len(noGo.Dependency)
	noGo.Dependency = slices.DeleteFunc(noGo.Dependency, func(p string) bool { return p == "google/protobuf/go_features.proto" })
	if len(noGo.Dependency) != before-1 {
		t.Fatal("envelope.proto no longer imports go_features.proto; this test is asserting nothing")
	}
	if got := fp.Fingerprint(relink(t, "fabric/v0/envelope.proto", noGo)); !bytes.Equal(got, fp.FingerprintOf(&fabricv0.Envelope{})) {
		t.Fatal("dropping the go_features.proto import moved the fingerprint; a non-Go peer " +
			"speaking a byte-identical wire would be filtered out of placement")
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
