package fp_test

import (
	"bytes"
	"encoding/hex"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// envelopeFP is the phase-0 success criterion frozen into the repo: the
// Envelope fingerprint from a previous build. If a build produces a different
// value without proto/fabric/v0/envelope.proto changing, the fingerprint is
// not a schema identity and §10's mismatch check is worthless.
const envelopeFP = "fa9ed27dcd81a7f33ef6811a62d8214c09907b2a3c8081103be515d383a8bd78"

func TestEnvelopeFingerprintIsFrozen(t *testing.T) {
	got := hex.EncodeToString(fp.FingerprintOf(&fabricv0.Envelope{}))
	if got != envelopeFP {
		t.Fatalf("Envelope fingerprint drifted\n got %s\nwant %s\n"+
			"If envelope.proto genuinely changed, this is the intentional schema break of Invariant IX: "+
			"update the constant in the same commit.", got, envelopeFP)
	}
}

// TestEnvelopeFingerprintAcrossCleanBuilds is the §17 row 0 criterion proper:
// a second, independently compiled binary must agree. GOCACHE is redirected to
// an empty directory so nothing this test process built can be reused.
func TestEnvelopeFingerprintAcrossCleanBuilds(t *testing.T) {
	cmd := exec.Command("go", "run", "./internal/fp/fpmain")
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "GOCACHE="+t.TempDir())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go run ./internal/fp/fpmain: %v\n%s", err, stderr.String())
	}
	if got := strings.TrimSpace(string(out)); got != envelopeFP {
		t.Fatalf("clean build disagrees: got %s, want %s", got, envelopeFP)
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

	a := fabricv0.Envelope_builder{
		Id:    "01J000000000000000000000",
		Trace: map[string]string{"traceparent": "00-a", "baggage": "k=v", "tracestate": "x"},
	}.Build()
	b := fabricv0.Envelope_builder{
		Id:    "01J111111111111111111111",
		Trace: map[string]string{"tracestate": "x", "baggage": "k=v", "traceparent": "00-a"},
	}.Build()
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
