// Package fp computes schema fingerprints (BLUEPRINT §10).
//
// A fingerprint is blake3-256 over the deterministically serialized
// FileDescriptorProto of the file a message is declared in. It is stable
// across builds and machines, and it changes on any edit to the .proto file.
// Workers advertise it per capability; placement compares it, so a schema
// mismatch is a filtered-out worker plus a SCHEMA_MISMATCH event rather than
// a silent misroute.
package fp

import (
	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Fingerprint hashes the file descriptor. blake3 rather than SHA-256 because
// nothing outside this project has to agree on it (object identity, which
// does, stays SHA-256 — §11).
//
// ponytail: file granularity, not message granularity — adding an unrelated
// message to the same .proto rotates every fingerprint in it. That is the
// tradeoff §10 asks for; split the file if a hot type needs to stay pinned.
func Fingerprint(desc protoreflect.FileDescriptor) []byte {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(protodesc.ToFileDescriptorProto(desc))
	if err != nil {
		// A descriptor that came from a compiled-in file cannot fail to
		// marshal; if one ever does, the wire is not trustworthy.
		panic("fabric/fp: marshal file descriptor: " + err.Error())
	}
	sum := blake3.Sum256(b)
	return sum[:]
}

// FingerprintOf is Fingerprint for the file that declares msg's type.
func FingerprintOf(msg proto.Message) []byte {
	return Fingerprint(msg.ProtoReflect().Descriptor().ParentFile())
}
