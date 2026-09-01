// Package fp computes schema fingerprints (BLUEPRINT §10).
//
// A fingerprint is blake3-256 over the deterministically serialized
// FileDescriptorProto of the file a message is declared in *and of every file
// it transitively imports*. It is stable across builds and machines, and it
// changes on any edit to any .proto in that closure. Workers advertise it per
// capability; placement compares it, so a schema mismatch is a filtered-out
// worker plus a SCHEMA_MISMATCH event rather than a silent misroute.
package fp

import (
	"encoding/binary"
	"sort"

	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Fingerprint hashes the transitive import closure of desc's file. The closure
// is required, not decorative: a FileDescriptorProto names its imports by path
// only, so hashing one file alone leaves a wire-incompatible change to an
// imported type (Assign embeds Envelope) invisible, and placement's
// `RequestFP == t.requestFP` check would then pass a worker built against an
// incompatible definition.
//
// blake3 rather than SHA-256 because nothing outside this project has to agree
// on it (object identity, which does, stays SHA-256 — §11).
//
// ponytail: file granularity, not message granularity — adding an unrelated
// message to any file in the closure rotates the fingerprint. That is the
// tradeoff §10 asks for; split the file if a hot type needs to stay pinned.
func Fingerprint(desc protoreflect.FileDescriptor) []byte {
	files := map[string]*descriptorpb.FileDescriptorProto{}
	collect(desc, files)

	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	h := blake3.New()
	var n [8]byte
	for _, p := range paths {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(files[p])
		if err != nil {
			// A descriptor that came from a compiled-in file cannot fail to
			// marshal; if one ever does, the wire is not trustworthy.
			panic("fabric/fp: marshal file descriptor: " + err.Error())
		}
		// Length-prefixed so two files cannot be concatenated into a third's
		// bytes and collide.
		binary.LittleEndian.PutUint64(n[:], uint64(len(b)))
		h.Write(n[:])
		h.Write(b)
	}
	sum := h.Sum(nil)
	return sum
}

func collect(fd protoreflect.FileDescriptor, out map[string]*descriptorpb.FileDescriptorProto) {
	if _, seen := out[fd.Path()]; seen {
		return
	}
	out[fd.Path()] = protodesc.ToFileDescriptorProto(fd)
	imports := fd.Imports()
	for i := 0; i < imports.Len(); i++ {
		collect(imports.Get(i).FileDescriptor, out)
	}
}

// FingerprintOf is Fingerprint for the file that declares msg's type.
func FingerprintOf(msg proto.Message) []byte {
	return Fingerprint(msg.ProtoReflect().Descriptor().ParentFile())
}
