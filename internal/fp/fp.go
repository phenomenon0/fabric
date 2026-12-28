// Package fp computes schema fingerprints (BLUEPRINT §10).
//
// A fingerprint is blake3-256 over the deterministically serialized
// FileDescriptorProto of the file a message is declared in *and of every file
// it transitively imports*. It is stable across builds and machines, and it
// changes on any edit to any .proto in that closure. Two things are excluded
// because they are not the wire: the bytes of google/protobuf/* descriptors
// (owned by the protobuf-go release, not by this repo) and the Go codegen
// feature api_level together with the go_features.proto import that carries it.
// Workers advertise it per capability; placement compares it, so a schema
// mismatch is a filtered-out worker plus a SCHEMA_MISMATCH event rather than a
// silent misroute.
package fp

import (
	"encoding/binary"
	"slices"
	"sort"
	"strings"

	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/gofeaturespb"
)

// vendorPrefix names the descriptors this repo does not own. They are recorded
// by path only: their bytes ship with google.golang.org/protobuf and change
// between its releases (descriptor.proto grew between v1.36.11 and v1.36.12),
// while the wire they describe does not. Hashing them would make the
// fingerprint a function of the protobuf-go patch release, so two nodes on
// different patch releases would compute different request_fp for a
// byte-identical wire, §8's placement filter would drop every worker, and the
// coordinator would report SCHEMA_MISMATCH for a break that never happened —
// the inverse of Invariant IX. §17 row 0 asks for a fingerprint identical
// across two clean builds; a clean build is allowed to resolve a different
// patch of a dependency.
const vendorPrefix = "google/protobuf/"

// goFeaturesPath is excluded from the hash outright — not even by path, unlike
// every other well-known file. It exists only to carry (pb.go) features, whose
// api_level is already cleared below because it selects the generated Go struct
// API and has no wire meaning. Recording the import by path would put the same
// Go codegen choice back inside the wire identity through the other door: a
// peer that regenerated without the option, or any non-Go implementation, does
// not import this file at all, would hash a different closure for a
// byte-identical wire, and would be filtered out by §8 with SCHEMA_MISMATCH for
// a break that never happened. The import is therefore dropped from the
// importing file's Dependency list too, so the two descriptors agree.
const goFeaturesPath = "google/protobuf/go_features.proto"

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
// ponytail: the canonical form is protobuf-go's Deterministic marshaler, so
// google.golang.org/protobuf is inside this hash's trust base — upstream
// documents Deterministic as stable within a release, not across them. It has
// held from v1.36.10 to v1.36.12; if the frozen constants ever rotate with no
// .proto edit, read the module version in the failure message first, and only
// then write a canonical serializer here.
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
	if fd.Path() == goFeaturesPath {
		return
	}
	if strings.HasPrefix(fd.Path(), vendorPrefix) {
		// The path still enters the hash, so adding or dropping an import of a
		// well-known type is visible; only the vendor's bytes are excluded.
		out[fd.Path()] = &descriptorpb.FileDescriptorProto{Name: proto.String(fd.Path())}
		return
	}
	fdp := protodesc.ToFileDescriptorProto(fd)
	// api_level picks the generated Go struct API. It is a Go codegen choice
	// with no wire meaning, but it lives in FileOptions and would otherwise be
	// inside the identity placement filters on: a peer that regenerated with
	// API_HYBRID, or any non-Go implementation, would be unroutable and
	// indistinguishable from a real schema mismatch. field_presence and every
	// other feature stay in the hash — those do change the wire.
	//
	// ponytail: file-level options only. A message- or field-level pb.go
	// feature would re-enter the hash; walk the descriptors the day one is set.
	if f := fdp.GetOptions().GetFeatures(); f != nil {
		proto.ClearExtension(f, gofeaturespb.E_Go)
	}
	// The import that carries that option leaves with it, or the api_level
	// exclusion would be half-done: the path is still a string inside these
	// bytes.
	//
	// ponytail: public_dependency / weak_dependency are indexes into
	// Dependency; nothing here uses `import public`, so nothing needs
	// renumbering. Renumber the day something does.
	fdp.Dependency = slices.DeleteFunc(fdp.Dependency, func(p string) bool { return p == goFeaturesPath })
	out[fd.Path()] = fdp
	imports := fd.Imports()
	for i := 0; i < imports.Len(); i++ {
		collect(imports.Get(i).FileDescriptor, out)
	}
}

// FingerprintOf is Fingerprint for the file that declares msg's type.
func FingerprintOf(msg proto.Message) []byte {
	return Fingerprint(msg.ProtoReflect().Descriptor().ParentFile())
}
