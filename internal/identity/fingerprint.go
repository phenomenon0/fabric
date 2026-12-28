package identity

import (
	"errors"
	"fmt"

	"github.com/Neumenon/glyph/go/glyph"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ErrNilMessage is returned by Fingerprint when handed a nil proto.Message
// (interface nil or a typed nil pointer): there is no value to fingerprint.
// Without this guard a typed nil would marshal to JSON "null" and fingerprint
// as the value null, silently turning a nil at the call site into a real
// (and shared) fingerprint.
var ErrNilMessage = errors.New("identity: nil proto.Message")

// jsonMarshal is the one pinned protojson configuration every proto
// fingerprint is computed from. Each field is set explicitly — even to its
// zero value — because the choice is the contract; see the package doc for
// what each pin means and what would diverge if it changed.
var jsonMarshal = protojson.MarshalOptions{
	Multiline:         false, // compact; whitespace is not part of the value
	Indent:            "",    // no pretty printing
	AllowPartial:      false, // a message missing required fields refuses to hash
	UseProtoNames:     false, // lowerCamelCase JSON names ("typeName")
	UseEnumNumbers:    false, // enum values as symbol names ("COMMAND")
	EmitUnpopulated:   false, // omit default-valued implicit fields
	EmitDefaultValues: false, // no partial emission of defaults either
}

// Fingerprint returns the glyph value fingerprint of a fabric VALUE: 64
// lowercase hex of sha256(CanonJSON(FromJSONLoose(protojson(msg)))) under the
// pinned jsonMarshal options. Two byte-different encodings of the same logical
// message (wire field order, unknown fields) fingerprint identically.
func Fingerprint(msg proto.Message) (string, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return "", ErrNilMessage
	}
	j, err := jsonMarshal.Marshal(msg)
	if err != nil {
		return "", fmt.Errorf("identity: protojson: %w", err)
	}
	return ValueHash(j)
}

// ValueHash returns the glyph value fingerprint of raw JSON text: 64 lowercase
// hex of sha256(CanonJSON(v)) where v is the JSON value b denotes. Key order,
// whitespace and number spelling (1 vs 1.0) do not matter; the digest is the
// same one glyph's own Fingerprint computes, so it can be used as a patch base
// directly. The value domain is glyph's loose (JSON/float64) bridge — see the
// package doc.
func ValueHash(b []byte) (string, error) {
	gv, err := glyph.FromJSONLoose(b)
	if err != nil {
		return "", fmt.Errorf("identity: value: %w", err)
	}
	return glyph.Fingerprint(gv)
}
