// Package identity is the seam that lets fabric consume glyph's semantic
// value-identity primitive (module github.com/Neumenon/glyph/go, SPEC-CANON.md).
//
// Fabric already has two identity planes: internal/fp fingerprints the *type*
// of a value (blake3 of the FileDescriptorProto — Envelope.schema_fp) and
// object.Address fingerprints the *bytes* of a value (sha256 multihash —
// Envelope.payload_ref). This package is the third plane: the fingerprint of
// the *value itself*, independent of the bytes it travelled as. Two nodes that
// encode the same logical value differently — different wire field order,
// trailing unknown fields, re-serialized JSON with different key order or
// number spelling — disagree on content hashes but agree on a value
// fingerprint, which is the property a dedupe or optimistic-concurrency
// consumer needs (§13.1 "a lost completion re-runs if idempotent").
//
// # The digest
//
// Every function here ends at glyph's one digest: Fingerprint(v) is
// sha256(CanonJSON(v)) where CanonJSON is glyph-canon-json-1.0.0
// (SPEC-CANON.md §1-§3) — 64 lowercase hex. The seam deliberately runs through
// glyph rather than hashing protojson bytes directly so that a fabric value
// fingerprint is the *same function* glyph itself hashes (patch bases, GS1
// state frames): a fingerprint this package computes can be handed to glyph
// patch tooling and vice versa, on any of glyph's implementations (Go/JS/Py).
//
// # Proto path (Fingerprint)
//
// A fabric proto.Message is first marshalled with protojson under pinned
// MarshalOptions, then the JSON text is parsed into glyph's loose value model
// (FromJSONLoose) and canonicalized. Every knob that can change the JSON text
// is pinned explicitly:
//
//   - UseProtoNames: false — protojson lowerCamelCase names ("typeName", not
//     "type_name"). This is the proto3 JSON default and what BLUEPRINT §10's
//     protojson debug output shows.
//   - UseEnumNumbers: false — enum values emit as their symbol name
//     ("COMMAND", not "1"). Names are stable under value renumbering; a rename
//     is a semantic change and should change the fingerprint.
//   - EmitUnpopulated: false and EmitDefaultValues: false — default-valued
//     implicit-presence fields are omitted. Zero and absent are the same value
//     in proto3 JSON; emitting them would make one logical value hash
//     differently depending on how it was constructed.
//   - AllowPartial: false — a message missing a required field refuses to
//     fingerprint rather than hashing a partial value.
//   - Multiline/Indent: false/"" (set explicitly, same as the zero value) —
//     compact output; whitespace is not part of the value and is stripped by
//     the canon pass regardless.
//   - 64-bit integers (int64/uint64/…) emit as JSON strings. This is proto3
//     JSON spec behaviour and not configurable in protojson; it is called out
//     here because it is the one "surprising" spelling a reader of a
//     fingerprint's JSON will meet ("streamEpoch":"7").
//   - protobuf-go v1.36.12 has no Deterministic knob in protojson: map entries
//     always marshal in order.GenericKeyOrder (sorted) and fields in field
//     (number) order, so the JSON *structure* is stable. The *bytes* are not:
//     internal/detrand seeds a hash of the program binary and, when it lands,
//     inserts an extra space after every comma (single-line) or colon
//     (multiline) — "make output unstable" — so two fabric nodes built
//     separately emit byte-different protojson for the same message. The canon
//     pass below is therefore not cosmetic: it is the step that makes the
//     fingerprint portable across binaries.
//
// glyph's canon pass then collapses the residual spelling variance that only
// matters for raw-JSON values (ValueHash, patch bases): whitespace (including
// protojson's detrand spaces), object key order, RFC 8785 string escapes, and
// number spelling (1 and 1.0 are the same value).
//
// # Determinism contract
//
// Two nodes that compute different fingerprints for one logical value have
// diverged in exactly one of these ways:
//
//  1. Schema drift. The JSON text is a function of the *decoding* node's
//     descriptor: a node with an older schema that cannot see a newer field
//     fingerprints what both can read (wire-unknown fields are dropped before
//     marshalling, so wire junk never changes a fingerprint), while a node
//     with a newer schema sees the new field when it is set. Field renames,
//     json_name changes, and enum renames all move the fingerprint. None of
//     the protojson pins above is responsible — this is internal/fp's
//     schema_fp problem, detected a layer earlier.
//  2. Presence. An EXPLICIT-presence field set to its default ("cost_micro":
//     0 in task.proto) is emitted because it is present; an IMPLICIT field at
//     zero is omitted. Two nodes disagree only when their descriptors disagree
//     about presence — again schema, not marshal options.
//  3. Nothing else. With the pins above, identical (schema, message) always
//     produce identical fingerprints: protojson's structure is deterministic
//     and its deliberately unstable whitespace (detrand, above) is removed by
//     the canon pass before hashing, so the result does not depend on which
//     binary, process, or machine computed it.
//
// # Loose-bridge value domain
//
// glyph's loose JSON bridge (the FromJSONLoose side of this seam) is
// deliberately JSON-with-float64 semantics: a raw JSON integer outside ±(2^53-1)
// collapses to its float64 neighbour, exactly as glyph's JS/Py ports see it.
// The proto path is unaffected — protojson stringifies 64-bit integers, so
// full precision survives — but hand-written raw JSON (ValueHash, patch bases)
// with huge integer literals is not preserved: two distinct literals can
// collapse to one float and share a fingerprint. Single-key objects named
// $bytes/$time/$id/$tensor are glyph scalars (SPEC-CANON.md §3-§4); a raw-JSON
// value that legitimately contains one fingerprints through those semantics,
// and a malformed payload (e.g. "$bytes" holding non-base64) errors rather
// than fingerprinting silently.
package identity
