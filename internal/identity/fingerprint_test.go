package identity_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/internal/identity"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// testEnvelope returns a fully populated Envelope: one of every proto3 JSON
// spelling the pins in the package doc are about — enum value name (Kind),
// 64-bit integer as string (streamEpoch), bytes as base64 (schemaFp, payload),
// nested message (sentAt), map (trace), bool, strings.
func testEnvelope() *fabricv0.Envelope {
	return &fabricv0.Envelope{
		Id:          "01HXABCDEFGHJ",
		Kind:        fabricv0.Kind_COMMAND,
		Capability:  "probe.echo",
		SchemaFp:    []byte{0xde, 0xad},
		TypeName:    "fabric.v0.Envelope",
		Trace:       map[string]string{"b": "2", "a": "1"},
		Payload:     []byte{0x01, 0x02},
		Caller:      "w1",
		SentAt:      timestamppb.New(time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)),
		StreamEpoch: 7,
		StreamEnd:   true,
	}
}

// canonEnvelope is the glyph-canon-json text of testEnvelope: object keys in
// UTF-8 byte order, no whitespace, enum as its value name, uint64 as a JSON
// string, bytes as base64. It is written out in full so that TestEnvelopePin
// fails loudly on any protojson option or canon rule change rather than on a
// digest nobody can read.
const canonEnvelope = `{"caller":"w1","capability":"probe.echo","id":"01HXABCDEFGHJ","kind":"COMMAND","payload":"AQI=","schemaFp":"3q0=","sentAt":"2024-01-02T03:04:05Z","streamEnd":true,"streamEpoch":"7","trace":{"a":"1","b":"2"},"typeName":"fabric.v0.Envelope"}`

// TestEnvelopePin pins the whole pipeline end to end: Fingerprint(proto) is
// exactly sha256 of the canonical text above. A change to any protojson pin
// (enum as number, snake_case names, unpopulated fields emitted) or to the
// canon rules moves the digest and fails here.
func TestEnvelopePin(t *testing.T) {
	fp, err := identity.Fingerprint(testEnvelope())
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(canonEnvelope))
	if want := hex.EncodeToString(sum[:]); fp != want {
		t.Fatalf("Fingerprint = %s, want sha256(canonical text) = %s", fp, want)
	}
	// Second call, second value of the map field built in a different order:
	// still the same message, still the same fingerprint.
	fp2, err := identity.Fingerprint(&fabricv0.Envelope{
		Id:          "01HXABCDEFGHJ",
		Kind:        fabricv0.Kind_COMMAND,
		Capability:  "probe.echo",
		SchemaFp:    []byte{0xde, 0xad},
		TypeName:    "fabric.v0.Envelope",
		Trace:       map[string]string{"a": "1", "b": "2"},
		Payload:     []byte{0x01, 0x02},
		Caller:      "w1",
		SentAt:      timestamppb.New(time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)),
		StreamEpoch: 7,
		StreamEnd:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if fp2 != fp {
		t.Fatalf("same message built with different map insertion order: %s vs %s", fp2, fp)
	}
}

// wireResources hand-encodes fabricv0.Resources {map<string,int64> units} so
// the test can control field/map-entry order and add unknown fields — things
// proto.Marshal would not let it do. Entries are field 1 (units), each entry a
// submessage of key tag 0x0A + value tag 0x10 (int64 varint).
func wireResources(t *testing.T, order [][2]any, unknown bool) []byte {
	t.Helper()
	var b []byte
	for _, kv := range order {
		k := kv[0].(string)
		v := kv[1].(int64)
		var e []byte
		e = append(e, 0x0A, byte(len(k)))
		e = append(e, k...)
		e = append(e, 0x10)
		for v >= 0x80 {
			e = append(e, byte(v)|0x80)
			v >>= 7
		}
		e = append(e, byte(v))
		b = append(b, 0x0A, byte(len(e)))
		b = append(b, e...)
	}
	if unknown {
		b = append(b, 0x98, 0x06, 0x07) // unknown field 99, varint 7
	}
	return b
}

// TestSameValueDifferentWireSharesFingerprint is the seam's central claim for
// proto payloads: byte-different wire encodings that decode to one logical
// value carry different content addresses (object.Address) but the same value
// fingerprint. This is the NATS at-least-once / journal-replay case: the same
// completion re-delivered as different bytes.
func TestSameValueDifferentWireSharesFingerprint(t *testing.T) {
	entries := [][2]any{{"cpu", int64(2)}, {"mem", int64(4)}, {"gpu", int64(8)}}
	reversed := [][2]any{{"gpu", int64(8)}, {"mem", int64(4)}, {"cpu", int64(2)}}

	aWire := wireResources(t, entries, false)
	bWire := wireResources(t, reversed, false)
	// cWire is bWire plus an unknown field: bytes differ again, and the field
	// is invisible to the decoder's value.
	cWire := wireResources(t, reversed, true)

	var a, b, c fabricv0.Resources
	if err := proto.Unmarshal(aWire, &a); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(bWire, &b); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(cWire, &c); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(&a, &b) {
		t.Fatal("field/map-order wire variants do not decode to equal messages")
	}
	if string(aWire) == string(bWire) || string(bWire) == string(cWire) {
		t.Fatal("test bug: wire variants must differ in bytes")
	}
	if object.Address(aWire) == object.Address(bWire) {
		t.Fatal("test bug: content addresses must differ for different bytes")
	}

	fpA, err := identity.Fingerprint(&a)
	if err != nil {
		t.Fatal(err)
	}
	fpB, err := identity.Fingerprint(&b)
	if err != nil {
		t.Fatal(err)
	}
	fpC, err := identity.Fingerprint(&c)
	if err != nil {
		t.Fatal(err)
	}
	if fpA != fpB || fpB != fpC {
		t.Fatalf("byte-different but equal values fingerprint differently:\n  A %s\n  B %s\n  C %s (C carries an unknown field)", fpA, fpB, fpC)
	}
	// The JSON intermediates agree byte for byte (detrand is stable within one
	// binary), which is what the canon pass then makes portable across
	// binaries. The value spellings — int64 map values as JSON strings, keys
	// sorted — are locked by TestEnvelopePin's golden digest.
	ja, err := protojson.Marshal(&a)
	if err != nil {
		t.Fatal(err)
	}
	jb, err := protojson.Marshal(&b)
	if err != nil {
		t.Fatal(err)
	}
	if string(ja) != string(jb) {
		t.Fatalf("equal messages produced different protojson text:\n  %s\n  %s", ja, jb)
	}
}

// TestValueHashSemanticEquality is the claim for raw-JSON payloads (the
// journal's payload_json, patch bases): spellings that denote one value share
// a fingerprint while their content hashes differ.
func TestValueHashSemanticEquality(t *testing.T) {
	pairs := [][2]string{
		{`{"task_id":"01HX","epoch":7,"outcome":{"ok":true}}`,
			`{"outcome": {"ok": true}, "epoch": 7, "task_id": "01HX"}`},
		{`{"n":1}`, `{"n":1.0}`},
		{`[1,2]`, `[1, 2]`},
	}
	for _, p := range pairs {
		a, b := []byte(p[0]), []byte(p[1])
		ha, err := identity.ValueHash(a)
		if err != nil {
			t.Fatalf("ValueHash(%s): %v", p[0], err)
		}
		hb, err := identity.ValueHash(b)
		if err != nil {
			t.Fatalf("ValueHash(%s): %v", p[1], err)
		}
		if ha != hb {
			t.Fatalf("semantically equal JSON hashed differently:\n  %s\n  %s", p[0], p[1])
		}
		if object.Address(a) == object.Address(b) {
			t.Fatalf("test bug: content addresses must differ: %s vs %s", p[0], p[1])
		}
	}
}

// TestValueHashDistinguishesValues guards against the trivial fingerprint:
// different logical values must not collide.
func TestValueHashDistinguishesValues(t *testing.T) {
	distinct := [][2]string{
		{`{"a":1}`, `{"a":2}`},
		{`{"a":1}`, `{"a":1,"b":1}`},
		{`{"a":[1,2]}`, `{"a":[1,2,3]}`},
		{`{"a":"1"}`, `{"a":1}`},
	}
	for _, p := range distinct {
		ha, err := identity.ValueHash([]byte(p[0]))
		if err != nil {
			t.Fatal(err)
		}
		hb, err := identity.ValueHash([]byte(p[1]))
		if err != nil {
			t.Fatal(err)
		}
		if ha == hb {
			t.Fatalf("distinct values collided: %s vs %s both %s", p[0], p[1], ha)
		}
	}
}

func TestFingerprintNilMessage(t *testing.T) {
	if _, err := identity.Fingerprint(nil); !errors.Is(err, identity.ErrNilMessage) {
		t.Fatalf("want ErrNilMessage, got %v", err)
	}
	// A typed nil pointer must not silently fingerprint as JSON null (which
	// protojson would do): it is a nil at the call site, not a value.
	var env *fabricv0.Envelope
	if _, err := identity.Fingerprint(env); !errors.Is(err, identity.ErrNilMessage) {
		t.Fatalf("typed nil: want ErrNilMessage, got %v", err)
	}
}

// TestProtoPayloadSpellingMatters confirms the fingerprint is over the value
// the *decoder* reads: a message whose protojson text differs (a real
// semantic difference) fingerprints differently.
func TestProtoPayloadSpellingMatters(t *testing.T) {
	kindA := testEnvelope()
	kindB := testEnvelope()
	kindB.Kind = fabricv0.Kind_EVENT
	fpA, err := identity.Fingerprint(kindA)
	if err != nil {
		t.Fatal(err)
	}
	fpB, err := identity.Fingerprint(kindB)
	if err != nil {
		t.Fatal(err)
	}
	if fpA == fpB {
		t.Fatal("semantically different envelopes must fingerprint differently")
	}
}
