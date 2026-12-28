package store

import (
	"bytes"
	"encoding/json"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// CanonJSON is the journal's one JSON discipline: sorted keys, no whitespace,
// exact number digits, and the same bytes on every build of every binary.
//
// task_events.payload_json had three writers and three disciplines. The
// coordinator marshalled protos with protojson, whose output is deliberately
// unstable — protobuf-go's internal/detrand varies the whitespace per binary
// build precisely so nobody byte-compares it. The agentd adapter used
// encoding/json on a struct, which emits fields in declaration order. And this
// package concatenated JSON by hand, which is fine for the constant literals
// and is not fine for `{"reason":"`+sub.BlockReason+`"}`, where BlockReason is
// caller text: one double quote in an approval reason writes a malformed row
// into an append-only ledger with no repair path.
//
// One function closes all three. It is deliberately not on the hot path — the
// wire stays binary protobuf, and this runs only where a payload is about to
// become a durable, greppable, diffable row.
func CanonJSON(v any) (string, error) {
	var (
		b   []byte
		err error
	)
	if m, ok := v.(proto.Message); ok {
		b, err = protojson.Marshal(m)
	} else {
		b, err = json.Marshal(v)
	}
	if err != nil {
		return "", err
	}
	return canon(b)
}

// canon re-encodes arbitrary JSON into its canonical form. The decode into
// `any` is what sorts the keys — encoding/json sorts map keys on the way out —
// and UseNumber is what keeps int64 and large doubles exact instead of routing
// them through float64. protojson already emits 64-bit ints as strings, so the
// two rules agree rather than fight.
func canon(b []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", err
	}
	out, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// canonObj is CanonJSON for the small flat payloads this package writes by
// hand. Variadic k, v pairs rather than a map literal at every call site,
// because the call sites are one-key objects inside an already-long argument
// list to appendEvent.
func canonObj(kv ...string) string {
	m := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	b, err := json.Marshal(m)
	if err != nil {
		// map[string]string cannot fail to marshal; a panic here would mean
		// encoding/json changed under us, which is worth hearing about.
		panic("store: marshalling a journal payload: " + err.Error())
	}
	return string(b)
}
