package store

import (
	"encoding/json"
	"testing"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestCanonObjEscapes is the bug this file exists for. An approval reason is
// caller text; the journal used to build its row as `{"reason":"`+reason+`"}`,
// so a reason containing a quote wrote a row that no reader can parse back —
// permanently, because task_events is append-only.
func TestCanonObjEscapes(t *testing.T) {
	reason := `he said "no" \ then left`
	got := canonObj("reason", reason)
	var back map[string]string
	if err := json.Unmarshal([]byte(got), &back); err != nil {
		t.Fatalf("journal payload is not parseable JSON: %v (payload %q)", err, got)
	}
	if back["reason"] != reason {
		t.Fatalf("reason did not survive the journal: got %q want %q", back["reason"], reason)
	}
}

// TestCanonJSONIsStable covers the other half: protojson's output is
// deliberately unstable (internal/detrand varies its whitespace per build), so
// storing it raw means the same event is different bytes on a rebuilt binary.
// Canonical form has no whitespace to vary.
func TestCanonJSONIsStable(t *testing.T) {
	e := &fabricv0.Error{Code: "TIMEOUT", Retryable: true, Message: "deadline"}
	got, err := CanonJSON(e)
	if err != nil {
		t.Fatalf("CanonJSON: %v", err)
	}
	// Exact bytes, not just self-consistency: detrand is fixed within one
	// binary, so a loop comparing a value to itself would pass on the very
	// build that writes rows nobody else can reproduce. Structural whitespace
	// is the thing that varies, and this literal has none to vary.
	want := `{"code":"TIMEOUT","message":"deadline","retryable":true}`
	if got != want {
		t.Fatalf("CanonJSON = %s, want %s", got, want)
	}
}

// TestCanonJSONSortsAndKeepsDigits: sorted keys are what make two encoders of
// the same value agree, and UseNumber is what stops a 64-bit id becoming a
// float64 approximation on the way through `any`.
func TestCanonJSONSortsAndKeepsDigits(t *testing.T) {
	got, err := canon([]byte(`{"z":1, "a":2, "big": 9007199254740993}`))
	if err != nil {
		t.Fatalf("canon: %v", err)
	}
	want := `{"a":2,"big":9007199254740993,"z":1}`
	if got != want {
		t.Fatalf("canon = %s, want %s", got, want)
	}
}
