package contractdraft

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestSharedFixtures(t *testing.T) {
	b, err := os.ReadFile("testdata/digest-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		ID, Input, Canonical string
		Reject               bool
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.ID, func(t *testing.T) {
			got, err := CanonicalJSON([]byte(tc.Input))
			if tc.Reject {
				if err == nil {
					t.Fatal("accepted rejected fixture")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.Canonical {
				t.Fatalf("got %q want %q", got, tc.Canonical)
			}
			digest, err := Digest([]byte(tc.Input))
			if err != nil {
				t.Fatal(err)
			}
			h := sha256.Sum256([]byte(Profile + "\n" + tc.Canonical))
			if digest != "sha256:"+hex.EncodeToString(h[:]) {
				t.Fatal("wrong digest")
			}
		})
	}
}

func TestProfileLimits(t *testing.T) {
	for _, raw := range [][]byte{
		{0xff}, append(append([]byte{'"'}, bytes.Repeat([]byte{'x'}, MaxBytes)...), '"'),
		append(append(bytes.Repeat([]byte{'['}, 65), '0'), bytes.Repeat([]byte{']'}, 65)...),
	} {
		if _, err := CanonicalJSON(raw); err == nil {
			t.Fatal("accepted invalid limit input")
		}
	}
}

func TestDistinctMeaning(t *testing.T) {
	seen := map[string]bool{}
	for _, raw := range []string{`{}`, `{"x":null}`, `{"x":false}`, `{"x":0}`, `{"x":"é"}`, `{"x":"e\u0301"}`} {
		d, err := Digest([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		if seen[d] {
			t.Fatalf("merged distinct meaning: %s", raw)
		}
		seen[d] = true
	}
}
