package store

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestAppendEventBoundsTypeAndDedupeMetadata(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AppendRunEvent(t0, id, epoch, "omen/a",
		strings.Repeat("A", MaxEventTypeBytes), `{}`, strings.Repeat("k", MaxEventDedupeKeyBytes)); err != nil {
		t.Fatalf("maximum-sized metadata rejected: %v", err)
	}
	if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "tool/call.完成", `{}`, "unicode:type"); err != nil {
		t.Fatalf("printable open event type rejected: %v", err)
	}
	cases := []struct {
		name, typ, key string
	}{
		{"empty type", "", "key"},
		{"oversized type", strings.Repeat("A", MaxEventTypeBytes+1), "key"},
		{"type edge whitespace", " RUN_EVENT", "key"},
		{"type control", "RUN\nEVENT", "key"},
		{"type invalid UTF-8", string([]byte{0xff}), "key"},
		{"oversized key", "RUN_EVENT", strings.Repeat("k", MaxEventDedupeKeyBytes+1)},
		{"key control", "RUN_EVENT", "key\nother"},
		{"key edge whitespace", "RUN_EVENT", " key"},
		{"key invalid UTF-8", "RUN_EVENT", string([]byte{0xff})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s.AppendRunEvent(t0, id, epoch, "omen/a", tc.typ, `{}`, tc.key)
			if !errors.Is(err, ErrEventMetadataInvalid) {
				t.Fatalf("error = %v, want ErrEventMetadataInvalid", err)
			}
		})
	}
}
