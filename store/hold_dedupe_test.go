package store

import (
	"context"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func TestHoldDedupeIncludesAHashOfTheFullReason(t *testing.T) {
	for _, eligible := range []bool{false, true} {
		s := open(t)
		id := submit(t, s, Submission{Idempotent: true})
		if eligible {
			mustAdmit(t, s, id)
		}
		hold := func(message string) error {
			reason := &fabricv0.Error{
				Code: "ADMISSION_REJECTED", Message: message,
				Retryable: true, RetryAfterMs: 100,
			}
			if eligible {
				return s.HoldEligible(t0, id, reason)
			}
			return s.Hold(t0, id, reason)
		}
		if err := hold("first refusal"); err != nil {
			t.Fatalf("first hold (eligible=%v): %v", eligible, err)
		}
		if err := hold(strings.Repeat("second refusal ", 100)); err != nil {
			t.Fatalf("second hold (eligible=%v): %v", eligible, err)
		}
		if got := countEvents(t, s, id, "HELD"); got != 2 {
			t.Fatalf("HELD events (eligible=%v) = %d, want 2 for two messages", eligible, got)
		}

		rows, err := s.r.Query(`SELECT dedupe_key FROM task_events WHERE task_id=? AND type='HELD' ORDER BY seq`, id)
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			keys = append(keys, key)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rows.Close()
		if len(keys) != 2 || keys[0] == keys[1] {
			t.Fatalf("HELD dedupe keys (eligible=%v) = %q, want two distinct keys", eligible, keys)
		}
		for _, key := range keys {
			if len(key) > MaxEventDedupeKeyBytes {
				t.Fatalf("HELD dedupe key length = %d, want <= %d", len(key), MaxEventDedupeKeyBytes)
			}
		}
	}
}

func TestCloseStopsBackgroundWatch(t *testing.T) {
	s := open(t)
	ch := s.Watch(context.Background(), "missing")
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("background watch produced an event after close")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("background watch did not terminate after Store.Close")
	}
}
