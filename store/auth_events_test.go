package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAppendUnauthorizedRejectsAnUnknownTask(t *testing.T) {
	s := open(t)
	if err := s.AppendUnauthorized(t0, "does-not-exist", 0, `{"op":"resume"}`); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown task denial = %v, want ErrNotFound", err)
	}
	var n int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM task_events`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("unknown task denial left %d orphan events", n)
	}
}

func TestAppendUnauthorizedDedupesIdenticalPayloads(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	payload := `{"op":"resume","caller_principal":"intruder"}`
	for i := 0; i < 3; i++ {
		if err := s.AppendUnauthorized(t0.Add(time.Duration(i)*time.Second), id, 0, payload); err != nil {
			t.Fatalf("identical denial %d: %v", i, err)
		}
	}
	if err := s.AppendUnauthorized(t0, id, 0, `{"op":"reject","caller_principal":"intruder"}`); err != nil {
		t.Fatalf("distinct denial: %v", err)
	}
	var n int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM task_events WHERE task_id=? AND type='UNAUTHORIZED'`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("UNAUTHORIZED events = %d, want two (one repeated payload plus one distinct)", n)
	}
	rows, err := s.r.Query(`SELECT dedupe_key FROM task_events WHERE task_id=? AND type='UNAUTHORIZED'`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] == keys[1] {
		t.Fatalf("dedupe keys = %q, want two distinct bounded keys", keys)
	}
	for _, key := range keys {
		if len(key) > MaxEventDedupeKeyBytes {
			t.Fatalf("dedupe key length = %d, want <= %d", len(key), MaxEventDedupeKeyBytes)
		}
	}
}

// AppendUnauthorized must wake task-journal watchers exactly like every other
// one-tx journal writer: a denial is a journal row, and a Watch consumer that
// follows the task stream (an Await built on Watch, a ledger tailer, the
// adapter's event mirror) has to see it without polling Events().
func TestAppendUnauthorizedNotifiesWatchers(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	// Drain the replay so the channel is live before the append lands.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := s.Watch(ctx, id)
	for _, want := range []string{"SUBMITTED", "ADMITTED", "ASSIGNED"} {
		if got := (<-ch).Type; got != want {
			t.Fatalf("replayed event = %s, want %s", got, want)
		}
	}
	if err := s.AppendUnauthorized(t0, id, epoch, `{"op":"resume","caller_principal":"intruder","run_principal":"omen/a"}`); err != nil {
		t.Fatalf("append unauthorized: %v", err)
	}
	select {
	case e := <-ch:
		if e.Type != "UNAUTHORIZED" {
			t.Fatalf("followed event = %s, want UNAUTHORIZED", e.Type)
		}
		if e.Epoch != epoch {
			t.Errorf("followed event epoch = %d, want %d", e.Epoch, epoch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("UNAUTHORIZED row never arrived on the Watch channel: AppendUnauthorized did not notify")
	}
	// And the row is durably readable by a direct read, as before.
	if n := countEvents(t, s, id, "UNAUTHORIZED"); n != 1 {
		t.Fatalf("UNAUTHORIZED events = %d, want 1", n)
	}
}
