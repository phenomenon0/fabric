package store

import (
	"context"
	"testing"
	"time"
)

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
