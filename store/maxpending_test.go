package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestSubmitEnforcesMaxPendingAtomicallyAndDedupeWinsWhenFull(t *testing.T) {
	s := open(t)
	one := int64(1)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxPending: &one}); err != nil {
		t.Fatal(err)
	}

	type result struct {
		id, key string
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 32)
	var wg sync.WaitGroup
	for i := range 32 {
		key := fmt.Sprintf("request-%02d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			id, _, err := s.Submit(t0, Submission{
				Queue: "batch", Capability: "test.echo", IdempotencyKey: key,
				Idempotent: true, RequestFP: []byte("fp"),
			})
			results <- result{id: id, key: key, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var winner result
	succeeded := 0
	for r := range results {
		if r.err == nil {
			succeeded++
			winner = r
			continue
		}
		var full *MaxPendingError
		if !errors.As(r.err, &full) {
			t.Fatalf("submit %s = %v, want MaxPendingError", r.key, r.err)
		}
	}
	if succeeded != 1 {
		t.Fatalf("successful submissions = %d, want exactly one", succeeded)
	}

	got, existing, err := s.Submit(t0, Submission{
		Queue: "batch", Capability: "test.echo", IdempotencyKey: winner.key,
		Idempotent: true, RequestFP: []byte("fp"),
	})
	if err != nil || !existing || got != winner.id {
		t.Fatalf("dedupe while full = id %q existing %v err %v, want %q true nil", got, existing, err, winner.id)
	}
}

func TestSubmitMaxPendingCountsEligibleAndBlockedBacklog(t *testing.T) {
	s := open(t)
	one := int64(1)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxPending: &one}); err != nil {
		t.Fatal(err)
	}

	// A task waiting for approval is still queued work and consumes the one
	// slot, even though it is not in pending/eligible admission state.
	blocked, _, err := s.Submit(t0, Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("blocked"),
		Idempotent: true, BlockReason: "APPROVAL_REQUIRED",
	})
	if err != nil {
		t.Fatalf("submit blocked: %v", err)
	}
	if got, err := s.Get(blocked); err != nil || got.State != "blocked" {
		t.Fatalf("blocked task = %+v (err %v), want blocked", got, err)
	}
	if _, _, err := s.Submit(t0, Submission{Queue: "batch", Capability: "test.echo", RequestFP: []byte("full"), Idempotent: true}); err == nil {
		t.Fatal("submit with blocked backlog succeeded past max_pending")
	} else {
		var full *MaxPendingError
		if !errors.As(err, &full) || full.Pending != 1 {
			t.Fatalf("submit with blocked backlog = %v, want MaxPendingError pending=1", err)
		}
	}

	// Approval moves it to pending and admission moves it to eligible; both
	// states remain part of the same queued-backlog bound.
	if err := s.Resume(t0, blocked); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if _, err := s.Admit(t0, blocked); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if got, err := s.Get(blocked); err != nil || got.State != "eligible" {
		t.Fatalf("eligible task = %+v (err %v), want eligible", got, err)
	}
	if _, _, err := s.Submit(t0, Submission{Queue: "batch", Capability: "test.echo", RequestFP: []byte("full-eligible"), Idempotent: true}); err == nil {
		t.Fatal("submit with eligible backlog succeeded past max_pending")
	} else {
		var full *MaxPendingError
		if !errors.As(err, &full) || full.Pending != 1 {
			t.Fatalf("submit with eligible backlog = %v, want MaxPendingError pending=1", err)
		}
	}
}
