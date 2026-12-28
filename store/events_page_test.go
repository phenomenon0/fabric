package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestWatchDrainsMoreThanOneBoundedPage(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	const extra = DefaultEventPageLimit + 17
	for i := 0; i < extra; i++ {
		key := fmt.Sprintf("watch-page:%04d", i+1)
		if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "RUN_EVENT", `{}`, key); err != nil {
			t.Fatal(err)
		}
	}
	want, err := s.Events(id, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ch := s.Watch(ctx, id)
	for i := range want {
		select {
		case got, ok := <-ch:
			if !ok {
				t.Fatalf("watch closed after %d of %d rows", i, len(want))
			}
			if got.Seq != want[i].Seq {
				t.Fatalf("row %d seq = %d, want %d", i, got.Seq, want[i].Seq)
			}
		case <-ctx.Done():
			t.Fatalf("watch stalled after %d of %d rows: %v", i, len(want), ctx.Err())
		}
	}
}

func TestEventsPageHasBoundedContinuation(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "RUN_EVENT", `{"n":`+string(rune('0'+i))+`}`, "page:"+string(rune('0'+i))); err != nil {
			t.Fatal(err)
		}
	}
	first, err := s.EventsPage(id, 0, 2, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 2 || !first.More || first.NextSeq == 0 {
		t.Fatalf("first page = %+v, want two rows and a continuation", first)
	}
	second, err := s.EventsPage(id, first.NextSeq, 16, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Events) == 0 || second.Events[0].Seq <= first.NextSeq {
		t.Fatalf("second page did not continue after %d: %+v", first.NextSeq, second)
	}
	if _, err := s.EventsPage(id, 0, 1, 8); !errors.Is(err, ErrEventPayloadTooLarge) {
		t.Fatalf("tiny byte budget = %v, want ErrEventPayloadTooLarge", err)
	}
}

func TestEventsPageRejectsOversizedFirstPayload(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AppendRunEvent(t0, id, epoch, "omen/a", "RUN_EVENT", strings.Repeat("x", 512), "large"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EventsPage(id, 3, 1, 64); !errors.Is(err, ErrEventPayloadTooLarge) {
		t.Fatalf("oversized row = %v, want ErrEventPayloadTooLarge", err)
	}
}

func TestAppendEventRejectsPayloadThatBelongsInCAS(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	err = s.AppendRunEvent(t0, id, epoch, "omen/a", "RUN_EVENT", strings.Repeat("x", MaxEventPayloadBytes+1), "oversize")
	if !errors.Is(err, ErrEventPayloadTooLarge) {
		t.Fatalf("oversized append = %v, want ErrEventPayloadTooLarge", err)
	}
}
