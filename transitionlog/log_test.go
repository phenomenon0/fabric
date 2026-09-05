package transitionlog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func barrier(id string, term, expected uint64) Record {
	return Record{Version: Version, CommandID: id, Term: term, ExpectedSequence: expected, Kind: KindTerm}
}

func transition(id string, term, expected uint64, batch string) Record {
	return Record{Version: Version, CommandID: id, Term: term, ExpectedSequence: expected, Kind: KindTransition, Batch: json.RawMessage(batch)}
}

func appendOK(t *testing.T, l Log, r Record) Receipt {
	t.Helper()
	got, err := l.Append(t.Context(), r)
	if err != nil {
		t.Fatalf("append %s: %v", r.CommandID, err)
	}
	return got
}

func conformance(t *testing.T, l Log) {
	t.Helper()
	ctx := t.Context()
	if _, err := l.Append(ctx, transition("unowned", 1, 0, `{}`)); !errors.Is(err, ErrFenced) {
		t.Fatalf("append before leadership: %v", err)
	}
	appendOK(t, l, barrier("leader-1", 1, 0))
	r := transition("submit", 1, 1, `{"id":"stable","rows":[{"b":2,"a":1}]}`)
	first := appendOK(t, l, r)
	if first.Sequence != 2 || first.Term != 1 {
		t.Fatalf("receipt: %+v", first)
	}
	r.Batch = json.RawMessage(` { "rows": [ {"a":1, "b":2} ], "id": "stable" } `)
	if again := appendOK(t, l, r); again != first {
		t.Fatalf("retry changed receipt: %+v != %+v", again, first)
	}
	r.Batch = json.RawMessage(`{"id":"different"}`)
	if _, err := l.Append(ctx, r); !errors.Is(err, ErrCommandConflict) {
		t.Fatalf("command ID conflict: %v", err)
	}
	if _, err := l.Append(ctx, transition("wrong-head", 1, 1, `{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected-sequence conflict: %v", err)
	}
	appendOK(t, l, barrier("leader-2", 2, 2))
	for _, seq := range []uint64{2, 3} {
		if _, err := l.Append(ctx, transition(fmt.Sprintf("stale-%d", seq), 1, seq, `{}`)); !errors.Is(err, ErrFenced) {
			t.Fatalf("old writer at sequence %d: %v", seq, err)
		}
	}
	if _, err := l.Append(ctx, barrier("same-term", 2, 3)); !errors.Is(err, ErrFenced) {
		t.Fatalf("reused term: %v", err)
	}
	appendOK(t, l, transition("complete", 2, 3, `{"state":"succeeded"}`))
	entries, err := l.Read(ctx, 0, MaxReadLimit)
	if err != nil || len(entries) != 4 {
		t.Fatalf("replay: %d entries, %v", len(entries), err)
	}
	// Rebuild a fresh authority from the recorded deterministic inputs.
	replayed := NewMemory()
	for _, e := range entries {
		if got := appendOK(t, replayed, e.Record); got != e.Receipt {
			t.Fatalf("replay receipt %+v != %+v", got, e.Receipt)
		}
	}
	page, err := l.Read(ctx, 2, 2)
	if err != nil || len(page) != 2 || page[0].Receipt.Sequence != 2 || page[1].Receipt.Sequence != 3 {
		t.Fatalf("page: %+v, %v", page, err)
	}
	resolved, err := l.Resolve(ctx, "submit")
	if err != nil || resolved.Receipt != first {
		t.Fatalf("resolve old-term command: %+v, %v", resolved, err)
	}
	// Callers cannot mutate the authoritative batch via a read result.
	resolved.Record.Batch[0] = 'X'
	resolved, err = l.Resolve(ctx, "submit")
	if err != nil || !json.Valid(resolved.Record.Batch) {
		t.Fatalf("read alias changed authority: %+v, %v", resolved, err)
	}
	if _, err := l.Resolve(ctx, "absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing command: %v", err)
	}
	if _, err := l.Read(ctx, 0, 0); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("unbounded read allowed: %v", err)
	}
	h, err := l.Head(ctx)
	if err != nil || h != (Head{Sequence: 4, Term: 2}) {
		t.Fatalf("head %+v, %v", h, err)
	}
}

func TestMemoryConformance(t *testing.T) { conformance(t, NewMemory()) }

func TestConcurrentConditionalAppend(t *testing.T) {
	l := NewMemory()
	appendOK(t, l, barrier("owner", 1, 0))
	const writers = 16
	var wg sync.WaitGroup
	results := make(chan error, writers)
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := l.Append(t.Context(), transition(fmt.Sprint(i), 1, 1, `{}`))
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	var successes int
	for err := range results {
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	}
	if successes != 1 {
		t.Fatalf("%d writes passed the same sequence predicate", successes)
	}
}

func TestInvalidRecordAndCancellation(t *testing.T) {
	for _, r := range []Record{
		{}, barrier("", 1, 0), barrier("zero-term", 0, 0),
		transition("bad-json", 1, 0, `{`), transition("trailing", 1, 0, `{} {}`),
		{Version: Version, CommandID: "bad-barrier", Term: 1, Kind: KindTerm, Batch: json.RawMessage(`{}`)},
		{Version: Version + 1, CommandID: "future", Term: 1, Kind: KindTerm},
	} {
		if _, _, _, err := CanonicalRecord(r); !errors.Is(err, ErrInvalidRecord) {
			t.Errorf("accepted %+v: %v", r, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l := NewMemory()
	if _, err := l.Append(ctx, barrier("cancelled", 1, 0)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	h, _ := l.Head(t.Context())
	if h.Sequence != 0 {
		t.Fatal("cancelled append changed journal")
	}
}
