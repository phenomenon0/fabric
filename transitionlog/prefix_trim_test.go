package transitionlog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// fakeSpan models one JetStream journal stream with an in-memory message set
// whose prefix may be trimmed (FirstSeq > 1) between calls. Retained messages
// keep their original absolute sequences, exactly as a real JetStream stream
// does when its head is purged after a verified checkpoint. All access is
// mutex-guarded so concurrent trim/read activity has a single consistent view.
type fakeSpan struct {
	mu       sync.Mutex
	cfg      jetstream.StreamConfig
	first    uint64
	last     uint64
	messages map[uint64]fakeMsg
}

type fakeMsg struct {
	subject string
	data    []byte
}

func newFakeSpan(cfg Config) (*fakeSpan, *NATS) {
	f := &fakeSpan{cfg: streamConfig(cfg), messages: map[uint64]fakeMsg{}}
	l := &NATS{
		cfg: cfg,
		info: func(context.Context) (*jetstream.StreamInfo, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			state := jetstream.StreamState{
				FirstSeq: f.first,
				LastSeq:  f.last,
				Msgs:     uint64(len(f.messages)),
			}
			return &jetstream.StreamInfo{Config: f.cfg, State: state}, nil
		},
		getMsg: func(_ context.Context, seq uint64) (*jetstream.RawStreamMsg, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			m, ok := f.messages[seq]
			if !ok {
				return nil, jetstream.ErrMsgNotFound
			}
			return &jetstream.RawStreamMsg{Subject: m.subject, Data: m.data, Sequence: seq}, nil
		},
	}
	return f, l
}

// append stores one canonical record at ExpectedSequence+1.
func (f *fakeSpan) append(l *NATS, r Record) error {
	_, data, _, err := CanonicalRecord(r)
	if err != nil {
		return err
	}
	seq := r.ExpectedSequence + 1
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.last != 0 && seq != f.last+1 {
		return fmt.Errorf("fake span: non-contiguous append at %d after %d", seq, f.last)
	}
	f.messages[seq] = fakeMsg{subject: l.subject(r.CommandID), data: data}
	if f.last == 0 {
		f.first = seq
	}
	f.last = seq
	return nil
}

// trim removes every message with sequence < keep, advancing FirstSeq.
func (f *fakeSpan) trim(keep uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for seq := range f.messages {
		if seq < keep {
			delete(f.messages, seq)
		}
	}
	if len(f.messages) == 0 {
		f.first, f.last = 0, 0
		return nil
	}
	first, last := f.last, f.first
	for seq := range f.messages {
		if seq < first {
			first = seq
		}
		if seq > last {
			last = seq
		}
	}
	f.first, f.last = first, last
	return nil
}

// removeOne deletes a single retained message to model an internal hole.
func (f *fakeSpan) removeOne(seq uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.messages, seq)
	return nil
}

func fakeConfig() Config {
	return Config{Stream: "TRIM", SubjectPrefix: "journal.TRIM", SyncAlwaysAttested: true}
}

func fillSpan(t *testing.T, f *fakeSpan, l *NATS, n int) {
	t.Helper()
	if err := f.append(l, barrier("trim-barrier", 2, 0)); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= n; i++ {
		if err := f.append(l, transition(fmt.Sprintf("trim-%d", i), 2, uint64(i-1), `{"i":`+fmt.Sprint(i)+`}`)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNATSPrefixTrimmedReadReturnsOnlyRetainedWithCorrectMapping(t *testing.T) {
	f, l := newFakeSpan(fakeConfig())
	fillSpan(t, f, l, 12)
	before, err := l.Read(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 12 || before[0].Receipt.Sequence != 1 || before[11].Receipt.Sequence != 12 {
		t.Fatalf("untrimmed read: %d entries starting at %d", len(before), before[0].Receipt.Sequence)
	}
	if err := f.trim(7); err != nil { // a verified checkpoint at 6 lets the operator trim 1..6
		t.Fatal(err)
	}
	head, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if head.Sequence != 12 || head.Term != 2 {
		t.Fatalf("head after prefix trim = %+v, want seq 12 term 2", head)
	}
	// Reads that start inside the retained span are unchanged vs pre-trim.
	kept, err := l.Read(t.Context(), 7, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(kept) != 6 || kept[0].Receipt.Sequence != 7 || kept[5].Receipt.Sequence != 12 {
		t.Fatalf("post-trim read from 7 = %d entries %d..%d", len(kept), kept[0].Receipt.Sequence, kept[len(kept)-1].Receipt.Sequence)
	}
	if !reflect.DeepEqual(kept, before[6:]) {
		t.Fatal("post-trim read differs from the same range read before the trim")
	}
	// An exact read starting before the retained window is refused, not
	// silently clamped: the requested sequences no longer exist.
	if _, err := l.Read(t.Context(), 1, 100); !errors.Is(err, ErrJournalTrimmed) {
		t.Fatalf("read from 1 after trim = %v, want ErrJournalTrimmed", err)
	}
	if _, err := l.Read(t.Context(), 6, 100); !errors.Is(err, ErrJournalTrimmed) {
		t.Fatalf("read from 6 (one before FirstSeq) = %v, want ErrJournalTrimmed", err)
	}
	// A read from 0 ("from the beginning") returns what is retained, with its
	// original absolute sequence mapping intact.
	fromStart, err := l.Read(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(fromStart) != 6 || fromStart[0].Receipt.Sequence != 7 || fromStart[5].Receipt.Sequence != 12 {
		t.Fatalf("read from 0 after trim = %d entries %d..%d, want retained 7..12", len(fromStart), fromStart[0].Receipt.Sequence, fromStart[len(fromStart)-1].Receipt.Sequence)
	}
	mid, err := l.Read(t.Context(), 9, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(mid) != 2 || mid[0].Receipt.Sequence != 9 || mid[1].Receipt.Sequence != 10 {
		t.Fatalf("bounded mid-span read = %+v", mid)
	}
	past, err := l.Read(t.Context(), 13, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(past) != 0 {
		t.Fatalf("read past the head returned %d entries", len(past))
	}
}

func TestNATSReadRejectsHolesInsideRetainedSpan(t *testing.T) {
	f, l := newFakeSpan(fakeConfig())
	fillSpan(t, f, l, 8)
	if err := f.removeOne(4); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Head(t.Context()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("head with an internal hole = %v, want ErrCorrupt", err)
	}
	if _, err := l.Read(t.Context(), 1, 100); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("read with an internal hole = %v, want ErrCorrupt", err)
	}
	// A hole after a legitimate prefix trim is equally corrupt.
	if err := f.trim(6); err != nil {
		t.Fatal(err)
	}
	if err := f.removeOne(7); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Head(t.Context()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("head with a post-trim hole = %v, want ErrCorrupt", err)
	}
}

func TestNATSPrefixTrimConcurrentReadAndTrimSafety(t *testing.T) {
	f, l := newFakeSpan(fakeConfig())
	fillSpan(t, f, l, 40)
	stop := make(chan struct{})
	done := make(chan struct{})
	// A trimmer advances the retained prefix while readers hammer Head/Read.
	go func() {
		defer close(done)
		keep := uint64(2)
		for {
			select {
			case <-stop:
				return
			default:
			}
			keep++
			if keep > 36 {
				keep = 2
			}
			if err := f.trim(keep); err != nil {
				panic(err)
			}
		}
	}()
	var wg sync.WaitGroup
	failures := make(chan string, 64)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				head, err := l.Head(t.Context())
				if err != nil {
					continue // a trim can land between info and fetch; explicit errors are fine
				}
				if head.Sequence < 2 || head.Sequence > 40 {
					failures <- fmt.Sprintf("head sequence out of range: %+v", head)
					return
				}
				entries, err := l.Read(t.Context(), 1, 100)
				if err != nil {
					continue
				}
				// A successful read must be contiguous with ascending absolute
				// sequences — never a silently wrong slice.
				for j := 1; j < len(entries); j++ {
					if entries[j].Receipt.Sequence != entries[j-1].Receipt.Sequence+1 {
						failures <- fmt.Sprintf("read returned non-contiguous sequences: %d then %d", entries[j-1].Receipt.Sequence, entries[j].Receipt.Sequence)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-done
	close(failures)
	for msg := range failures {
		t.Fatal(msg)
	}
	// After the trimmer stops, the journal is fully consistent again.
	head, err := l.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if head.Sequence != 40 {
		t.Fatalf("head after concurrent trim/read = %d, want 40", head.Sequence)
	}
	entries, err := l.Read(t.Context(), 0, 100) // from 0 = as much as is retained
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 || entries[0].Receipt.Sequence < 2 {
		t.Fatalf("final retained read empty or starts before the trim: %+v", entries)
	}
	for j := 1; j < len(entries); j++ {
		if entries[j].Receipt.Sequence != entries[j-1].Receipt.Sequence+1 {
			t.Fatalf("final read non-contiguous: %d then %d", entries[j-1].Receipt.Sequence, entries[j].Receipt.Sequence)
		}
	}
}
