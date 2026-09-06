package evidence

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// openDurable opens a journal-backed store with the evidence_events table
// (schema rev 4), the same shape the store's own evidence tests use.
func openDurable(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	l := transitionlog.NewMemory()
	h, err := l.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, transitionlog.Record{
		Version: 1, CommandID: store.NewID(time.Now()), Term: 1,
		ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm,
	}); err != nil {
		t.Fatal(err)
	}
	s, err := store.OpenJournal(ctx, filepath.Join(t.TempDir(), "evidence.db"),
		store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func durableKey(provider, model string) Key {
	return Key{Provider: provider, Contract: Contract{Capability: "llm.generate", Model: model, Runtime: "ctx=1024"}}
}

func durableClock(t *testing.T) (func() time.Time, time.Time) {
	now := time.Unix(1_800_000_000, 0)
	return func() time.Time { return now }, now
}

// The durable path appends one typed row per Record, returns the store's
// global monotonic sequence as the cursor, and keeps the in-memory summary in
// step. NaN pressure lands as NULL and latency is whole-milliseconds.
func TestDurableAppendWritesRowsAndReturnsStoreSeq(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	ev := New(Config{Clock: clock, EvidenceStore: ds})
	keyA := durableKey("provider-a", "m@1")
	keyB := durableKey("provider-b", "m@1")

	var last uint64
	for i := 1; i <= 3; i++ {
		seq, err := ev.Record(RecordInput{Key: keyA, Kind: KindSuccess, Latency: time.Duration(i*100) * time.Millisecond, Pressure: 0.5})
		if err != nil || seq != uint64(2*i-1) {
			t.Fatalf("keyA record %d seq = %d, %v", i, seq, err)
		}
		last = seq
		seq, err = ev.Record(RecordInput{Key: keyB, Kind: KindFailure, Latency: 10 * time.Millisecond, Code: "http_5xx"})
		if err != nil || seq != uint64(2*i) {
			t.Fatalf("keyB record %d seq = %d, %v", i, seq, err)
		}
		last = seq
	}
	if head, err := ds.EvidenceHead(nil); err != nil || head != last {
		t.Fatalf("durable head = %d err %v, want %d", head, err, last)
	}
	// Cancel events (no pressure -> NULL) ride the same table.
	seq, err := ev.Record(RecordInput{Key: keyA, Kind: KindUserCancel, Latency: 0, Pressure: math.NaN(), Code: "user_cancel"})
	if err != nil || seq != last+1 {
		t.Fatalf("cancel seq = %d, %v", seq, err)
	}

	page, err := ds.ReadEvidenceEvents(storeKeyOf(keyA), 0, 100)
	if err != nil || len(page.Events) != 4 {
		t.Fatalf("keyA rows = %d err %v", len(page.Events), err)
	}
	for i, se := range page.Events {
		if se.Event.Key.Provider != "provider-a" || se.Event.Key.Model != "m@1" {
			t.Fatalf("row %d key = %+v", i, se.Event.Key)
		}
		if se.Event.PolicyVersion != 1 {
			t.Fatalf("row %d policy = %d", i, se.Event.PolicyVersion)
		}
	}
	// First success carried pressure 0.5; the cancel row has NULL pressure.
	if page.Events[0].Event.Pressure == nil || *page.Events[0].Event.Pressure != 0.5 {
		t.Fatalf("pressure on first row = %v", page.Events[0].Event.Pressure)
	}
	if page.Events[1].Event.Pressure == nil || *page.Events[1].Event.Pressure != 0.5 {
		t.Fatalf("pressure on second row = %v", page.Events[1].Event.Pressure)
	}
	if page.Events[3].Event.Pressure != nil {
		t.Fatalf("cancel row pressure = %v, want NULL", page.Events[3].Event.Pressure)
	}
	if page.Events[1].Event.LatencyMS != 200 || page.Events[3].Event.LatencyMS != 0 {
		t.Fatalf("latency rows = %d, %d", page.Events[1].Event.LatencyMS, page.Events[3].Event.LatencyMS)
	}
	if page.Events[3].Event.Kind != "user_cancel" {
		t.Fatalf("cancel kind = %q", page.Events[3].Event.Kind)
	}
	// In-memory view agrees: keyA has 3 valid outcomes + 1 cancel.
	sum, ok := ev.Summary(keyA)
	if !ok || sum.TotalValid != 3 || sum.UserCancel != 1 {
		t.Fatalf("summary = %+v ok=%v", sum, ok)
	}
}

// Rebuild after a restart reproduces the pre-restart state exactly: same
// adjustments, same Explain, and the provenance cursors still reconstruct the
// same raw event sequence.
func TestRebuildAfterRestartMatchesPreRestartState(t *testing.T) {
	ds := openDurable(t)
	clock, now := durableClock(t)
	key := durableKey("http://llama-swap:8080", "m@1")

	before := New(Config{Clock: clock, EvidenceStore: ds})
	// 23 valid outcomes (mix of failures) + 2 user cancels, with pressure on
	// some rows and whole-ms latency.
	for i := 0; i < 25; i++ {
		kind := KindSuccess
		if i%5 == 3 {
			kind = KindFailure
		}
		lat := time.Duration(100+i) * time.Millisecond
		if kind == KindFailure {
			lat = 0
		}
		if i == 24 {
			kind = KindUserCancel
		}
		pres := 0.4 + float64(i%3)*0.1
		if kind == KindUserCancel {
			pres = math.NaN()
		}
		if _, err := before.Record(RecordInput{Key: key, Kind: kind, Latency: lat, Pressure: pres}); err != nil {
			t.Fatal(err)
		}
	}
	recBefore := before.Recommend([]Candidate{cand(key, 70)}, now)[0]
	exBefore := before.Explain(cand(key, 70), now)

	// "Restart": drop the in-memory engine, rebuild a fresh one from the same
	// store for the key the caller tracks.
	after := New(Config{Clock: clock, EvidenceStore: ds})
	if n, err := after.Rebuild(key); err != nil || n != 25 {
		t.Fatalf("rebuild = %d events, %v", n, err)
	}
	if n, err := after.Rebuild(key); err != nil || n != 25 {
		t.Fatalf("rebuild is not idempotent: %d events, %v", n, err)
	}

	sb, okB := before.Summary(key)
	sa, okA := after.Summary(key)
	if !okB || !okA {
		t.Fatal("summary missing")
	}
	if sa.TotalValid != sb.TotalValid || sa.Valid != sb.Valid || sa.UserCancel != sb.UserCancel ||
		sa.FirstSeq != sb.FirstSeq || sa.LastSeq != sb.LastSeq || !sa.LatestAt.Equal(sb.LatestAt) {
		t.Fatalf("summary after restart = %+v, before = %+v", sa, sb)
	}
	if math.Abs(sa.FailEWMA-sb.FailEWMA) > 1e-9 || sa.LatencyEWMA != sb.LatencyEWMA {
		t.Fatalf("EWMA after restart = fail %v lat %v; before fail %v lat %v",
			sa.FailEWMA, sa.LatencyEWMA, sb.FailEWMA, sb.LatencyEWMA)
	}

	recAfter := after.Recommend([]Candidate{cand(key, 70)}, now)[0]
	exAfter := after.Explain(cand(key, 70), now)
	if recAfter.Adjustment != recBefore.Adjustment || recAfter.Score != recBefore.Score ||
		recAfter.Guardrail != recBefore.Guardrail || recAfter.SampleCount != recBefore.SampleCount ||
		recAfter.Provenance.FromSeq != recBefore.Provenance.FromSeq || recAfter.Provenance.ToSeq != recBefore.Provenance.ToSeq {
		t.Fatalf("recommendation after restart = %+v, before = %+v", recAfter, recBefore)
	}
	if exAfter.Adjustment != exBefore.Adjustment || exAfter.Score != exBefore.Score ||
		exAfter.Note != exBefore.Note || exAfter.FailEWMA != exBefore.FailEWMA {
		t.Fatalf("explain after restart = %+v, before = %+v", exAfter, exBefore)
	}
	// Provenance reconstruction replays identically from the rebuilt engine.
	reA, err := after.Reconstruct(key, recAfter.Provenance.FromSeq, recAfter.Provenance.ToSeq)
	if err != nil {
		t.Fatal(err)
	}
	reB, err := before.Reconstruct(key, recBefore.Provenance.FromSeq, recBefore.Provenance.ToSeq)
	if err != nil {
		t.Fatal(err)
	}
	if len(reA) != len(reB) {
		t.Fatalf("reconstructed lengths differ: %d vs %d", len(reA), len(reB))
	}
	for i := range reA {
		if reA[i].Seq != reB[i].Seq || reA[i].Kind != reB[i].Kind || reA[i].Latency != reB[i].Latency ||
			reA[i].Code != reB[i].Code || !reA[i].At.Equal(reB[i].At) {
			t.Fatalf("reconstructed event %d differs: %+v vs %+v", i, reA[i], reB[i])
		}
	}
}

// A failed durable append fails the Record loudly and leaves the in-memory
// state untouched: memory is never ahead of the durable log.
func TestDurableAppendFailureLeavesMemoryUntouched(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	ev := New(Config{Clock: clock, EvidenceStore: ds})
	key := durableKey("provider-a", "m@1")
	if _, err := ev.Record(RecordInput{Key: key, Kind: KindSuccess, Latency: 100 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if got := len(ev.Keys()); got != 1 {
		t.Fatalf("keys = %d", got)
	}

	// Simulate a backend outage: the store is closed, so the next append
	// fails. The engine must surface it and record nothing in memory.
	if err := ds.Close(); err != nil {
		t.Fatal(err)
	}
	other := durableKey("provider-b", "m@1")
	_, err := ev.Record(RecordInput{Key: other, Kind: KindFailure, Latency: 5 * time.Millisecond})
	if err == nil {
		t.Fatal("durable append succeeded against a closed store")
	}
	// The failure is surfaced loudly and names the durable append; it is never
	// swallowed into a silent in-memory-only record.
	if !strings.Contains(err.Error(), "durable append failed") {
		t.Fatalf("durable failure not surfaced loudly: %v", err)
	}
	if got := len(ev.Keys()); got != 1 {
		t.Fatalf("failed append mutated memory: keys = %d, want 1", got)
	}
	if _, ok := ev.Summary(other); ok {
		t.Fatal("failed append created an in-memory bucket")
	}
	if sum, ok := ev.Summary(key); !ok || sum.TotalValid != 1 {
		t.Fatalf("original bucket disturbed: %+v ok=%v", sum, ok)
	}
}

// Rebuild without a durable backend is refused.
func TestRebuildWithoutBackendIsRefused(t *testing.T) {
	ev := New(Config{})
	if _, err := ev.Rebuild(testKey("m@1")); !errors.Is(err, ErrNoDurableBackend) {
		t.Fatalf("rebuild without backend = %v, want ErrNoDurableBackend", err)
	}
}
