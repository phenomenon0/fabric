package evidence

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// ---- FNDW11-03: durable append + in-memory apply are one atomic step ----

// Concurrent Records over one durable engine must apply to memory in exactly
// the durable sequence order: the engine lock spans append AND apply, so a
// mixed success/failure interleave cannot invert the in-memory EWMA order
// relative to the durable log. Provenance reconstruction must therefore come
// back strictly ascending, and a rebuild from the store must reproduce the
// same summary.
func TestConcurrentDurableRecordsKeepMemoryAndDurableOrder(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	ev := New(Config{Clock: clock, EvidenceStore: ds})
	keys := []Key{durableKey("provider-a", "m@1"), durableKey("provider-b", "m@1")}

	const workers = 16
	const perWorker = 4 // total 64 events, success/failure interleaved
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := keys[i%len(keys)]
			for j := 0; j < perWorker; j++ {
				kind := KindSuccess
				if (i+j)%2 == 0 {
					kind = KindFailure
				}
				lat := time.Duration((i*perWorker+j)%7) * time.Millisecond
				if _, err := ev.Record(RecordInput{Key: key, Kind: kind, Latency: lat, Pressure: 0.5}); err != nil {
					errs <- err
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Reconstruct every key over its full provenance range; memory order must
	// be strictly ascending by durable seq (no inversion), and kinds/latency
	// must match the durable rows.
	for _, key := range keys {
		prov, ok := ev.Provenance(key)
		if !ok || prov.Observations == 0 {
			t.Fatalf("no provenance for %s", key.String())
		}
		rows, err := ds.ReadEvidenceEvents(storeKeyOf(key), 0, 1000)
		if err != nil || len(rows.Events) == 0 {
			t.Fatalf("durable rows for %s = %d, %v", key.String(), len(rows.Events), err)
		}
		mem, err := ev.Reconstruct(key, prov.FromSeq, prov.ToSeq)
		if err != nil || len(mem) == 0 {
			t.Fatalf("reconstruct %s = %d, %v", key.String(), len(mem), err)
		}
		// Memory order equals durable order: seqs ascending and matching rows.
		if len(mem) != len(rows.Events) {
			t.Fatalf("key %s: memory %d events vs durable %d", key.String(), len(mem), len(rows.Events))
		}
		for i, m := range mem {
			d := rows.Events[i]
			if m.Seq != d.Seq || m.Kind.String() != d.Event.Kind || m.Latency != time.Duration(d.Event.LatencyMS)*time.Millisecond {
				t.Fatalf("key %s event %d out of order: mem %+v vs durable %+v", key.String(), i, m, d)
			}
			if i > 0 && mem[i].Seq <= mem[i-1].Seq {
				t.Fatalf("key %s memory order inverted at %d: %d after %d", key.String(), i, mem[i].Seq, mem[i-1].Seq)
			}
		}
	}

	// And a rebuild from the same store reproduces the same summary (live
	// memory == what Rebuild would produce).
	ev2 := New(Config{Clock: clock, EvidenceStore: ds})
	for _, key := range keys {
		if _, err := ev2.Rebuild(key); err != nil {
			t.Fatal(err)
		}
		a, _ := ev.Summary(key)
		b, _ := ev2.Summary(key)
		if a.TotalValid != b.TotalValid || a.Valid != b.Valid || a.FailEWMA != b.FailEWMA || a.LatencyEWMA != b.LatencyEWMA {
			t.Fatalf("key %s rebuild summary %+v != live %+v", key.String(), b, a)
		}
	}
}

// A deterministic interleave on one key: success/failure alternating across
// the durable range must produce exactly the EWMA a sequential replay yields.
func TestDurableRecordApplyOrderMatchesSequentialReplay(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	ev := New(Config{Clock: clock, EvidenceStore: ds})
	key := durableKey("provider-a", "m@1")

	// Sequential baseline: interleave 10 failures with 10 successes, one key.
	seq := New(Config{Clock: clock})
	for i := 0; i < 20; i++ {
		kind := KindSuccess
		if i%3 == 0 {
			kind = KindFailure
		}
		if _, err := ev.Record(RecordInput{Key: key, Kind: kind, Latency: time.Duration(i) * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
		if _, err := seq.Record(RecordInput{Key: key, Kind: kind, Latency: time.Duration(i) * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := ev.Summary(key)
	b, _ := seq.Summary(key)
	if a.FailEWMA != b.FailEWMA || a.LatencyEWMA != b.LatencyEWMA {
		t.Fatalf("durable summary %+v differs from sequential memory-only %+v", a, b)
	}
}

// ---- FNDW11-04: arm intent persists across restart and is surfaced ----

func armJournalPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "arm.log")
}

// An operator arm is journaled; a fresh engine over the same store reports the
// persisted arm as armed-before-restart + inactive with the re-arm note, and
// re-arming still requires a comparison window as today.
func TestArmStateSurvivesRestartAndNeedsRearm(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	journal := armJournalPath(t)

	first := New(Config{Clock: clock, EvidenceStore: ds, ArmJournal: journal})
	first.RecordComparison([]string{"a"}, []string{"a"})
	if err := first.Activate("operator -placement-evidence-activate"); err != nil {
		t.Fatal(err)
	}
	if st := first.Status(); !st.Active || !st.ArmJournaled || st.ArmedBeforeRestart {
		t.Fatalf("first status = %+v", st)
	}
	// The arm marker is on disk (caller-clock stamped).
	data, err := os.ReadFile(journal)
	if err != nil || len(data) == 0 {
		t.Fatalf("arm journal not written: %v", err)
	}

	// "Restart": a fresh engine over the same durable store + journal.
	second := New(Config{Clock: clock, EvidenceStore: ds, ArmJournal: journal})
	st := second.Status()
	if st.Active {
		t.Fatal("restarted engine must be inactive")
	}
	if !st.ArmedBeforeRestart {
		t.Fatalf("restarted engine did not surface the persisted arm: %+v", st)
	}
	if st.Note == "" || !contains(st.Note, "needs re-arm") {
		t.Fatalf("restart note = %q, want armed-before-restart/needs re-arm", st.Note)
	}
	// Explain surfaces the same note.
	var zero time.Time
	ex := second.Explain(cand(durableKey("provider-a", "m@1"), 50), zero)
	if ex.ArmNote == "" || !contains(ex.ArmNote, "needs re-arm") {
		t.Fatalf("explain arm note = %q", ex.ArmNote)
	}

	// Re-arm still needs a comparison window (compares reset on restart).
	if err := second.Activate("operator re-arm"); !errors.Is(err, ErrNoComparisonWindow) {
		t.Fatalf("re-arm before window = %v, want ErrNoComparisonWindow", err)
	}
	second.RecordComparison([]string{"a"}, []string{"a"})
	if err := second.Activate("operator re-arm"); err != nil {
		t.Fatal(err)
	}
	if st := second.Status(); !st.Active || st.Note != "" {
		t.Fatalf("status after re-arm = %+v", st)
	}
}

// A disarm persisted after a restart prevents the next engine from re-reporting
// armed-before-restart.
func TestDisarmStatePersistsAcrossRestart(t *testing.T) {
	ds := openDurable(t)
	clock, _ := durableClock(t)
	journal := armJournalPath(t)

	first := New(Config{Clock: clock, EvidenceStore: ds, ArmJournal: journal})
	first.RecordComparison([]string{"a"}, []string{"a"})
	if err := first.Activate("op"); err != nil {
		t.Fatal(err)
	}
	first.Deactivate() // operator disables before the restart
	second := New(Config{Clock: clock, EvidenceStore: ds, ArmJournal: journal})
	st := second.Status()
	if st.ArmedBeforeRestart || st.Active {
		t.Fatalf("post-disarm restart status = %+v, want clean inactive", st)
	}
}

// Without an arm journal the historical behavior holds: an arm is per-process
// and a fresh engine knows nothing about it (no persistence to rely on).
func TestNoArmJournalKeepsHistoricalInMemoryBehavior(t *testing.T) {
	ev := New(Config{})
	ev.RecordComparison([]string{"a"}, []string{"a"})
	if err := ev.Activate("op"); err != nil {
		t.Fatal(err)
	}
	if st := ev.Status(); !st.Active || st.ArmJournaled || st.ArmedBeforeRestart {
		t.Fatalf("status = %+v", st)
	}
}

func contains(s, sub string) bool { return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0) }

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
