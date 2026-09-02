package worker

import (
	"errors"
	"testing"
)

// §8.3: free = total − Σ held, and the ledger is what actually decides an
// Assign. The two refusals are kept apart because they mean opposite things to
// the coordinator: a duplicate is work it already placed here, no-capacity is a
// placement made against a view that was a heartbeat stale.
func TestLedgerRefusesForDistinguishableReasons(t *testing.T) {
	l := NewLedger(map[string]int64{"cpu_milli": 2000, "vram_bytes": 100})

	if err := l.Reserve("A", map[string]int64{"cpu_milli": 1500}); err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	if free := l.Free()["cpu_milli"]; free != 500 {
		t.Fatalf("free cpu_milli = %d, want 500", free)
	}

	// A redelivered Assign must not charge the resource twice.
	err := l.Reserve("A", map[string]int64{"cpu_milli": 1})
	if !errors.Is(err, ErrAlreadyHeld) {
		t.Errorf("re-reserving a held task: %v, want ErrAlreadyHeld", err)
	}
	if free := l.Free()["cpu_milli"]; free != 500 {
		t.Errorf("free cpu_milli = %d after a refused duplicate, want 500: a refusal "+
			"must not move the ledger", free)
	}

	// One unit over is over: Fits is not a hint.
	err = l.Reserve("B", map[string]int64{"cpu_milli": 501})
	if !errors.Is(err, ErrNoCapacity) {
		t.Errorf("reserving past total: %v, want ErrNoCapacity", err)
	}
	// A dimension the task asks for and this worker does not have at all.
	if err := l.Reserve("B", map[string]int64{"disk_bytes": 1}); !errors.Is(err, ErrNoCapacity) {
		t.Errorf("reserving an unknown resource: %v, want ErrNoCapacity", err)
	}
	if err := l.Reserve("B", map[string]int64{"cpu_milli": 500}); err != nil {
		t.Errorf("reserving exactly the remainder: %v, want it to fit", err)
	}
	if l.Held() != 2 {
		t.Errorf("held = %d, want 2", l.Held())
	}
}

// Release runs twice for the same task whenever a lost lease aborts an attempt
// that is also finishing on its own. The second call must not credit the
// capacity back a second time, or a worker that loses a lease near completion
// slowly invents resources it does not have.
func TestReleaseIsIdempotent(t *testing.T) {
	l := NewLedger(map[string]int64{"cpu_milli": 1000})
	if err := l.Reserve("A", map[string]int64{"cpu_milli": 400}); err != nil {
		t.Fatal(err)
	}
	l.Release("A")
	l.Release("A")
	l.Release("never-held")
	if free := l.Free()["cpu_milli"]; free != 1000 {
		t.Errorf("free cpu_milli = %d after repeated releases, want 1000", free)
	}
	if l.Held() != 0 {
		t.Errorf("held = %d, want 0", l.Held())
	}
}
