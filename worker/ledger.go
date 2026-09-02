package worker

import (
	"sync"

	"github.com/phenomenon0/fabric/internal/res"
)

// Ledger is §8.3: what this worker has actually promised. free = total − Σ held.
//
// It is authoritative over the coordinator's view, which may be a heartbeat
// stale, and that is why the ACK is the reservation (Invariant II): the
// coordinator proposes, this ledger decides.
type Ledger struct {
	mu    sync.Mutex
	total map[string]int64
	held  map[string]map[string]int64
}

func NewLedger(total map[string]int64) *Ledger {
	t := map[string]int64{}
	for k, v := range total {
		t[k] = v
	}
	return &Ledger{total: t, held: map[string]map[string]int64{}}
}

// Reserve takes capacity for a task, or reports that there is none. A task
// already held is refused rather than double-charged: a redelivered Assign
// must not spend the resource twice.
func (l *Ledger) Reserve(task string, want map[string]int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, dup := l.held[task]; dup {
		return false
	}
	if !res.Fits(l.free(), want) {
		return false
	}
	w := map[string]int64{}
	for k, v := range want {
		w[k] = v
	}
	l.held[task] = w
	return true
}

// Release is idempotent: it is called on completion and again when a lost
// lease aborts the same task, and those two can race.
func (l *Ledger) Release(task string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.held, task)
}

func (l *Ledger) Free() map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.free()
}

func (l *Ledger) free() map[string]int64 {
	f := map[string]int64{}
	for k, v := range l.total {
		f[k] = v
	}
	for _, h := range l.held {
		for k, v := range h {
			f[k] -= v
		}
	}
	return f
}

// Held is the number of tasks this worker is holding capacity for.
func (l *Ledger) Held() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.held)
}
