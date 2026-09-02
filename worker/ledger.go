package worker

import (
	"errors"
	"fmt"
	"sync"

	"github.com/phenomenon0/fabric/internal/res"
)

// The two reasons a Reserve is refused. They are distinct because they mean
// opposite things about the coordinator's view: ErrAlreadyHeld is a redelivery
// of work this worker is already doing, ErrNoCapacity is a placement decided
// against a ledger that was a heartbeat stale (§8.3). One bool could not tell
// an operator — or a test — which of the two just happened.
var (
	ErrAlreadyHeld = errors.New("fabric/worker: task already holds a reservation")
	ErrNoCapacity  = errors.New("fabric/worker: insufficient free resources")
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

// Reserve takes capacity for a task, or says why it cannot. A task already held
// is refused rather than double-charged: a redelivered Assign must not spend
// the resource twice.
func (l *Ledger) Reserve(task string, want map[string]int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, dup := l.held[task]; dup {
		return fmt.Errorf("%w: %s", ErrAlreadyHeld, task)
	}
	if free := l.free(); !res.Fits(free, want) {
		return fmt.Errorf("%w: want %v, free %v", ErrNoCapacity, want, free)
	}
	w := map[string]int64{}
	for k, v := range want {
		w[k] = v
	}
	l.held[task] = w
	return nil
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
