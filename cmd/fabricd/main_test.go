package main

import (
	"errors"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
)

// A coordinator that exits on the first failed renewal cannot survive the bus
// hiccup §16's timing margin is there to absorb: RenewEvery is a third of
// LeaseTTL precisely so two round trips can fail while the lease is still held.
// A coordinator that exits on none of them is the split brain the epoch exists
// to prevent.
func TestOnlyALostLeaseEndsTheCoordinator(t *testing.T) {
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	held := now.Add(20 * time.Second)  // still ours
	stale := now.Add(-1 * time.Second) // ran out while we were failing to renew

	for _, c := range []struct {
		name  string
		err   error
		until time.Time
		want  bool
	}{
		{"a bus hiccup inside the lease", errors.New("nats: timeout"), held, false},
		{"a bus hiccup past the lease", errors.New("nats: timeout"), stale, true},
		{"a takeover, lease not yet expired", fabric.ErrLeaseLost, held, true},
		{"a wrapped takeover", &fabric.Error{Code: "LEASE_LOST"}, held, true},
	} {
		if got := fatal(c.err, c.until, now); got != c.want {
			t.Errorf("%s: fatal = %v, want %v", c.name, got, c.want)
		}
	}
}
