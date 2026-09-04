package cell

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/apierror"
)

func TestRenewCannotResurrectAnExpiredLease(t *testing.T) {
	for _, advance := range []time.Duration{LeaseTTL, LeaseTTL + time.Nanosecond} {
		t.Run(advance.String(), func(t *testing.T) {
			b := inproc.New()
			now := time.Date(2026, 9, 3, 12, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			key := bus.KeyCell("home", "renew-expiry")
			l, err := Claim(t.Context(), b, key, "A", LeaseTTL, clock)
			if err != nil {
				t.Fatal(err)
			}
			before, err := b.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			now = now.Add(advance)
			if err := l.Renew(t.Context()); !errors.Is(err, apierror.ErrLeaseLost) {
				t.Fatalf("Renew at/after expiry = %v, want LEASE_LOST", err)
			}
			after, err := b.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			if after.Revision != before.Revision {
				t.Fatalf("expired Renew changed revision from %d to %d", before.Revision, after.Revision)
			}
			if _, err := Claim(t.Context(), b, key, "B", LeaseTTL, clock); err != nil {
				t.Fatalf("successor could not claim after expired Renew: %v", err)
			}
		})
	}
}

type blockingUpdateKV struct{ bus.KV }

func (k blockingUpdateKV) Update(ctx context.Context, _ string, _ []byte, _ uint64) (uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestReleaseIsBoundedWhenKVIsUnavailable(t *testing.T) {
	old := releaseTimeout
	releaseTimeout = 20 * time.Millisecond
	defer func() { releaseTimeout = old }()
	now := time.Now()
	l := &Lease{
		kv: blockingUpdateKV{}, key: "cell.home.blocked", owner: "A",
		ttl: LeaseTTL, now: time.Now, epoch: 1, rev: 1, until: now.Add(LeaseTTL),
	}
	started := time.Now()
	err := l.Release(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Release error = %v, want context deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Release blocked for %s despite bounded cleanup", elapsed)
	}
}
