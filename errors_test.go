package fabric

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// The whole point of §4.2 is that callers branch on the code, never on the
// prose. A LEASE_LOST raised by the store with a row-specific message must
// still be recognised by errors.Is against the sentinel.
func TestErrorsIsMatchesOnCodeNotMessage(t *testing.T) {
	got := &Error{
		Code:      "LEASE_LOST",
		Message:   "task 01J2 held by omen/9f3 at epoch 7, you are epoch 6",
		RequestID: "req-1",
		Hint:      "re-acquire before completing",
	}
	if !errors.Is(got, ErrLeaseLost) {
		t.Fatal("errors.Is must match on Code alone")
	}
	if errors.Is(got, ErrWorkerLost) {
		t.Fatal("a different code must not match")
	}
	// Codes travel wrapped through the call stack.
	if !errors.Is(fmt.Errorf("complete task: %w", got), ErrLeaseLost) {
		t.Fatal("errors.Is must see through wrapping")
	}
	// A plain error is not a fabric.Error.
	if errors.Is(errors.New("LEASE_LOST"), ErrLeaseLost) {
		t.Fatal("a bare error must not impersonate a code")
	}
}

func TestErrorMessage(t *testing.T) {
	if got := ErrNoWorker.Error(); got != "NO_WORKER" {
		t.Errorf("bare sentinel = %q", got)
	}
	if got := (&Error{Code: "TIMEOUT", Message: "no reply in 30s"}).Error(); got != "TIMEOUT: no reply in 30s" {
		t.Errorf("Error() = %q", got)
	}
}

// The sentinels encode retry policy, which the reaper reads (§5).
func TestSentinelRetryability(t *testing.T) {
	for _, e := range []*Error{ErrAdmissionRejected, ErrNoWorker, ErrWorkerLost, ErrTimeout, ErrBudgetExceeded} {
		if !e.Retryable {
			t.Errorf("%s must be retryable", e.Code)
		}
	}
	// Invariant XII: a lost lease or a rejected principal is never blind-retried.
	for _, e := range []*Error{ErrLeaseLost, ErrUnauthorized, ErrStaleCoordinator, ErrNotFound, ErrBlocked} {
		if e.Retryable {
			t.Errorf("%s must not be retryable", e.Code)
		}
	}
}

func TestErrorProtoRoundTrip(t *testing.T) {
	want := &Error{
		Code:       "BUDGET_EXCEEDED",
		Message:    "queue batch is 1200 micro-USD over",
		Hint:       "wait for the window to reset",
		Field:      "max_cost",
		RequestID:  "01J2XY",
		Retryable:  true,
		RetryAfter: 90 * time.Second,
		Docs:       "BLUEPRINT.md#85-cost",
	}
	got := ErrorFromProto(want.Proto())
	if *got != *want {
		t.Fatalf("round trip lost data:\n got %+v\nwant %+v", got, want)
	}
	// The wire carries a code, so the far side can still branch on it.
	if !errors.Is(got, ErrBudgetExceeded) {
		t.Fatal("a decoded error must match its sentinel")
	}
	if ErrorFromProto(nil) != nil || (*Error)(nil).Proto() != nil {
		t.Fatal("nil must survive both directions")
	}
}
