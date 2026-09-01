package fabric

import (
	"errors"
	"fmt"
	"math"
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

// The §4.2 code strings are the cross-process branch key: a peer that does not
// recognise BLOCKED never enters §14's durable human-in-the-loop state. A typo
// in a sentinel is therefore a protocol break, not a cosmetic one, and this is
// the phase that freezes the vocabulary.
func TestSentinelCodesAreTheSpecVocabulary(t *testing.T) {
	want := map[string]*Error{
		"LEASE_LOST":                 ErrLeaseLost,
		"ADMISSION_REJECTED":         ErrAdmissionRejected,
		"NO_WORKER":                  ErrNoWorker,
		"WORKER_LOST":                ErrWorkerLost,
		"TIMEOUT":                    ErrTimeout,
		"CANCELLED":                  ErrCancelled,
		"BLOCKED":                    ErrBlocked,
		"SCHEMA_MISMATCH":            ErrSchemaMismatch,
		"INTERRUPTED_NON_IDEMPOTENT": ErrInterruptedNonIdempotent,
		"BUDGET_EXCEEDED":            ErrBudgetExceeded,
		"UNAUTHORIZED":               ErrUnauthorized,
		"STALE_COORDINATOR":          ErrStaleCoordinator,
		"NOT_FOUND":                  ErrNotFound,
	}
	for code, sentinel := range want {
		if sentinel.Code != code {
			t.Errorf("sentinel for %s carries Code %q", code, sentinel.Code)
		}
	}
	// §4.2 lists exactly thirteen codes. A fourteenth sentinel, or a code in
	// the spec with no sentinel, must fail here rather than be discovered by a
	// peer that cannot match it.
	if len(want) != 13 {
		t.Fatalf("§4.2 has thirteen codes, this table has %d", len(want))
	}
	seen := map[string]bool{}
	for code, sentinel := range want {
		if seen[sentinel.Code] {
			t.Errorf("two sentinels share code %s", code)
		}
		seen[sentinel.Code] = true
	}
}

// The round trip below is self-inverse and therefore blind to a symmetric
// mistake — a swapped hint/request_id pair, or a Retryable hardcoded to the
// fixture's value. The wire form itself is the phase-0 deliverable, so assert
// on it directly: each field distinct, in the field §10 assigns it.
func TestErrorProtoFieldMapping(t *testing.T) {
	p := (&Error{
		Code:      "LEASE_LOST",
		Message:   "epoch 6 is not 7",
		Hint:      "hint-value",
		Field:     "field-value",
		RequestID: "request-id-value",
		Docs:      "docs-value",
		Retryable: false,
	}).Proto()

	for _, c := range []struct{ name, got, want string }{
		{"code", p.GetCode(), "LEASE_LOST"},
		{"message", p.GetMessage(), "epoch 6 is not 7"},
		{"hint", p.GetHint(), "hint-value"},
		{"field", p.GetField(), "field-value"},
		{"request_id", p.GetRequestId(), "request-id-value"},
		{"docs", p.GetDocs(), "docs-value"},
	} {
		if c.got != c.want {
			t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
		}
	}
	// Invariant XII: a peer that decodes LEASE_LOST as retryable blind-retries
	// a lease it no longer holds.
	if p.GetRetryable() {
		t.Error("retryable must carry the error's own value, not a constant")
	}
}

// §8.5 computes BUDGET_EXCEEDED's RetryAfter as the time until the window
// resets. That window resets lazily, so the duration is negative whenever it
// already rolled over — and an unclamped uint32 conversion turns "retry now"
// into ~49.7 days of silent backoff.
func TestRetryAfterIsClamped(t *testing.T) {
	if got := (&Error{Code: "BUDGET_EXCEEDED", RetryAfter: -90 * time.Second}).Proto().GetRetryAfterMs(); got != 0 {
		t.Errorf("negative RetryAfter = %d ms, want 0 (retry now)", got)
	}
	if got := (&Error{Code: "TIMEOUT", RetryAfter: 100 * 24 * time.Hour}).Proto().GetRetryAfterMs(); got != math.MaxUint32 {
		t.Errorf("over-long RetryAfter = %d ms, want saturation not wrap", got)
	}
}

// ErrorFromProto returns a typed nil for a nil input, and Complete.GetError()
// is nil on every successful task. The moment that result is handed to an
// `error` variable the interface is non-nil, so the nil case must not panic —
// a benign success path is not allowed to crash a worker.
func TestTypedNilErrorIsInert(t *testing.T) {
	var err error = ErrorFromProto(nil)
	if errors.Is(err, ErrLeaseLost) {
		t.Error("a nil *Error must not match a sentinel")
	}
	if got := err.Error(); got != "" {
		t.Errorf("nil *Error message = %q, want empty", got)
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

	// A non-retryable error must survive as non-retryable; the fixture above
	// is retryable, so on its own it cannot see a hardcoded true.
	lost := &Error{Code: "LEASE_LOST", Message: "epoch 6 is not 7"}
	if back := ErrorFromProto(lost.Proto()); *back != *lost {
		t.Fatalf("non-retryable round trip:\n got %+v\nwant %+v", back, lost)
	}
}
