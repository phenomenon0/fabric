package fabric

import (
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Error is the one error vocabulary, adopted verbatim from DeepData's
// internal/apierror (BLUEPRINT §4.2). It is both the Go error and the wire
// error, so Invariant VIII holds: a remote failure is never a bare
// "context deadline exceeded" — it says TIMEOUT, or NO_WORKER, or LEASE_LOST.
type Error struct {
	Code       string
	Message    string
	Hint       string
	Field      string
	RequestID  string
	Retryable  bool
	RetryAfter time.Duration
	Docs       string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Is matches on Code alone, so errors.Is(err, ErrLeaseLost) is true for any
// LEASE_LOST however it was worded, wherever it was raised, and whatever
// Hint/RequestID a particular occurrence carried.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}

var (
	ErrLeaseLost                = &Error{Code: "LEASE_LOST"}
	ErrAdmissionRejected        = &Error{Code: "ADMISSION_REJECTED", Retryable: true}
	ErrNoWorker                 = &Error{Code: "NO_WORKER", Retryable: true}
	ErrWorkerLost               = &Error{Code: "WORKER_LOST", Retryable: true}
	ErrTimeout                  = &Error{Code: "TIMEOUT", Retryable: true}
	ErrCancelled                = &Error{Code: "CANCELLED"}
	ErrBlocked                  = &Error{Code: "BLOCKED"} // awaiting approval or human review
	ErrSchemaMismatch           = &Error{Code: "SCHEMA_MISMATCH"}
	ErrInterruptedNonIdempotent = &Error{Code: "INTERRUPTED_NON_IDEMPOTENT"}
	ErrBudgetExceeded           = &Error{Code: "BUDGET_EXCEEDED", Retryable: true} // §8.5; RetryAfter = window reset
	ErrUnauthorized             = &Error{Code: "UNAUTHORIZED"}                     // §9.4; principal != claimed worker_id
	ErrStaleCoordinator         = &Error{Code: "STALE_COORDINATOR"}                // §13.1; a higher coord_epoch was seen
	ErrNotFound                 = &Error{Code: "NOT_FOUND"}                        // task unknown to this coordinator
)

// Proto converts to the wire form. RetryAfter is truncated to milliseconds,
// which is the wire's resolution (§10 Error.retry_after_ms).
func (e *Error) Proto() *fabricv0.Error {
	if e == nil {
		return nil
	}
	return fabricv0.Error_builder{
		Code:         e.Code,
		Message:      e.Message,
		Hint:         e.Hint,
		Field:        e.Field,
		RequestId:    e.RequestID,
		Retryable:    e.Retryable,
		RetryAfterMs: uint32(e.RetryAfter / time.Millisecond),
		Docs:         e.Docs,
	}.Build()
}

// ErrorFromProto is the inverse of Proto.
func ErrorFromProto(p *fabricv0.Error) *Error {
	if p == nil {
		return nil
	}
	return &Error{
		Code:       p.GetCode(),
		Message:    p.GetMessage(),
		Hint:       p.GetHint(),
		Field:      p.GetField(),
		RequestID:  p.GetRequestId(),
		Retryable:  p.GetRetryable(),
		RetryAfter: time.Duration(p.GetRetryAfterMs()) * time.Millisecond,
		Docs:       p.GetDocs(),
	}
}
