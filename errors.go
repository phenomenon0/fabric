package fabric

import (
	"math"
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

// Error is nil-receiver safe: a *Error that reached an interface as a typed
// nil must not crash the success path it is sitting on.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Is matches on Code alone, so errors.Is(err, ErrLeaseLost) is true for any
// LEASE_LOST however it was worded, wherever it was raised, and whatever
// Hint/RequestID a particular occurrence carried.
func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	t, ok := target.(*Error)
	// A typed-nil target is reachable — any caller holding a *Error it has not
	// checked — and matching nothing is the right answer, not a panic.
	return ok && t != nil && t.Code == e.Code
}

// The §4.2 sentinels. They are templates: Code is the branch key and Retryable
// is that code's *default*. A site with better information overrides it —
// §5.3's REAP emits WORKER_LOST on the branch where attempt >= max_attempts,
// where nothing is left to retry, so it constructs
// &Error{Code: "WORKER_LOST", Retryable: false, Message: "lease expired after
// max attempts"} rather than sending ErrWorkerLost, whose default is retryable
// because the ordinary expiry is exactly a retry. Recorded in §4.2's
// amendments so the two sections do not disagree across a phase boundary.
var (
	ErrLeaseLost                = &Error{Code: "LEASE_LOST"}
	ErrAdmissionRejected        = &Error{Code: "ADMISSION_REJECTED", Retryable: true}
	ErrNoWorker                 = &Error{Code: "NO_WORKER", Retryable: true}
	ErrWorkerLost               = &Error{Code: "WORKER_LOST", Retryable: true} // default; §5.3 REAP's final branch sets false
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
// which is the wire's resolution (§10 Error.retry_after_ms), and clamped:
// §8.5 computes BUDGET_EXCEEDED's RetryAfter as time until the window reset,
// which is negative whenever the window already rolled over, and an unclamped
// uint32 conversion turns "retry now" into ~49.7 days of backoff.
func (e *Error) Proto() *fabricv0.Error {
	if e == nil {
		return nil
	}
	ms := e.RetryAfter.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	if ms > math.MaxUint32 {
		ms = math.MaxUint32
	}
	return &fabricv0.Error{
		Code:         e.Code,
		Message:      e.Message,
		Hint:         e.Hint,
		Field:        e.Field,
		RequestId:    e.RequestID,
		Retryable:    e.Retryable,
		RetryAfterMs: uint32(ms),
		Docs:         e.Docs,
	}
}

// ErrorFromProto is the inverse of Proto. It returns `error`, and an untyped
// nil for a nil input, because the caller shape is `if err :=
// ErrorFromProto(c.GetError()); err != nil { ... }` and Complete.GetError() is
// nil on every successful task (§5.3's COMMIT path). A typed nil there would
// be non-nil behind the interface and would record every success as a failure
// carrying no code, which is §4.2's one promise. Callers that need the struct
// use errors.As or a type assertion.
func ErrorFromProto(p *fabricv0.Error) error {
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
