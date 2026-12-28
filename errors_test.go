package fabric

import (
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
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
	// A typed-nil target is reachable — a caller comparing against whatever the
	// far side reported, which is nil on every success — and must be a
	// non-match, not a segfault on the worker's success path.
	var absent *Error
	if errors.Is(got, absent) {
		t.Fatal("a nil *Error target must not match")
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
	// ErrWorkerLost's Retryable is the code's default, asserted here as such:
	// §5.3's REAP builds its own non-retryable WORKER_LOST for the branch where
	// attempt >= max_attempts. This asserts the sentinel, not "WORKER_LOST is
	// always retryable".
	//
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
		"DEPENDENCY_UNSUPPORTED":     ErrDependencyUnsupported,
	}
	for code, sentinel := range want {
		if sentinel.Code != code {
			t.Errorf("sentinel for %s carries Code %q", code, sentinel.Code)
		}
	}
	// §4.2 lists thirteen codes; DEPENDENCY_UNSUPPORTED is the phase-3
	// amendment (FNDW3-01) for a runtime dependency-park refusal that must not
	// be misread as the SCHEMA_MISMATCH capability-contract code. A code in the
	// spec with no sentinel is a compile error above; an extra sentinel is
	// caught by reading the package's own source, because counting this table
	// would only count the table. A peer that cannot match a code it was never
	// told about is the failure this guards.
	declared := declaredSentinelCodes(t)
	for _, code := range declared {
		if want[code] == nil {
			t.Errorf("the package declares a sentinel with code %s that §4.2 does not list "+
				"(add it to §4.2 and to this table, or delete it)", code)
		}
	}
	if len(declared) != len(want) {
		t.Errorf("the package declares %d sentinels, §4.2 lists %d", len(declared), len(want))
	}
	seen := map[string]bool{}
	for _, code := range declared {
		if seen[code] {
			t.Errorf("two sentinels share code %s", code)
		}
		seen[code] = true
	}
}

// declaredSentinelCodes reads the Code of every package-level `= &Error{...}`
// across every non-test file of the package that declares them — which is
// internal/apierror, not this one: the root re-exports the sentinels as aliases
// so that package cell can raise §4.2 codes without importing the root (see
// errors.go). The guard has to read the definitions, and an alias is not one.
// Reflection cannot enumerate package variables, and a hand-kept slice would be
// the same tautology as counting the table above. Scanning the package rather
// than errors.go alone is load-bearing: verified that an extra sentinel
// declared in a second file, or written positionally so it carries no `Code:`
// key, passed the single-file version of this guard clean.
const sentinelDir = "internal/apierror"

func declaredSentinelCodes(t *testing.T) []string {
	t.Helper()
	var codes []string
	for _, f := range packageFiles(t, sentinelDir) {
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.VAR {
				continue
			}
			for _, spec := range gd.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, v := range vs.Values {
					unary, ok := v.(*ast.UnaryExpr)
					if !ok || unary.Op != token.AND {
						continue
					}
					lit, ok := unary.X.(*ast.CompositeLit)
					if !ok {
						continue
					}
					if id, ok := lit.Type.(*ast.Ident); !ok || id.Name != "Error" {
						continue
					}
					name := "?"
					if i < len(vs.Names) {
						name = vs.Names[i].Name
					}
					code, ok := sentinelCode(t, lit)
					if !ok {
						// A positional literal (or one with no Code at all) is
						// invisible to a key-based reader, so the count check
						// above would pass with an extra sentinel present.
						t.Errorf("%s is a package-level &Error with no explicit Code: field; "+
							"write it as &Error{Code: \"...\"} so the vocabulary guard can see it", name)
						continue
					}
					codes = append(codes, code)
				}
			}
		}
	}
	if len(codes) == 0 {
		t.Fatal("found no sentinels in the package; the guard is reading the wrong directory")
	}
	return codes
}

// sentinelCode extracts the Code string literal from an &Error{...} literal.
func sentinelCode(t *testing.T, lit *ast.CompositeLit) (string, bool) {
	t.Helper()
	for _, el := range lit.Elts {
		kv, ok := el.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if k, ok := kv.Key.(*ast.Ident); !ok || k.Name != "Code" {
			continue
		}
		bl, ok := kv.Value.(*ast.BasicLit)
		if !ok || bl.Kind != token.STRING {
			t.Fatalf("sentinel Code is not a string literal: %v", kv.Value)
		}
		code, err := strconv.Unquote(bl.Value)
		if err != nil {
			t.Fatalf("sentinel Code %s: %v", bl.Value, err)
		}
		return code, true
	}
	return "", false
}

// A wire Error with no code is the inverse of Invariant VIII: non-nil, so every
// caller treats it as a failure, but matching none of the frozen sentinels,
// defaulting Retryable to false — which makes §5.3's FAIL finalize a task that
// should have retried — and, with no message either, formatting as the empty
// string. Both paths §10 names can produce one: Complete{outcome: error{}} has
// a non-nil GetError(), and AssignAck.error is written by a refusing worker.
// The decode boundary is the one place this can be stopped, so it substitutes
// SCHEMA_MISMATCH: a peer that cannot name its own failure is not speaking this
// protocol.
func TestCodelessWireErrorGetsACode(t *testing.T) {
	err := ErrorFromProto(&fabricv0.Error{Message: "boom"})
	e, ok := err.(*Error)
	if !ok {
		t.Fatalf("ErrorFromProto returned %T", err)
	}
	if e.Code == "" {
		t.Fatal("a codeless wire error survived decoding with no code; errors.Is matches no sentinel " +
			"and §5.3's FAIL would finalize a task on a default it was never told")
	}
	if !errors.Is(e, ErrSchemaMismatch) {
		t.Errorf("codeless error decoded as %s, want SCHEMA_MISMATCH", e.Code)
	}
	if e.Message != "boom" || !strings.Contains(e.Hint, "no code") {
		t.Errorf("the substitution must keep the peer's message and say what it did: %+v", e)
	}
	// The empty envelope is the worst case: no code and no message at all.
	if got := ErrorFromProto(&fabricv0.Error{}).Error(); got == "" {
		t.Fatal("an empty wire error formatted as the empty string: a failure that logs nothing")
	}
	// In-process constructions cannot be intercepted at a decode boundary, so
	// Error() itself must stay loud rather than print a bare "".
	if got := (&Error{}).Error(); got == "" {
		t.Fatal("&Error{}.Error() is empty; a codeless error must announce itself")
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

// Complete.GetError() is nil on every successful task, and §5.3's COMMIT path
// is written as `if err := ErrorFromProto(c.GetError()); err != nil { fail }`.
// A typed nil there is non-nil behind the interface, so every success would be
// recorded as a failure carrying no code — the one thing §4.2 promises never
// happens. The nil must be untyped.
func TestNoErrorIsNoError(t *testing.T) {
	var err error = ErrorFromProto(nil)
	if err != nil {
		t.Fatalf("a successful Complete produced a non-nil error %#v", err)
	}
	// The methods stay nil-receiver safe anyway: a caller that kept the struct
	// type and never checked it gets a no-op, not a panic.
	if got := (*Error)(nil).Error(); got != "" {
		t.Errorf("nil *Error message = %q, want empty", got)
	}
	if errors.Is(ErrLeaseLost, (*Error)(nil)) || (*Error)(nil).Is(ErrLeaseLost) {
		t.Error("a nil *Error must not match a sentinel in either direction")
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
	got, ok := ErrorFromProto(want.Proto()).(*Error)
	if !ok {
		t.Fatalf("ErrorFromProto returned %T, not *Error", got)
	}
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
	if back := ErrorFromProto(lost.Proto()).(*Error); *back != *lost {
		t.Fatalf("non-retryable round trip:\n got %+v\nwant %+v", back, lost)
	}
}
