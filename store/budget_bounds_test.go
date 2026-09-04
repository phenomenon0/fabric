package store

import (
	"testing"
	"time"
)

func TestSetQueueBoundsBudgetWindowToWireRange(t *testing.T) {
	s := open(t)
	budget := int64(1)
	max := MaxBudgetWindowMS
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, BudgetMicro: &budget, BudgetWindowMS: &max}); err != nil {
		t.Fatalf("maximum representable window rejected: %v", err)
	}
	over := MaxBudgetWindowMS + 1
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, BudgetMicro: &budget, BudgetWindowMS: &over}); err == nil {
		t.Fatal("window larger than RetryAfterMs wire field was accepted")
	}
}

func TestBudgetRetryArithmeticIsOrderedAndSaturating(t *testing.T) {
	if got := budgetRetryAfter(1_001, 1_000, 10); got != 9*time.Millisecond {
		t.Fatalf("ordinary retry = %v, want 9ms", got)
	}
	if got := budgetRetryAfter(-10, 10, 50); got != 50*time.Millisecond {
		t.Fatalf("clock regression retry = %v, want one bounded window", got)
	}
	const minInt64 = -int64(^uint64(0)>>1) - 1
	const maxInt64 = int64(^uint64(0) >> 1)
	if !budgetWindowElapsed(maxInt64, minInt64, MaxBudgetWindowMS) {
		t.Fatal("extreme ordered timestamps did not report an elapsed window")
	}
	if got := budgetRetryAfter(0, 1, maxInt64); got != time.Duration(MaxBudgetWindowMS)*time.Millisecond {
		t.Fatalf("legacy oversized window retry = %v, want saturated wire maximum", got)
	}
}
