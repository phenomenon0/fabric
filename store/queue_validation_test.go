package store

import (
	"math"
	"testing"
)

func TestSetQueueRejectsNonFiniteWeights(t *testing.T) {
	s := open(t)
	for _, weight := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if err := s.SetQueue(Queue{ID: "batch", Weight: weight}); err == nil {
			t.Errorf("SetQueue weight %v succeeded, want invalid queue error", weight)
		}
	}
}
