package registry

import (
	"context"
	"fmt"
	"testing"
)

// benchStore returns a store with n available objects, each on its own address.
func benchStore(b *testing.B, n int) (*Store, string) {
	b.Helper()
	s, err := Open("")
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	last := ""
	for i := 0; i < n; i++ {
		addr := fmt.Sprintf("hal://obj-%d", i)
		last = addr
		if err := s.Apply(ctx, Observation{
			Object:       ObjectID(fmt.Sprintf("obj-%d", i)),
			Generation:   "boot-1",
			Address:      addr,
			ObservedAtMS: int64(100 + i),
			Capabilities: []Capability{AvailableCap("cam", "cam-stream")},
		}); err != nil {
			b.Fatal(err)
		}
	}
	return s, last
}

// BenchmarkByAddress measures the per-send gate lookup: O(1) via the index.
func BenchmarkByAddress(b *testing.B) {
	s, addr := benchStore(b, 2000)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := s.ByAddress(ctx, addr); !ok {
			b.Fatal("miss")
		}
	}
}

// BenchmarkListScan measures the pre-index per-send alternative (List scan).
func BenchmarkListScan(b *testing.B) {
	s, addr := benchStore(b, 2000)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		found := false
		for _, v := range s.List(ctx) {
			if v.Address == addr {
				found = true
				break
			}
		}
		if !found {
			b.Fatal("miss")
		}
	}
}
