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

// BenchmarkRosterSync measures the Apply-side index maintenance over a
// full-roster sync (the feed path). Doubling the roster should roughly double
// the per-sync cost (O(1) index maintenance per apply — FNDW8-04), not
// quadruple it as an O(n²) scan-drop would.
func BenchmarkRosterSync(b *testing.B) {
	for _, n := range []int{1000, 2000, 4000} {
		b.Run(fmt.Sprintf("objects=%d", n), func(b *testing.B) {
			src := NewSliceSource(benchRoster(b, n)...)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s, err := Open("")
				if err != nil {
					b.Fatal(err)
				}
				if _, err := s.Sync(context.Background(), src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// benchRoster returns n observations, each object on its own address.
func benchRoster(b *testing.B, n int) []Observation {
	b.Helper()
	out := make([]Observation, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Observation{
			Object:       ObjectID(fmt.Sprintf("obj-%d", i)),
			Generation:   "boot-1",
			Address:      fmt.Sprintf("hal://obj-%d", i),
			ObservedAtMS: int64(100 + i),
			Capabilities: []Capability{AvailableCap("cam", "cam-stream")},
		})
	}
	return out
}
