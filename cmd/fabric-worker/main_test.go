package main

import (
	"strings"
	"testing"
)

// -adapters is what decides whether this process is an ollama node or a
// rendering node, and it is typed by hand into a unit file. Both failure modes
// are silent without this: an unknown name that is skipped leaves a worker
// advertising less than the operator asked for, and an empty list leaves one
// advertising nothing at all — it heartbeats, it looks healthy, and placement
// never picks it because it has no capabilities to match (§6).
func TestPickRefusesAnAdapterListThatWouldServeNothing(t *testing.T) {
	for _, c := range []struct {
		name  string
		flag  string
		want  int
		wantE string
	}{
		{"the default", "echo", 1, ""},
		{"whitespace and a trailing comma", " echo , ", 1, ""},
		{"a typo", "eco", 0, "eco"},
		{"one good name and one typo", "echo,olama", 0, "olama"},
		{"empty", "", 0, "advertise nothing"},
		{"nothing but separators", " , ", 0, "advertise nothing"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := pick(c.flag)
			if c.wantE != "" {
				if err == nil {
					t.Fatalf("pick(%q) returned %d adapters and no error", c.flag, len(got))
				}
				if !strings.Contains(err.Error(), c.wantE) {
					t.Fatalf("pick(%q) = %v, want it to name %q", c.flag, err, c.wantE)
				}
				return
			}
			if err != nil {
				t.Fatalf("pick(%q) = %v", c.flag, err)
			}
			if len(got) != c.want {
				t.Fatalf("pick(%q) returned %d adapters, want %d", c.flag, len(got), c.want)
			}
			if n := got[0].cap.GetName(); n != "echo" {
				t.Errorf("adapter is %q, want echo", n)
			}
		})
	}
}
