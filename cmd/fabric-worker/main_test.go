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
		{"the two real ones", "echo,llamaswap", 2, ""},
		{"the pair depths-mac runs", "echo,openai", 2, ""},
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
			if got[0] != "echo" {
				t.Errorf("adapter is %q, want echo", got[0])
			}
		})
	}
}

// -resources is the only way a GPU node ever declares its card: nothing here
// probes hardware, and §8's filter reads a key the worker did not declare as
// zero — so a typo in the unit file is not a smaller node, it is a node that is
// refused every llm.generate it exists to serve. The suffix is the part worth
// pinning: 24GB and 24GiB differ by 1.6 GiB, which is a whole KV cache, and a
// reservation that fits on paper OOMs on the machine.
func TestResourcesFlagParsesTheUnitsAnOperatorWillType(t *testing.T) {
	for _, c := range []struct {
		in    string
		want  map[string]int64
		wantE string
	}{
		{in: "", want: map[string]int64{}},
		{in: "vram_bytes=24GiB", want: map[string]int64{"vram_bytes": 24 << 30}},
		{in: "vram_bytes=24Gi", want: map[string]int64{"vram_bytes": 24 << 30}},
		{in: " vram_bytes = 8192 , disk_bytes=200GiB ",
			want: map[string]int64{"vram_bytes": 8192, "disk_bytes": 200 << 30}},
		// Decimal units are not accepted rather than silently treated as
		// binary: answering 24GB with 24GiB books 1.6 GiB the card does not
		// have, and the operator never finds out until a swap OOMs.
		{in: "vram_bytes=24GB", wantE: "unknown unit"},
		{in: "vram_bytes=lots", wantE: "unknown unit"},
		{in: "vram_bytes", wantE: "key=value"},
		{in: "=24GiB", wantE: "key=value"},
		// The digit scan stops at the sign, so a negative capacity reads as a
		// unit nobody defined rather than as a node with less than nothing.
		{in: "vram_bytes=-1", wantE: "unknown unit"},
	} {
		t.Run(c.in, func(t *testing.T) {
			got, err := parseResources(c.in)
			if c.wantE != "" {
				if err == nil {
					t.Fatalf("parseResources(%q) = %v, want an error naming %q", c.in, got, c.wantE)
				}
				if !strings.Contains(err.Error(), c.wantE) {
					t.Fatalf("parseResources(%q) = %v, want it to name %q", c.in, err, c.wantE)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseResources(%q) = %v", c.in, err)
			}
			if len(got) != len(c.want) {
				t.Fatalf("parseResources(%q) = %v, want %v", c.in, got, c.want)
			}
			for k, v := range c.want {
				if got[k] != v {
					t.Errorf("parseResources(%q)[%q] = %d, want %d", c.in, k, got[k], v)
				}
			}
		})
	}
}
