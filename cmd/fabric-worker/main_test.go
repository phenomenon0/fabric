package main

import (
	"strconv"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric"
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
		{"the default", "probe", 1, ""},
		{"whitespace and a trailing comma", " probe , ", 1, ""},
		{"the pair omen runs", "probe,llamaswap", 2, ""},
		{"the pair depths-mac runs", "probe,openai", 2, ""},
		// Both names are in the registry, and both provide llm.generate:
		// worker.RegisterAll replaces every capability of a name and its
		// handler, so this list would advertise only openai's models while
		// llamaswap's residency ticker kept republishing its own — the advert
		// and the handler flapping between two backends every few seconds, and
		// every call landing on whichever one published last.
		{"two providers of one capability", "llamaswap,openai", 0, "llm.generate"},
		{"a typo", "eco", 0, "eco"},
		{"one good name and one typo", "probe,olama", 0, "olama"},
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
			if got[0] != "probe" {
				t.Errorf("adapter is %q, want probe", got[0])
			}
		})
	}
}

// -openai.vram is the same quantity as -resources' vram_bytes and has to be
// read by the same parser: the flag changed from raw bytes to a suffixed string
// in this stage, and "16GiB" read as 16 bytes is a reservation that fits on
// every node and books nothing.
func TestOpenAIVRAMFlagTakesTheSameSuffixesAsResources(t *testing.T) {
	for _, c := range []struct {
		in    string
		want  int64
		wantE string
	}{
		{in: "", want: 0}, // unknown: §15's mlx row is unified memory
		{in: "16GiB", want: 16 << 30},
		{in: "8192", want: 8192},
		{in: "16GB", wantE: "unknown unit"},
	} {
		t.Run(c.in, func(t *testing.T) {
			got, err := vramBytes(c.in)
			if c.wantE != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantE) {
					t.Fatalf("vramBytes(%q) = %d, %v, want an error naming %q", c.in, got, err, c.wantE)
				}
				return
			}
			if err != nil {
				t.Fatalf("vramBytes(%q) = %v", c.in, err)
			}
			if got != c.want {
				t.Errorf("vramBytes(%q) = %d, want %d", c.in, got, c.want)
			}
		})
	}
}

// The two flags have to agree, and the failure they cause when they do not is
// invisible: §8's filter is Fits(total-reserved, need), so a per-call
// reservation larger than the node's declared capacity is refused on every
// cycle forever. The worker heartbeats, advertises and is never placed on —
// which an operator reads as "the fabric lost my node", not as "my two flags
// disagree". So the check has to fail at startup, and it has to fail for an
// under-declared card as well as an undeclared one.
func TestAVRAMReservationLargerThanTheCardIsRefusedAtStartup(t *testing.T) {
	for _, c := range []struct {
		name  string
		oai   int64
		total fabric.Resources
		wantE bool
	}{
		{name: "unset on unified memory", oai: 0, total: fabric.Resources{"cpu_milli": 16000}},
		{name: "declared and covered", oai: 16 << 30, total: fabric.Resources{"vram_bytes": 24 << 30}},
		{name: "exactly the card", oai: 24 << 30, total: fabric.Resources{"vram_bytes": 24 << 30}},
		{name: "declared nowhere", oai: 16 << 30, total: fabric.Resources{"cpu_milli": 16000}, wantE: true},
		{name: "bigger than the card", oai: 16 << 30, total: fabric.Resources{"vram_bytes": 8 << 30}, wantE: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := checkVRAM(c.oai, c.total)
			if !c.wantE {
				if err != nil {
					t.Fatalf("checkVRAM(%d, %v) = %v, want it accepted", c.oai, c.total, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkVRAM(%d, %v) accepted a reservation §8 would refuse every task for",
					c.oai, c.total)
			}
			// Both numbers, because the operator has to know which one to move.
			if !strings.Contains(err.Error(), "-resources") ||
				!strings.Contains(err.Error(), strconv.FormatInt(c.oai, 10)) ||
				!strings.Contains(err.Error(), strconv.FormatInt(c.total["vram_bytes"], 10)) {
				t.Errorf("error %v, want it to name -resources and both numbers", err)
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

// -node is the only place a node name is minted, and bus.SubjCmdAt builds
// fabric.<cell>.at.<node>.cmd.<capability> from it by concatenation. A name
// with a dot in it splits into two subject tokens; a name of "*" or ">"
// subscribes a wildcard that answers every other node's pinned Do — the fan-out
// fabric.Prefer exists to prevent, and silent, because the caller still gets a
// plausible reply. The default is os.Hostname, which can be anything.
func TestCheckNodeRefusesANameThatIsNotOneSubjectToken(t *testing.T) {
	for _, c := range []struct {
		node string
		bad  bool
	}{
		{node: "omen"}, {node: "depths-mac"}, {node: "fedora-1"}, {node: "pi_4"},
		{node: "", bad: true},
		{node: "omen.local", bad: true},
		{node: "*", bad: true},
		{node: ">", bad: true},
		{node: "two words", bad: true},
	} {
		t.Run(c.node, func(t *testing.T) {
			err := checkNode(c.node)
			if c.bad && err == nil {
				t.Fatalf("checkNode(%q) = nil; that name is a wildcard or an extra token in "+
					"fabric.<cell>.at.<node>.cmd.<cap>", c.node)
			}
			if !c.bad && err != nil {
				t.Fatalf("checkNode(%q) = %v; that is a legal node name on this fleet", c.node, err)
			}
		})
	}
}
