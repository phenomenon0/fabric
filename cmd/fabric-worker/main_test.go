package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric"
	agentdadapter "github.com/phenomenon0/fabric/adapters/agentd"
	"github.com/phenomenon0/fabric/adapters/halgw"
	"github.com/phenomenon0/fabric/adapters/llamaswap"
	"github.com/phenomenon0/fabric/adapters/openai"
	"github.com/phenomenon0/fabric/adapters/probe"
	resourceadapter "github.com/phenomenon0/fabric/adapters/resourcebroker"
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
		{"the local resource ledger", "probe,resourcebroker", 2, ""},
		// halgw claims three names of its own, so it composes with anything.
		// It is paired with probe on purpose: with the fleet off the network
		// halgw provides nothing, and probe is what keeps the node visible.
		{"the pair omen runs for the fleet", "probe,halgw", 2, ""},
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
			got, err := fabric.ParseResources(c.in)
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

// -halgw.attrs is the Invariant VI seam reaching the command line: a fact about
// the hardware ("ipad-e's media clock runs 533ms early") belongs in the advert,
// not in every caller's request body. Unset has to mean "no attrs" rather than
// an error, because the common fleet has nothing to declare — but a path that
// was typed and cannot be read has to be fatal, since the silent version is a
// worker advertising a fleet with the calibration quietly missing.
func TestHalgwAttrsIsOptionalButNotForgiving(t *testing.T) {
	got, err := halgwAttrs("")
	if err != nil || got != nil {
		t.Fatalf(`halgwAttrs("") = %v, %v; want nil, nil`, got, err)
	}
	if _, err := halgwAttrs(filepath.Join(t.TempDir(), "absent.json")); err == nil {
		t.Fatal("a named file that does not exist was accepted")
	}

	path := filepath.Join(t.TempDir(), "attrs.json")
	if err := os.WriteFile(path, []byte(`{"ipad-e":{"bias.media":"-533ms"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = halgwAttrs(path)
	if err != nil {
		t.Fatalf("halgwAttrs(%s) = %v", path, err)
	}
	if got["ipad-e"]["bias.media"] != "-533ms" {
		t.Fatalf("attrs = %v, want ipad-e's bias.media", got)
	}

	if err := os.WriteFile(path, []byte("ipad-e: bias"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := halgwAttrs(path); err == nil {
		t.Fatal("a YAML-shaped file was accepted as JSON")
	}
}

// TestTheAdapterTableDescribesTheAdaptersThatExist turns BLUEPRINT §15 from a
// document into a checked claim.
//
// The blueprint is the first thing anyone — human or agent — reads to learn
// what this fabric can do, and it is hand-written, so it drifts silently: this
// session planned against §15's `display.show` and only found out from the
// source that halgw ships `device.command` with the verb in a field. A wrong
// plan built on a confident document costs more than a missing one.
//
// So: every adapter package in the tree must have a row, and the capability
// names in that row must be the constants the package actually registers.
// Rename a capability without touching the table and this fails. Add an
// adapter without documenting it and this fails.
func TestTheAdapterTableDescribesTheAdaptersThatExist(t *testing.T) {
	// The names each package registers, taken from the package, not retyped.
	// halgw is three because §14 gates per name (§15.2).
	code := map[string][]string{
		"probe":          {probe.Cap},
		"llamaswap":      {llamaswap.Cap},
		"openai":         {openai.Cap},
		"agentd":         {agentdadapter.Cap},
		"halgw":          {halgw.CapQuery, halgw.CapCommand, halgw.CapAdmin},
		"resourcebroker": {resourceadapter.Cap},
		// cell is §13.2's federation bridge: it re-advertises the child cell's
		// capabilities and has none of its own, which is why it has no row.
		"cell": nil,
	}

	dirs, err := os.ReadDir(filepath.Join("..", "..", "adapters"))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		if _, ok := code[d.Name()]; !ok {
			t.Errorf("adapters/%s exists and BLUEPRINT §15 has no row for it: add one, or this table is already lying to the next reader", d.Name())
		}
	}

	doc, err := os.ReadFile(filepath.Join("..", "..", "BLUEPRINT.md"))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range code {
		if want == nil {
			continue
		}
		got, ok := adapterRow(string(doc), name)
		if !ok {
			t.Errorf("BLUEPRINT §15 has no `adapters/%s` row", name)
			continue
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("BLUEPRINT §15 says adapters/%s serves %v; the package registers %v", name, got, want)
		}
	}
}

// adapterRow returns the capability names §15's table claims for one adapter.
//
// The capability column may carry prose after an em dash — halgw's row explains
// there why the verb is a field rather than a name — and the backticked tokens
// in that prose are methods, not capabilities, so the split is load-bearing.
func adapterRow(doc, adapter string) ([]string, bool) {
	for _, line := range strings.Split(doc, "\n") {
		cols := strings.Split(line, "|")
		if len(cols) < 3 || strings.TrimSpace(cols[1]) != "`adapters/"+adapter+"`" {
			continue
		}
		claim, _, _ := strings.Cut(cols[2], "—")
		var names []string
		for i, tok := range strings.Split(claim, "`") {
			if i%2 == 1 {
				names = append(names, tok)
			}
		}
		return names, true
	}
	return nil, false
}
