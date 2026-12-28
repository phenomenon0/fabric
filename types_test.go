package fabric

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResourcesFits(t *testing.T) {
	omen := Resources{CPUMilli: 16000, RAMBytes: 32212254720, GPUMilli: 1000, VRAMBytes: 25769803776}
	pad := Resources{"window.level10000": 1, "radio.ibss": 1}

	tests := []struct {
		name string
		have Resources
		want Resources
		fits bool
		why  string
	}{
		{"empty request fits anything", omen, Resources{}, true,
			"a capability with no Requires must be placeable"},
		{"exact fit is a fit", omen, Resources{VRAMBytes: 25769803776}, true,
			"boundary is <=, not <; a model that exactly fills the card must still be placed"},
		{"one byte over does not fit", omen, Resources{VRAMBytes: 25769803777}, false,
			"the reservation ledger must never oversubscribe (Invariant II)"},
		{"a key the node never declared reads 0", omen, Resources{"radio.ibss": 1}, false,
			"omen has no radio; an undeclared exclusive unit must not be silently available"},
		{"custom exclusive unit with capacity 1", pad, Resources{"window.level10000": 1}, true,
			"the pad's level-10000 window is one owner at a time (Invariant XIII)"},
		{"exclusive unit cannot be taken twice", pad, Resources{"window.level10000": 2}, false,
			"capacity 1 means one holder"},
		{"all keys must fit, not just one", omen, Resources{GPUMilli: 500, VRAMBytes: 1 << 60}, false,
			"a partial match is not a fit"},
		{"empty node fits nothing but the empty request", Resources{}, Resources{CPUMilli: 1}, false,
			"an unadvertised node is not an infinite one"},
		{"zero-valued request key is satisfiable", omen, Resources{"radio.ibss": 0}, true,
			"asking for none of a resource is not asking for it"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.have.Fits(tc.want); got != tc.fits {
				t.Errorf("Fits() = %v, want %v — %s", got, tc.fits, tc.why)
			}
		})
	}
}

func TestResourcesSub(t *testing.T) {
	free := Resources{VRAMBytes: 25769803776, GPUMilli: 1000}
	before := maps.Clone(free)

	got := free.Sub(Resources{VRAMBytes: 17800000000})
	if got[VRAMBytes] != 7969803776 || got[GPUMilli] != 1000 {
		t.Fatalf("Sub = %v", got)
	}
	if !maps.Equal(free, before) {
		t.Fatal("Sub mutated the receiver; the advert would drift from the ledger")
	}

	// A key only the request has must surface as negative debt, not disappear:
	// silently dropping it would let a worker ACK a reservation it cannot hold.
	if got := free.Sub(Resources{"radio.ibss": 1}); got["radio.ibss"] != -1 {
		t.Fatalf("Sub dropped an undeclared key: %v", got)
	}
}

func TestResourcesFrac(t *testing.T) {
	total := Resources{VRAMBytes: 1000, GPUMilli: 1000}
	if got := (Resources{VRAMBytes: 250}).Frac(total, VRAMBytes); got != 0.25 {
		t.Errorf("Frac = %v, want 0.25", got)
	}
	// Scoring must not divide by zero on a node that advertises no GPU — and
	// must not punish it either. §8's term is `-10 * (1 - free.Frac(total,
	// vram_bytes))`, so a CPU-only node (Hetzner, the Pi) reading 0 here would
	// take the full VRAM-pressure penalty and lose a CPU-only task to the GPU
	// box on a term that means nothing for either. No declared capacity is no
	// pressure: 1.
	cpuOnly := Resources{CPUMilli: 8000, RAMBytes: 8 << 30}
	if got := cpuOnly.Frac(cpuOnly, VRAMBytes); got != 1 {
		t.Errorf("Frac on a node with no vram_bytes = %v, want 1 (no capacity, no pressure)", got)
	}
	if pressure := 1 - cpuOnly.Frac(cpuOnly, VRAMBytes); pressure != 0 {
		t.Errorf("§8 VRAM pressure on a CPU-only node = %v, want 0", pressure)
	}
	if got := total.Frac(total, "nope"); got != 1 {
		t.Errorf("Frac of an unknown key = %v, want 1", got)
	}
}

func TestCostEstimate(t *testing.T) {
	// A metered adapter: 200 micro-USD to place the call, 3 per 1k tokens.
	c := Cost{PerCall: 200, PerUnit: 3, Unit: "token"}
	if got := c.Estimate(1000); got != 3200 {
		t.Errorf("Estimate(1000) = %d, want 3200", got)
	}
	// Zero units still costs the per-call fee, which is what MaxCost must see.
	if got := c.Estimate(0); got != 200 {
		t.Errorf("Estimate(0) = %d, want 200", got)
	}
	// Local hardware is free, so admission never rejects it on budget.
	if got := (Cost{}).Estimate(1 << 20); got != 0 {
		t.Errorf("free capability estimated %d, want 0", got)
	}
}

// §5.2's CHECK constraint spells the eight states and the task_events comment
// spells the twelve event types. Both are protocol: store/ writes the state
// into a column whose CHECK rejects anything else, and §17 row 2's success
// criterion is literally `WHERE type='COMPLETED'`. A typo in either is
// invisible at compile time and surfaces a phase later as a COMMIT that
// violates a constraint at runtime, or as a Watch branch that matches nothing
// and an assertion that trivially passes because it counted zero rows.
//
// The table carries both the identifier and the spec spelling, and the
// identifier set is read back out of types.go, so a ninth state or a
// thirteenth event type fails here too rather than only counting itself.
func TestStateAndEventVocabulariesMatchTheSpec(t *testing.T) {
	listed := map[string]map[string]bool{"State": {}, "Event": {}}
	for _, v := range []struct{ kind, ident, spec, actual string }{
		{"State", "StatePending", "pending", StatePending},
		{"State", "StateEligible", "eligible", StateEligible},
		{"State", "StateLeased", "leased", StateLeased},
		{"State", "StateRunning", "running", StateRunning},
		{"State", "StateBlocked", "blocked", StateBlocked},
		{"State", "StateSucceeded", "succeeded", StateSucceeded},
		{"State", "StateFailed", "failed", StateFailed},
		{"State", "StateCancelled", "cancelled", StateCancelled},

		{"Event", "EventSubmitted", "SUBMITTED", EventSubmitted},
		{"Event", "EventAdmitted", "ADMITTED", EventAdmitted},
		{"Event", "EventAssigned", "ASSIGNED", EventAssigned},
		{"Event", "EventStarted", "STARTED", EventStarted},
		{"Event", "EventProgress", "PROGRESS", EventProgress},
		{"Event", "EventRenewed", "RENEWED", EventRenewed},
		{"Event", "EventCompleted", "COMPLETED", EventCompleted},
		{"Event", "EventFailed", "FAILED", EventFailed},
		{"Event", "EventBlocked", "BLOCKED", EventBlocked},
		{"Event", "EventResumed", "RESUMED", EventResumed},
		{"Event", "EventCancelled", "CANCELLED", EventCancelled},
		{"Event", "EventLeaseExpired", "LEASE_EXPIRED", EventLeaseExpired},
		{"Event", "EventHeld", "HELD", EventHeld},
	} {
		if v.actual != v.spec {
			t.Errorf("%s = %q, but §5.1/§5.2 spells it %q — store/, sched/ and worker/ "+
				"must all use this exact string", v.ident, v.actual, v.spec)
		}
		listed[v.kind][v.ident] = true
	}

	for kind, idents := range listed {
		for _, ident := range declaredConsts(t, kind) {
			if !idents[ident] {
				t.Errorf("the package declares %s, which no §5.1/§5.2 vocabulary entry covers "+
					"(add it to the spec and to this table, or delete it)", ident)
			}
		}
	}
}

// packageFiles parses every non-test .go file in this package. The guards below
// and in errors_test.go read the package's own source because reflection cannot
// enumerate constants or package-level variables, and a table that counts
// itself proves nothing. They read the whole package rather than one named
// file because a ninth state or a fourteenth sentinel declared in a *new* file
// is exactly the addition these guards exist to notice; verified: with a single
// hardcoded filename, a `const StateArchived` in a second file passed clean.
//
// ponytail: two walkers over this one parse is the ceiling. When phase 1 adds a
// third vocabulary (§7's queue names), extend one of them — do not write a
// third walker.
func packageFiles(t *testing.T, dir string) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		files = append(files, f)
	}
	if len(files) == 0 {
		t.Fatalf("no non-test .go files in %s; the vocabulary guards are reading the wrong directory", dir)
	}
	return files
}

// declaredConsts returns the names of the package-level string constants whose
// identifier starts with prefix, across the whole package.
func declaredConsts(t *testing.T, prefix string) []string {
	t.Helper()
	var names []string
	for _, f := range packageFiles(t, ".") {
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			for _, spec := range gd.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, n := range vs.Names {
					if !strings.HasPrefix(n.Name, prefix) || i >= len(vs.Values) {
						continue
					}
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						names = append(names, n.Name)
					}
				}
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("no %s* constants found; the guard is reading the wrong package", prefix)
	}
	return names
}
