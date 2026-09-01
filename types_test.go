package fabric

import (
	"maps"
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
	// Scoring must not divide by zero on a node that advertises no GPU.
	if got := (Resources{VRAMBytes: 250}).Frac(Resources{}, VRAMBytes); got != 0 {
		t.Errorf("Frac of an unadvertised total = %v, want 0", got)
	}
	if got := total.Frac(total, "nope"); got != 0 {
		t.Errorf("Frac of an unknown key = %v, want 0", got)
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
