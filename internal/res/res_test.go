package res

import "testing"

// Three layers ask Fits the same question — the placement filter (§8), the
// worker's reservation ledger and the queue quota check — so the answer for a
// key the node never declared decides all three at once. Zero-valued lookup is
// the safe answer: an exclusive unit like "radio.ibss" that a node does not
// advertise must not be handed out because the map is silent about it.
func TestAnUndeclaredResourceIsNeverAvailable(t *testing.T) {
	have := map[string]int64{"cpu_milli": 4000}
	if Fits(have, map[string]int64{"radio.ibss": 1}) {
		t.Error("an undeclared exclusive unit fit; a node without the radio would be given the radio task")
	}
	if !Fits(have, map[string]int64{"cpu_milli": 4000}) {
		t.Error("an exact fit was refused; capacity is inclusive of its own total")
	}
	if !Fits(have, nil) {
		t.Error("a task that requires nothing fits anywhere")
	}
	if Fits(have, map[string]int64{"cpu_milli": 4001}) {
		t.Error("4001 fit in 4000")
	}
}

// Sub is how free capacity is reported. If keys present only in the subtrahend
// vanished, a node that has 4 cores reserved and declares none would report
// "free: {}" — indistinguishable from a healthy idle node — instead of a
// negative number an operator can see.
func TestOverSubscriptionStaysVisibleInsteadOfRoundingToZero(t *testing.T) {
	free := Sub(map[string]int64{"cpu_milli": 1000}, map[string]int64{"cpu_milli": 1500, "gpu": 1})
	if free["cpu_milli"] != -500 {
		t.Errorf("cpu_milli = %d, want -500", free["cpu_milli"])
	}
	if got, ok := free["gpu"]; !ok || got != -1 {
		t.Errorf("gpu = %d (present %v), want -1: a reservation of something never declared is the loudest case", got, ok)
	}
}

// §8's score has a VRAM-pressure term. A node that declares no VRAM is not an
// empty GPU to be preferred — it has no GPU at all — so its fraction is full,
// which makes the pressure term push work away from it rather than towards it.
func TestFractionOfAnUndeclaredTotalIsFullNotEmpty(t *testing.T) {
	if got := Frac(map[string]int64{}, map[string]int64{}, "vram_mb"); got != 1 {
		t.Errorf("Frac on an undeclared total = %v, want 1", got)
	}
	if got := Frac(map[string]int64{"vram_mb": 4096}, map[string]int64{"vram_mb": 8192}, "vram_mb"); got != 0.5 {
		t.Errorf("Frac = %v, want 0.5", got)
	}
}

// Add is accumulation, not replacement: the coordinator folds every leased
// row's reserved_json into one map per cycle, so a second row asking for the
// same key has to raise the total rather than overwrite it — the bug that
// double-books a node.
func TestAddAccumulates(t *testing.T) {
	used := map[string]int64{"cpu_milli": 1000}
	Add(used, map[string]int64{"cpu_milli": 1000, "gpu": 1})
	if used["cpu_milli"] != 2000 || used["gpu"] != 1 {
		t.Errorf("used = %v, want cpu_milli 2000 and gpu 1", used)
	}
}
