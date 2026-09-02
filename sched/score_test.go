// score is the one part of §8 with no observable failure mode: a wrong weight
// never errors, it just sends work to a worse node forever. These tests are
// in-package because the numbers ARE the contract — §8 fixes them, and a
// placement test can only show which of two workers won, not by how much.
package sched

import (
	"testing"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

func cand(id string, total map[string]int64, attrs map[string]string, mc uint32, perCall int64) candidate {
	return candidate{
		w: &store.Worker{
			ID: id, Node: id, Total: total,
			Advert: &fabricv0.Advert{WorkerId: id, Node: id, MaxConcurrency: mc},
		},
		cp: &fabricv0.Capability{
			Name: "llm.generate", Attrs: attrs,
			Cost: &fabricv0.Cost{PerCallMicro: perCall},
		},
	}
}

func TestEveryScoringTermCarriesTheWeightSection8GivesIt(t *testing.T) {
	cpu := map[string]int64{"cpu_milli": 1000}
	gpu := map[string]int64{"cpu_milli": 1000, "vram_bytes": 100}

	for _, c := range []struct {
		name     string
		task     *store.Task
		cd       candidate
		reserved map[string]map[string]int64
		running  map[string]int64
		maxCost  float64
		want     float64
		why      string
	}{
		{"idle plain worker", &store.Task{}, cand("A", cpu, nil, 4, 0), nil, nil, 0, 0,
			"nothing about an idle worker with no attributes is worth a point either way"},
		{"model resident", &store.Task{}, cand("A", cpu, map[string]string{"loaded": "true"}, 4, 0),
			nil, nil, 0, 50,
			"a cold model swap is 40-60 s on a 5 s call, so residency is the term that dominates"},
		{"scope affinity", &store.Task{Scope: "A/session-7"}, cand("A", cpu, nil, 4, 0), nil, nil, 0, 20,
			"a task scoped to a node keeps whatever that node already has open for it"},
		{"scope belongs to another node", &store.Task{Scope: "B/session-7"}, cand("A", cpu, nil, 4, 0),
			nil, nil, 0, 0, "the prefix is the node, not any node"},
		{"half loaded", &store.Task{}, cand("A", cpu, nil, 4, 0), nil, map[string]int64{"A": 2}, 0, -10,
			"load is scored against the worker's OWN max_concurrency, so a big node is not " +
				"punished for the same absolute count as a small one"},
		{"at max_concurrency", &store.Task{}, cand("A", cpu, nil, 4, 0), nil, map[string]int64{"A": 4}, 0, -20,
			"a full worker is 20 below an empty one, which residency can still outweigh"},
		{"half its VRAM reserved", &store.Task{}, cand("A", gpu, nil, 4, 0),
			map[string]map[string]int64{"A": {"vram_bytes": 50}}, nil, 0, -5,
			"VRAM pressure is proportional: a card with half of it left is halfway to refusing"},
		{"no VRAM advertised", &store.Task{}, cand("A", cpu, nil, 4, 0),
			map[string]map[string]int64{"A": {"cpu_milli": 500}}, nil, 0, 0,
			"a node with no VRAM has no VRAM pressure, not total VRAM pressure: otherwise " +
				"every CPU-only capability would prefer the GPU box"},
		{"the most expensive candidate", &store.Task{}, cand("A", cpu, nil, 4, 1000), nil, nil, 1000, -25,
			"cost is scored relative to the priciest candidate, so free local hardware wins " +
				"against a metered API and two free nodes tie"},
		{"a quarter of the priciest", &store.Task{}, cand("A", cpu, nil, 4, 250), nil, nil, 1000, -6.25, ""},
	} {
		if got := score(c.task, c.cd, c.reserved, c.running, c.maxCost); got != c.want {
			t.Errorf("%s: score = %v, want %v: %s", c.name, got, c.want, c.why)
		}
	}

	// The ordering that matters in practice: a warm model on a metered node
	// with half its card in use still beats a cold, free, idle one. Residency
	// outweighs any single other term (50 against at most 25), which is what
	// "the terms are ordered by how much they cost when they are wrong" means.
	warm := cand("A", gpu, map[string]string{"loaded": "true"}, 4, 1000)
	cold := cand("B", gpu, nil, 4, 0)
	reserved := map[string]map[string]int64{"A": {"vram_bytes": 50}}
	hot := score(&store.Task{}, warm, reserved, nil, 1000)
	cool := score(&store.Task{}, cold, nil, nil, 1000)
	if hot <= cool {
		t.Errorf("warm=%v cold=%v: a resident model must outrank a cold one that is merely "+
			"cheaper and emptier, or every task pays the swap", hot, cool)
	}
}
