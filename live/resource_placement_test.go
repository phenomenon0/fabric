//go:build live

// This file asks one question a simulated worker cannot answer honestly:
// when a task declares a resource floor that a candidate node never put on
// the wire, does §8's filter treat the missing number as "0, so exclude it"
// or as "unbounded, so admit it"? A fake advert can only assert what its
// author already believes about "undeclared" — a unit test writer who
// believes it means unlimited writes a fake Total without the key and gets
// unlimited back, which proves nothing about internal/res/res.go. Only a
// fleet where a node's real, spare capacity for a resource is both genuinely
// large and genuinely never advertised can show which answer the placement
// code actually gives.
//
// This fleet has both properties depths-mac needs for that to be a real
// test rather than a contrived one. Its 96 GiB of unified memory (measured
// directly below) is two orders of magnitude past the Pi's ~1.9 GiB and
// comfortably past fedora-1's ~7.6 GiB — so a task that fits easily in
// depths-mac's real memory is not a marginal case anywhere else in the
// fleet. And setup4 never passes it -resources or -openai.vram (matching
// cmd/fabric-worker/main.go's own documented reading of an empty
// -openai.vram: "unified memory" has no meaningful VRAM/RAM split to
// report, so the honest advert is silence, not a made-up number). No mock
// can be silent about a number for the same reason a real node is: nobody
// on this fleet actually knows what to put there.
package live

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
)

const (
	// respLargeVRAM is the exclusion sub-test's floor: large enough that it
	// reads as an unambiguous "this needs a real accelerator" ask rather than
	// a rounding artifact, and small enough to fit inside omen's own
	// advertised 24 GiB budget (setup4's "-resources vram_bytes=24GiB") so the
	// batch has somewhere it is genuinely satisfiable. 8 GiB also divides 24
	// GiB cleanly, which is what makes the over-commit ceiling below exact
	// rather than a fudge.
	respLargeVRAM = 8 << 30

	// respExclusionBatch is sized against respLargeVRAM and omen's 24 GiB: at
	// most 3 of these can hold a reservation on omen at once, and 6 forces at
	// least two waves through that ceiling if — and only if — the reservation
	// ledger actually subtracts what is already reserved from the advertised
	// total on every cycle, rather than checking the static total once. Under
	// omen's own -max-concurrency of 8, so a scheduler that only enforced the
	// concurrency flag and not the resource ledger would run all 6 together.
	respExclusionBatch = 6

	// respTinyVRAM is the unknown-capacity sub-test's floor: the smallest
	// positive int64 this wire format can carry. It is deliberately not
	// "large" — the point of this sub-test is to rule out "the ask was
	// unrealistic for 96 GiB of real memory" as the explanation for a
	// placement failure, leaving only "the key was never declared" standing.
	respTinyVRAM = 1

	// respUnknownBatch is small on purpose: these tasks are expected to never
	// terminate for the life of the coordinator this test starts, so there is
	// no reason to hold more of them than it takes to rule out one row's
	// admission timing being a fluke.
	respUnknownBatch = 3

	// respStuckBudget is several full admission-plus-placement cycles
	// (sched.CycleEvery, 5 s) plus margin. One cycle would not separate
	// "never eligible for depths-mac" from "hasn't had a turn yet"; this many
	// cycles gives the coordinator every realistic chance to place the batch
	// before this test treats its resting state as durable.
	respStuckBudget = 6*sched.CycleEvery + 10*time.Second
)

// TestResourcePlacement is BLUEPRINT §16 Invariant II ("a worker never
// knowingly oversubscribes") and §8's filter — `free := res.Sub(w.Total,
// reserved); res.Fits(free, need)` in sched/place.go — read against a fleet
// where "undeclared" is not a hypothetical. It reuses setup4's exact
// four-node fleet (omen's GPU budget, the Pi and fedora-1's genuine absence
// of one, and depths-mac's genuinely-unmeasured unified memory) rather than
// building a fifth one, because the two sub-tests below are two readings of
// candidates already in that fleet, not a new topology.
//
//   - respExclusion is BLUEPRINT §5.1 + §8 read as a negative property: a task
//     declaring vram_bytes must never be placed on a node that never
//     advertised any, with a positive control so "zero placements" cannot be
//     mistaken for "correctly filtered" when it might mean "nothing was
//     scheduled at all". It is deliberately probe.echo, not llm.generate: every
//     node in the fleet serves probe.echo, so the exclusion can only be coming
//     from §8's resource filter, never from the capability-name filter that
//     four_node_test.go's own filter sub-test already covers.
//   - respUnknownCapacity is the sharper question underneath it: on the one
//     node whose capacity for this resource was never measured at all, does
//     "unknown" behave as "unlimited" or as "unsatisfiable"? The brief that
//     asked for this file called the answer the more interesting finding, and
//     this sub-test's own final t.Logf states it plainly for whoever reads the
//     test output next.
func TestResourcePlacement(t *testing.T) {
	q := setup4(t)

	t.Run("exclusion", q.respExclusion)
	t.Run("unknownCapacity", q.respUnknownCapacity)
}

// respExclusion is property 1. One batch, declaring a large vram_bytes floor
// and no Attr, is read two ways: every one of it landing on omen is the
// positive control (this batch is not vacuously "nowhere" — a fabric that
// ignored resources entirely, or one whose placement pass was simply broken,
// cannot be told apart from a correctly-filtering one by an absence
// assertion alone), and none of it landing on pi, fedora-1 or depths-mac is
// the property itself. A third reading — that the coordinator never even
// tried those three nodes, not just that nothing landed there — rules out
// the batch having won a race against a slower placement rather than having
// been filtered.
//
// If this ever goes red, the likely culprit is internal/res/res.go's Fits
// starting to read a missing map key as something other than 0, or
// sched/place.go's candidate loop no longer subtracting `p.reserved[w.ID]`
// from `w.Total` before comparing. Either way the failure mode is silent in
// production: BLUEPRINT §8's own comment is that a filtered-out node writes
// no NO_WORKER row, so a task quietly landing where it does not fit would
// never surface anywhere but here.
func (q *quad) respExclusion(t *testing.T) {
	for _, node := range []string{piNode, fedNode, "depths-mac"} {
		if v, ok := q.total(t, node)["vram_bytes"]; ok {
			t.Fatalf("%s advertises a vram_bytes total of %d, so this sub-test's premise — that its "+
				"exclusion comes from an UNDECLARED key rather than a small declared one — does not "+
				"hold on this fleet run", node, v)
		}
	}
	omenVRAM := q.total(t, "omen")["vram_bytes"]
	if omenVRAM <= 0 {
		t.Fatalf("omen advertises no vram_bytes total, so this batch has no node to land on and the " +
			"positive control below cannot mean anything")
	}

	t0 := time.Now()
	ids := make([]fabric.TaskID, 0, respExclusionBatch)
	for i := 0; i < respExclusionBatch; i++ {
		id, err := fabric.Submit(context.Background(), q.f, "probe.echo",
			&fabricv0.ProbeRequest{Text: fmt.Sprintf("resp-excl-%d", i), SleepMs: uint32(holdSleep)},
			fabric.Queue(liveQueue), fabric.Needs(fabric.Resources{"vram_bytes": respLargeVRAM}))
		if err != nil {
			t.Fatalf("submit resource-constrained probe %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	q.awaitAll(t, ids, drainBudget)

	on := map[string]int{}
	for _, id := range ids {
		o := q.probeOutcome(t, id)
		on[o.node]++
	}
	t.Logf("respExclusion: %d probes declaring vram_bytes=%d (%d GiB, omen advertises %d GiB) split %v",
		respExclusionBatch, respLargeVRAM, respLargeVRAM/(1<<30), omenVRAM/(1<<30), on)

	// Positive control: prove the batch is not "nowhere" before trusting the
	// zero counts below to mean "correctly filtered".
	if on["omen"] != respExclusionBatch {
		t.Errorf("only %d/%d resource-constrained probes landed on omen (split %v): the one node this "+
			"batch is supposed to fit on did not get all of it, so the zero counts on the other three "+
			"nodes cannot be trusted to mean 'correctly filtered' rather than 'nothing was scheduled "+
			"at all'", on["omen"], respExclusionBatch, on)
	}

	// The property itself.
	for _, node := range []string{piNode, fedNode, "depths-mac"} {
		if on[node] != 0 {
			t.Errorf("%d resource-constrained probe(s) landed on %s, which advertises no vram_bytes at "+
				"all: a scheduler that ignores resources, or one that reads an undeclared ceiling as "+
				"infinite rather than zero, would place work here", on[node], node)
		}
	}

	// The stronger claim, matching four_node_test.go's own filter sub-test:
	// not just that nothing landed on the three excluded nodes, but that the
	// coordinator never even offered them the task. A node the ledger shows as
	// untouched could in principle be one the coordinator kept choosing and
	// losing the ACK round trip against — invisible in the ledger, since
	// ASSIGNED is only written after a successful ACK — and that failure mode
	// shows up here instead.
	if late := q.assigns.sinceOn(t0, piNode, fedNode, "depths-mac"); len(late) > 0 {
		t.Errorf("the coordinator tried to place a vram_bytes-constrained probe on a node with no "+
			"vram_bytes total %d time(s), first %v: §8's filter should have excluded these nodes before "+
			"the ACK round trip even started", len(late), late[0])
	}

	// Worth pinning per the brief: admission has to account for capacity
	// already reserved by tasks in flight, not just the node's static total.
	// omen's own budget allows only floor(omenVRAM/respLargeVRAM) of these six
	// to hold a reservation at once; its -max-concurrency (workerConcurrency)
	// is 8, well above that, so a scheduler that checked the advertised total
	// once and never subtracted what earlier ACKs had already reserved would
	// let all six run together instead.
	ceiling := int(omenVRAM / respLargeVRAM)
	if ceiling >= respExclusionBatch {
		t.Fatalf("omen's vram_bytes budget (%d) allows %d concurrent probes at %d each, which is not "+
			"fewer than this batch of %d: raise respExclusionBatch or lower respLargeVRAM so the "+
			"ceiling below is actually pressed", omenVRAM, ceiling, respLargeVRAM, respExclusionBatch)
	}
	_, high := q.occupancy(t, ids)
	if high["omen"] > ceiling {
		t.Errorf("omen held %d of these probes at once, but its %d GiB vram_bytes budget only has room "+
			"for %d at %d GiB each: the reservation ledger let this batch over-book the node on "+
			"vram_bytes, the same over-commit bug the two-node and four-node suites already pin for "+
			"cpu_milli", high["omen"], omenVRAM/(1<<30), ceiling, respLargeVRAM/(1<<30))
	}
	t.Logf("respExclusion: omen held %d of %d resource-constrained probes concurrently (ceiling %d from "+
		"a %d GiB budget at %d GiB/task; -max-concurrency alone is %d)",
		high["omen"], respExclusionBatch, ceiling, omenVRAM/(1<<30), respLargeVRAM/(1<<30), workerConcurrency)
}

// respUnknownCapacity is the brief's second, sharper question: when a node's
// capacity for a resource is genuinely unknown rather than small, does
// placement read that as "unlimited" or as "unsatisfiable"? depths-mac has
// 96 GiB of real, usable unified memory — measured directly on 2026-09-03
// via `ssh depths-mac 'sysctl -n hw.memsize'` = 103079215104 bytes, matching
// the 96 GiB the fleet table this suite works from already claimed — and
// setup4 never gives it a -resources or -openai.vram flag, exactly as every
// other file in this package already does not. "Unknown" reads two ways a
// reasonable person could mean it: "no ceiling was ever measured, so do not
// turn any request away" (unlimited), or "no ceiling was ever advertised, so
// do not trust any request to fit" (unsatisfiable). Those are opposite
// answers to "can I run this here", and the difference is invisible without
// a node that has real spare capacity to prove the first one wrong.
//
// The mechanism is the same res.Fits (internal/res/res.go:15-22) the
// exclusion sub-test above already pins: `v > have[k]` on a map with no
// vram_bytes key compares against Go's int64 zero value, so on the wire
// "unknown" and "declared zero" are the same bitstring. This sub-test asks
// for one byte — not a large amount, deliberately — so a failure to place it
// cannot be explained by the ask being unrealistic for 96 GiB of real
// memory; only the key's absence can explain it.
//
// If this ever goes green for the wrong reason — a real VRAM/memory arbiter
// for Apple Silicon ships and depths-mac starts advertising a measured
// vram_bytes — the fix is this comment and the fleet table, not the
// assertion: a measured ceiling is a different, better answer to "unknown",
// and tasks should then start landing there and this test should fail loudly
// rather than silently agreeing with a stale assumption about the hardware.
func (q *quad) respUnknownCapacity(t *testing.T) {
	if macVRAM, ok := q.total(t, "depths-mac")["vram_bytes"]; ok {
		t.Fatalf("depths-mac advertises a vram_bytes total of %d, so this sub-test's premise — that its "+
			"capacity is genuinely UNDECLARED, not just small — does not hold on this fleet run; "+
			"setup4's macArgs must have grown a -resources or -openai.vram flag", macVRAM)
	}
	if q.macModel == q.omenModel {
		t.Fatalf("depths-mac and omen advertise the same model %q, so Attr(\"model\", ...) cannot single "+
			"out depths-mac (setup4 already fatals on this; seeing it here means setup4 changed under "+
			"this test)", q.macModel)
	}

	ids := make([]fabric.TaskID, 0, respUnknownBatch)
	for i := 0; i < respUnknownBatch; i++ {
		id, err := fabric.Submit(context.Background(), q.f, "llm.generate",
			&fabricv0.GenerateRequest{
				Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: prompt}},
				MaxTokens: maxTokens,
			}, fabric.Queue(liveQueue), fabric.Attr("model", q.macModel),
			fabric.Needs(fabric.Resources{"vram_bytes": respTinyVRAM}))
		if err != nil {
			t.Fatalf("submit depths-mac-pinned, vram_bytes=%d task %d: %v", respTinyVRAM, i, err)
		}
		ids = append(ids, id)
	}

	// A fixed wait, not awaitAll: awaitAll polls for a terminal state, and the
	// entire claim under test is that these tasks never reach one. Sleeping
	// through several placement cycles gives the coordinator every realistic
	// chance to place them if it ever will.
	t.Logf("respUnknownCapacity: %d task(s) submitted, Attr(model=%q) Needs(vram_bytes=%d); waiting %s "+
		"across several placement cycles to see whether depths-mac's undeclared capacity is ever treated "+
		"as room to run them", respUnknownBatch, q.macModel, respTinyVRAM, respStuckBudget)
	time.Sleep(respStuckBudget)

	states := q.states(t, ids)
	t.Logf("respUnknownCapacity: state distribution after %s: %v", respStuckBudget, states)
	for _, terminal := range []string{"succeeded", "failed", "cancelled", "leased", "running", "blocked"} {
		if states[terminal] != 0 {
			t.Errorf("%d task(s) reached state %q; a vram_bytes=%d request pinned to depths-mac, the "+
				"fleet's only genuinely-unknown-capacity node, should never leave \"eligible\" — if it "+
				"did, \"unknown\" is being read as \"unlimited\" somewhere in the placement path, which "+
				"is the opposite of internal/res/res.go's documented behaviour and would let an "+
				"unbounded reservation land on a node whose real ceiling nobody ever measured",
				states[terminal], terminal, respTinyVRAM)
		}
	}
	if states["eligible"] != respUnknownBatch {
		t.Errorf("%d/%d tasks are in state \"eligible\" after %s (full distribution %v); BLUEPRINT §5.1 "+
			"says pending->eligible is admission and eligible->leased is placement, and sched/place.go's "+
			"own comment is that a task with zero placement candidates 'stays eligible and the next "+
			"cycle retries' — any other resting state means this run's story is not the one this test "+
			"documents and is worth reading the ledger for directly", states["eligible"], respUnknownBatch,
			respStuckBudget, states)
	}
	t.Logf("respUnknownCapacity: headline finding on this fleet — depths-mac's undeclared vram_bytes " +
		"(96 GiB real, unmeasured on the wire) is read as a ceiling of 0 by res.Fits, identical to pi " +
		"and fedora-1's genuine absence of any accelerator; \"unknown\" behaves as \"unsatisfiable\", " +
		"never as \"unlimited\"")
}
