package sched_test

import (
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
)

// Every assertion in this file reads the exposition TEXT rather than a field on
// the metrics struct. A counter wired to the wrong atomic, or a family emitted
// under a name a dashboard does not know, passes a field assertion and fails
// here — and the text is the thing that is actually a contract.
type exposition struct {
	raw    string
	series map[string]float64 // "name{labels}" -> value
	kind   map[string]string  // metric name -> counter|gauge
}

func (f *fx) scrape() exposition {
	t := f.t
	t.Helper()
	var b strings.Builder
	if err := f.co.WriteMetrics(&b); err != nil {
		t.Fatalf("scrape: %v", err)
	}
	e := exposition{raw: b.String(), series: map[string]float64{}, kind: map[string]string{}}
	for _, line := range strings.Split(strings.TrimSuffix(e.raw, "\n"), "\n") {
		switch {
		case line == "":
			continue
		case strings.HasPrefix(line, "# TYPE "):
			f := strings.Fields(line)
			if len(f) != 4 {
				t.Fatalf("malformed TYPE line %q", line)
			}
			if _, dup := e.kind[f[2]]; dup {
				t.Errorf("metric %s declared twice", f[2])
			}
			e.kind[f[2]] = f[3]
			continue
		case strings.HasPrefix(line, "#"):
			continue
		}
		i := strings.LastIndex(line, " ")
		if i < 0 {
			t.Fatalf("sample %q has no value", line)
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			t.Fatalf("sample %q: %v", line, err)
		}
		// A duplicate series is not a cosmetic problem: Prometheus rejects the
		// whole scrape, so one repeated line loses every other metric too.
		if _, dup := e.series[line[:i]]; dup {
			t.Errorf("series %s emitted twice", line[:i])
		}
		e.series[line[:i]] = v
	}
	return e
}

func (e exposition) get(t *testing.T, series string) float64 {
	t.Helper()
	v, ok := e.series[series]
	if !ok {
		t.Fatalf("no series %s in:\n%s", series, e.raw)
	}
	return v
}

func metricName(series string) string {
	if i := strings.IndexByte(series, '{'); i >= 0 {
		return series[:i]
	}
	return series
}

// TestPruningTheJournalNeverMovesACounterBackwards is the one invariant the
// whole metrics layer is built around. task_events is a retention-managed
// table — PruneEvents deletes rows — so a counter derived from it decreases,
// and rate() reads a decrease as a counter reset that never happened: an alert
// on "completions stopped" fires because the sweep ran, and the real outage it
// was written for is indistinguishable from the false one.
//
// This is what fails the day someone simplifies fabric_tasks_completed_total
// into a SELECT count(*) FROM task_events.
func TestPruningTheJournalNeverMovesACounterBackwards(t *testing.T) {
	f := newFx(t)
	w := f.addWorker("A", map[string]int64{"cpu_milli": 4000}, nil, true, false)
	var ids []string
	for _, label := range []string{"a", "b"} {
		ids = append(ids, f.submit(label, true, 3))
	}
	f.cycle()
	for _, label := range []string{"a", "b"} {
		w.waitRan(label)
	}
	for _, id := range ids {
		f.waitState(id, "succeeded")
	}
	before := f.scrape()
	if got := before.get(t, `fabric_tasks_completed_total{outcome="succeeded"}`); got != 2 {
		t.Fatalf("two tasks succeeded, the counter says %v", got)
	}
	// Seconds, not truncated seconds: a cycle is milliseconds, so an integer
	// counter here would read 0 for hours and take rate() with it.
	if got := before.get(t, "fabric_sched_cycle_seconds_total"); got <= 0 {
		t.Errorf("a cycle has run, the seconds counter says %v", got)
	}

	// The sweep has to actually delete something, or the assertion below holds
	// for the boring reason.
	f.clk.Advance(time.Hour)
	n, err := f.st.PruneEvents(f.clk.Now())
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if n == 0 {
		t.Fatal("the sweep deleted no rows, so this proves nothing")
	}

	after := f.scrape()
	for series, was := range before.series {
		if before.kind[metricName(series)] != "counter" {
			continue
		}
		if now, ok := after.series[series]; !ok {
			t.Errorf("counter %s disappeared across a prune", series)
		} else if now < was {
			t.Errorf("counter %s went %v -> %v across a prune", series, was, now)
		}
	}
}

// TestNodeGaugesAreLabelledByNodeNotByWorkerID guards the cardinality rule.
// A worker id is <node>.<boot_id> and a new one is minted on every restart, so
// a series labelled by it grows without bound on exactly the flapping machine
// an operator most needs to watch — and the three-adapters-on-one-GPU shape
// below is the same thing happening without any crash at all.
func TestNodeGaugesAreLabelledByNodeNotByWorkerID(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	// Three worker processes sharing one 24 GiB card, and §8.3's node
	// aggregation is why the sizes are what they are: the node's capacity is
	// the card's, not the sum of the three adverts, so three 8 GiB tasks fill
	// it exactly and land one per process — which is the state where labelling
	// by worker id and labelling by node give different answers.
	for _, id := range []string{"m1", "m2", "m3"} {
		f.addGPUWorkerOnNode(id, "A", 24*gib)
	}
	var ids []string
	for _, label := range []string{"a", "b", "c"} {
		ids = append(ids, f.submitGPUTo("batch", label, 8*gib))
	}
	f.cycle()
	for _, id := range ids {
		f.waitState(id, "running")
	}

	e := f.scrape()
	var got []string
	for series := range e.series {
		if metricName(series) == "fabric_node_running" {
			got = append(got, series)
		}
	}
	if len(got) != 1 {
		t.Fatalf("three worker processes on one machine produced %d series: %v", len(got), got)
	}
	if v := e.get(t, `fabric_node_running{node="A"}`); v != 3 {
		t.Errorf("node A is running three tasks, the gauge says %v", v)
	}
}

// TestScrapingNeverReadsTheCycleGoroutinesState is a -race test and nothing
// else: c.sick and the pass maps carry no lock because one goroutine owns them
// (§8's serial()), so the day a handler reads one directly to save an atomic,
// this is what says so. The cycles below deliberately include an expiry, which
// is the write to c.sick.
func TestScrapingNeverReadsTheCycleGoroutinesState(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	bad := f.addWorker("A", map[string]int64{"cpu_milli": 4000},
		map[string]string{"loaded": "true"}, true, true)
	good := f.addWorker("B", map[string]int64{"cpu_milli": 4000}, nil, true, false)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// io.Discard, not the parser: this test is about the detector,
			// and the format is test 5's job.
			// t.Errorf is safe from another goroutine, and wg.Wait below
			// keeps it inside the test's lifetime.
			if err := f.co.WriteMetrics(io.Discard); err != nil {
				t.Errorf("scraping under load: %v", err)
				return
			}
		}
	}()

	for _, label := range []string{"lost-1", "lost-2", "lost-3"} {
		sicken(f, bad, []*tw{good}, label)
	}
	f.submit("after", true, 3)
	f.cycle()
	good.waitRan("after")

	close(stop)
	wg.Wait()
}

// TestExpiriesCountPerTaskAndQuarantinesCountPerNode is the granularity the
// two counters exist to keep apart. A machine that dies holding four leases
// produces four expiries and ONE quarantine charge — charging per task would
// quarantine on the first death, which is the ordinary event the threshold is
// there to look past. An operator watching a fleet drain wants the tasks; an
// operator asking which machine is bad wants the node.
func TestExpiriesCountPerTaskAndQuarantinesCountPerNode(t *testing.T) {
	f := newFx(t)
	roomFor(f, 8)
	// One task per round finalizes (max_attempts 1), so nothing is re-placed
	// behind the assertions and each round is exactly one death.
	bad := f.addWorker("A", map[string]int64{"cpu_milli": 4000}, nil, true, true)

	// Round one: two leases, one death.
	f.submit("a", true, 1)
	f.submit("b", true, 1)
	f.cycle()
	bad.waitRan("a")
	bad.waitRan("b")
	f.clk.Advance(sched.LeaseTTL + time.Second)
	bad.heartbeat()
	f.cycle()
	bad.releaseAll()
	bad.waitDone()
	bad.waitDone()
	bad.hold()

	e := f.scrape()
	if v := e.get(t, `fabric_leases_expired_total{outcome="failed"}`); v != 2 {
		t.Errorf("two leases expired, the counter says %v", v)
	}
	if v := e.get(t, "fabric_nodes_quarantined_total"); v != 0 {
		t.Errorf("one death is not three, the quarantine counter says %v", v)
	}

	// Two more deaths reach quarantineAfter.
	for _, label := range []string{"c", "d"} {
		sicken(f, bad, nil, label)
	}
	e = f.scrape()
	if v := e.get(t, `fabric_leases_expired_total{outcome="failed"}`); v != 4 {
		t.Errorf("four leases have expired, the counter says %v", v)
	}
	if v := e.get(t, "fabric_nodes_quarantined_total"); v != 1 {
		t.Errorf("one machine was taken out, the counter says %v", v)
	}
	// The gauge is published by the cycle, not read from c.sick — so it has to
	// be right at scrape time without the scrape touching anything.
	if v := e.get(t, "fabric_nodes_quarantined"); v != 1 {
		t.Errorf("one machine is sitting out, the gauge says %v", v)
	}
}

// TestTheExpositionParses covers the format itself: a scrape Prometheus
// rejects loses every metric, not the one that was malformed. The node name
// with a quote in it is the case that does that — node names reach the
// exposition from an operator's -node flag, unvalidated for this purpose.
func TestTheExpositionParses(t *testing.T) {
	f := newFx(t)
	w := f.addWorker("A", map[string]int64{"cpu_milli": 4000}, nil, true, true)
	id := f.submit("a", true, 3)
	f.cycle()
	w.waitRan("a")
	f.waitState(id, "running")

	if err := f.st.UpsertWorker(f.clk.Now(), &fabricv0.Advert{
		WorkerId: `q"n.boot`, Node: `q"n`, BootId: "boot",
		Total: &fabricv0.Resources{Units: oneCPU},
	}); err != nil {
		t.Fatalf("upsert odd worker: %v", err)
	}

	e := f.scrape() // parses, and fails on a duplicate series or a bad value
	// Every declared family has a sample on a fabric with a worker, a queue
	// and a running task. A HELP/TYPE header whose name does not match its own
	// sample lines is invisible any other way.
	for name := range e.kind {
		found := false
		for series := range e.series {
			if metricName(series) == name {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("%s is declared but has no sample", name)
		}
	}
	if want := `fabric_worker_draining{node="q\"n"} 0`; !strings.Contains(e.raw, want) {
		t.Errorf("a quote in a node name must be escaped; wanted %s in:\n%s", want, e.raw)
	}
}
