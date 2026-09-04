//go:build live

// Package live holds fabric's real-hardware test suite. This file's slice of
// it is heterogeneous throughput routing: whether placement, left to run an
// unconstrained backlog across two real nodes of different real inference
// speed, ends up giving the faster one disproportionately more of the work.
//
// That property cannot be tested on a fake clock. A fake clock can advance
// instantly and deterministically, so a test double can report "this worker
// took 2s" and "this one took 5s" on command — but score()'s load term
// (sched/place.go) only produces a lasting split if a worker that is really
// still busy is really still occupying a running slot while the scheduler's
// real sched.CycleEvery ticks past it and re-scores against a real rival that
// really finished sooner. The causal chain under test is: a real model server
// generates tokens at its own real rate, a real worker process holds a real
// HTTP request open for that long, the coordinator's real placement cycle
// races that against another real node doing the same, and only the sum of
// those real durations decides who wins the next task. Injecting synthetic
// per-node durations into a mock would test whether the mock reports what it
// was told to report, not whether real hardware differences survive the trip
// through score() into an observable completion count.
package live

import (
	"context"
	"database/sql"
	"log/slog"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
)

const (
	// heteroFedLlamaURL is fedora-1's llama.cpp server, on fedora-1 only — like
	// mlxURL and swapURL, the worker that dials it runs on the same box, so
	// this is never reached over the Tailscale link, only over that worker's
	// own localhost.
	heteroFedLlamaURL = "http://127.0.0.1:8081"

	// heteroTokens is the max_tokens ceiling for every task in the batch. It is
	// paired with longPrompt rather than the suite's short `prompt`, and that
	// pairing is load-bearing: under the short prompt both models say what
	// they have to say in about a dozen tokens and stop on EOS regardless of
	// which node ran it, which would make per-task wall time mostly fixed
	// per-request overhead (scheduling, HTTP, network RTT) and only
	// incidentally generation speed — collapsing exactly the signal this test
	// exists to measure. longPrompt is written to keep answering past any
	// reasonable ceiling, and 64 was chosen (over the existing maxTokens=32)
	// to widen the gap between the two nodes' per-task time without pushing
	// batch drain time uncomfortably close to drainBudget: measured
	// single-stream on 2026-09-03 (see heteroMinRatio), 64 tokens costs
	// depths-mac ~0.74s and fedora-1 ~2.09s.
	heteroTokens = 64

	// heteroBatch is the batch this is measured over. 100 is enough tokens per
	// node for tok/s_stream to average out per-request overhead, and it keeps
	// the worst-case wall time (the slow node serially running its entire half,
	// ~104s) safely under drainBudget. It was originally sized so that a
	// completed-task split of 65/35 would be three standard deviations off a
	// Binomial(100, 0.5) null; the split turned out to be exactly 50/50 with no
	// spread at all, because placement alternates deterministically rather than
	// flipping a coin — which is why the split is now reported, not asserted.
	heteroBatch = 100

	// heteroMinRatio is the pass/fail line for the two nodes' tok/s_stream.
	// Measured single-stream throughput on this fleet, 2026-09-03, forcing the
	// full token budget with longPrompt so neither server could stop early on
	// EOS (max_tokens=128): depths-mac 128 tokens/1.478s = 86.6 tok/s, fedora-1
	// 128 tokens/4.18s = 30.6 tok/s — a 2.83x ratio. 1.8 sits well under that,
	// leaving room for concurrent-request contention (four requests in flight
	// per node at a time, the workers' default -max-concurrency) to compress
	// it. Under the whole batch it measured 2.42x, inside that margin.
	//
	// It was originally the line for the completed-task ratio; see this test's
	// doc comment for the measurement that moved it onto the number §21 says
	// is row 2b's criterion.
	heteroMinRatio = 1.8

	// heteroMinTokenFrac guards the measurement itself, not the hypothesis: if
	// longPrompt answered well under heteroTokens on either node despite its
	// "do not stop early" instruction, this batch measured fixed per-request
	// overhead instead of real generation throughput, and a ratio computed
	// from it would not mean what heteroMinRatio's comment says it means. 0.8
	// is slack for the occasional short answer, not a claim every task must
	// hit the ceiling exactly.
	heteroMinTokenFrac = 0.8
)

// heteroFleet is TestHeteroThroughput's two-node fleet: the suite's existing
// depths-mac (fast) via the embedded *fleet, plus fedora-1 (slow) added here.
// Deliberately not three nodes: omen currently runs no warmed model server (a
// fact this test only established by a read-only ssh/curl probe, since
// starting one is outside what a live test run right now is allowed to touch)
// and the Pi has no llm.generate capability at all, so neither can stand in
// as the second half of a throughput comparison without either lying about
// which node is faster or falling back to probe.echo, which has no real
// per-node speed to track in the first place.
type heteroFleet struct {
	*fleet
	fed      Host
	fedArgs  []string
	fedModel string
}

// TestHeteroThroughput is BLUEPRINT §17's per-node tok/s criterion (row 2b)
// turned into a routing claim: not just "the trace can report a number per
// node", but "the number of tasks each node gets tracks that number".
//
// Null hypothesis: if placement did not track how fast a candidate actually
// finishes work, the fast and slow node would each complete close to half of
// heteroBatch. Nothing besides real throughput differentiates them here —
// every other term in score() (sched/place.go) is neutralized by
// construction:
//
//   - Both tasks are submitted with submitAny: no Attr("model", ...), so §8's
//     capability filter never runs and both nodes are candidates for every
//     task.
//   - Both nodes report loaded=true for the whole run. adapters/openai/
//     openai.go's caps() sets loaded from whether GET /v1/models keeps
//     answering (a.fails < probeGiveUp), not from which model is listed or
//     how many — so score()'s +50 residency term applies equally to both
//     once each server is merely up, and it stays that way as long as both
//     keep answering their model list.
//   - Neither Attr constrains scope, and locality (§8's +30*localFrac) has
//     nothing to score on identical, input-free generate requests.
//   - Both workers run at the same default -max-concurrency and the same
//     `agents` queue: nothing about admission favors one side.
//
// That leaves score()'s load term, -20*running/maxConcurrency, as the only
// thing that can differ between the two candidates — and the hypothesis this
// test was first written on was that it would differ *by throughput*, since a
// worker that finishes its generations sooner frees its running slot sooner.
//
// Measured on this fleet 2026-09-03, that hypothesis is false. 100 tasks split
// depths-mac 50 / fedora-1 50 — exactly even, without any of the binomial
// spread a coin flip would show — while the nodes' tok/s_stream differed by
// 2.4x and fedora-1 stayed busy 141.6s against depths-mac's 58.4s. The load
// term is a queue-depth balancer, not a throughput one: place.go increments
// p.running[w.ID] as it deals each task *within* one cycle, so two nodes at
// equal max_concurrency alternate deterministically, and the slower one simply
// holds its half of the batch longer. §8 says as much outright — "Latency is
// an attribute, not a score term: adapters advertise latency_ms_p50 and callers
// that care constrain on it" — so this is the scheduler working as specified.
//
// What this test asserts is therefore the criterion §17 row 2b actually names,
// per-node tok/s, in the form §21's 2026-09-02 row settled on: tok/s_stream,
// tokens over the summed STARTED->COMPLETED spans of the winning epoch, which
// is a fact about the hardware. §21 rejected tok/s_node for this exact reason,
// that it "moves with the node's concurrency and with how the queue fed it".
// The completed-task split is printed beside it as the finding it is, and
// deliberately not asserted: pinning it would cement throughput-blind placement
// as intended behaviour, and that is a call for §21 to make rather than one a
// live test should make by assertion.
func TestHeteroThroughput(t *testing.T) {
	hf := setupHetero(t)

	ids := hf.submitAny(t, heteroBatch, heteroTokens, longPrompt)

	started := time.Now()
	hf.awaitAll(t, ids, drainBudget)
	t.Logf("hetero: %d tasks drained in %.1fs", len(ids), time.Since(started).Seconds())

	type agg struct {
		done   int
		tokens int64
		runMS  int64
		models map[string]int
	}
	by := map[string]*agg{}
	for _, id := range ids {
		o := hf.outcome(t, id)
		// Nothing in this test kills or freezes a worker, so on an undisturbed
		// fleet both of these should always read zero and one; anything else
		// means the fabric ran (and here, counted) more than one attempt for a
		// single task, which would also corrupt the completion tally below.
		if o.expired != 0 {
			t.Errorf("task %s lost %d lease(s) with both nodes healthy; nothing in this test interrupted "+
				"a worker, so the lease was reaped from one that was still running it", id, o.expired)
		}
		if o.attempts != 1 {
			t.Errorf("task %s was assigned %d times on an undisturbed fleet; every attempt past the first "+
				"is a generation the fabric ran and threw away, and it also double-counts toward the "+
				"completion ratio this test measures", id, o.attempts)
		}
		a := by[o.node]
		if a == nil {
			a = &agg{models: map[string]int{}}
			by[o.node] = a
		}
		a.done++
		a.tokens += int64(o.tokens)
		a.runMS += o.runMS
		a.models[o.model]++
	}

	fast, slow := by["depths-mac"], by[fedNode]
	if fast == nil || fast.done == 0 {
		t.Fatalf("depths-mac completed none of the %d tasks; the ratio this test checks is undefined "+
			"without a baseline on the fast node", heteroBatch)
	}
	if slow == nil || slow.done == 0 {
		t.Fatalf("fedora-1 completed none of the %d tasks; either it never became a placement candidate "+
			"(check its advert and loaded state) or the load term starved it completely, which is a "+
			"stronger failure than the ratio check below is meant to catch", heteroBatch)
	}

	stream := map[string]float64{}
	for _, side := range []struct {
		node string
		a    *agg
	}{{"depths-mac", fast}, {fedNode, slow}} {
		a := side.a
		busy := float64(a.runMS) / 1000
		avgTok := float64(a.tokens) / float64(a.done)
		var tokPerSec float64
		if busy > 0 {
			tokPerSec = float64(a.tokens) / busy
		}
		stream[side.node] = tokPerSec
		t.Logf("hetero: node=%s completed=%d completion_tokens=%d avg_tokens/task=%.1f busy=%.1fs "+
			"tok/s_stream=%.1f models=%v", side.node, a.done, a.tokens, avgTok, busy, tokPerSec, a.models)
		if avgTok < heteroMinTokenFrac*heteroTokens {
			t.Errorf("%s averaged %.1f completion tokens/task, well under heteroTokens=%d: longPrompt "+
				"stopped early often enough that this batch measured fixed per-request overhead rather "+
				"than real generation throughput, so the completion ratio below cannot be trusted as a "+
				"throughput measurement", side.node, avgTok, heteroTokens)
		}
	}

	// The criterion: per-node tok/s_stream, which is a property of the machine
	// and its server, not of how the queue fed it.
	fastTPS, slowTPS := stream["depths-mac"], stream[fedNode]
	if fastTPS <= 0 || slowTPS <= 0 {
		t.Fatalf("tok/s_stream is %.1f on depths-mac and %.1f on %s: a zero means the ledger carried no "+
			"STARTED->COMPLETED span or no completion_tokens for a node that completed work, which "+
			"makes §17 row 2b's number unmeasurable on this run rather than merely disappointing",
			fastTPS, slowTPS, fedNode)
	}
	streamRatio := fastTPS / slowTPS
	t.Logf("hetero: tok/s_stream depths-mac=%.1f %s=%.1f ratio=%.2f (want >= %.1f)",
		fastTPS, fedNode, slowTPS, streamRatio, heteroMinRatio)
	if streamRatio < heteroMinRatio {
		t.Errorf("per-node tok/s_stream ratio %.2f is below heteroMinRatio %.1f (depths-mac %.1f vs %s "+
			"%.1f): single-stream measurement on 2026-09-03 put these two servers 2.83x apart, so a "+
			"ratio this flat means either the fast node is contended by work this test did not submit "+
			"or the spans the ledger reports no longer bound the generation they name",
			streamRatio, heteroMinRatio, fastTPS, fedNode, slowTPS)
	}

	// The split: recorded, never asserted. See this test's doc comment for why
	// an even split here is §8 working as specified rather than a regression.
	split := float64(fast.done) / float64(slow.done)
	t.Logf("hetero: FINDING — depths-mac completed %d/%d and %s completed %d/%d (split %.2f) while "+
		"running %.2fx faster per stream: placement divided this batch by queue depth, not by speed, "+
		"which is §8's \"latency is an attribute, not a score term\" as built. A throughput-aware "+
		"placement would need a new score term and a §21 row; this test does not assume one.",
		fast.done, heteroBatch, fedNode, slow.done, heteroBatch, split, streamRatio)
}

// ---- setup -----------------------------------------------------------------

func setupHetero(t *testing.T) *heteroFleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Preflight, fatal rather than skipped: see host_test.go/two_node_test.go
	// for why a live suite that quietly checked nothing is worse than one that
	// fails loudly and names what it found.
	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s",
			coordPort, err, out)
	} else {
		ln.Close()
	}

	mac := Host{Addr: macAddr}
	mac.Run(t, "curl -sf --max-time 5 "+mlxURL+"/v1/models > /dev/null")
	mac.MustIdle(t)

	fed := Host{Addr: fedAddr}
	fed.Run(t, "curl -sf --max-time 5 "+heteroFedLlamaURL+"/v1/models > /dev/null")
	fed.MustIdle(t)

	// darwin/arm64 for the Mac and linux/amd64 for fedora-1 — the same pair
	// four_node_test.go builds `omenBin` under and then runs unmodified on its
	// own `fed` host, since fedora-1 and omen share an architecture.
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	fedBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
	dbPath := filepath.Join(dir, "fabric.db")
	assigns := &assignLog{Handler: slog.Default().Handler(), rec: &assignRecs{}}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b,
		Log: slog.New(assigns),
	})
	if err != nil {
		b.Close()
		t.Fatalf("fabric.Open (coordinator): %v", err)
	}
	t.Cleanup(func() { f.Close(); b.Close() })

	// Read-only pool over the same ledger file: every assertion in
	// TestHeteroThroughput reads what the coordinator actually recorded, not
	// this test's own memory of what it submitted.
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	hf := &heteroFleet{fleet: &fleet{f: f, db: db, mac: mac, assigns: assigns}, fed: fed}

	hf.macArgs = []string{
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "openai", "-openai.base", mlxURL, "-openai.server", "mlx",
	}
	mac.Send(t, macBin)
	t.Cleanup(func() { mac.Stop(t); mac.Idle(t); mac.Purge(t) })
	mac.Start(t, hf.macArgs...)

	// fedora-1 gets the same adapter and the same unset -max-concurrency
	// default as depths-mac — everything but node name, dial address and the
	// model server it fronts is identical between the two, which is what
	// isolates real inference speed as the only remaining variable between
	// them (see TestHeteroThroughput's doc comment).
	hf.fedArgs = []string{
		"-nats", fedNats, "-cell", liveCell, "-node", fedNode,
		"-adapters", "openai", "-openai.base", heteroFedLlamaURL, "-openai.server", "llama.cpp",
	}
	fed.Send(t, fedBin)
	t.Cleanup(func() { fed.Stop(t); fed.Idle(t); fed.Purge(t) })
	fed.Start(t, hf.fedArgs...)

	// Each node's own advert, not an assumption: this is also where the test
	// would fail loudly, naming the node, if either server stopped answering
	// between the setup probe above and the worker actually starting.
	hf.macModel, _ = hf.advertised(t, "depths-mac", 15*time.Second, func() string { return hf.mac.Log(t) })
	hf.fedModel, _ = hf.advertised(t, fedNode, 15*time.Second, func() string { return hf.fed.Log(t) })
	if hf.macModel == hf.fedModel {
		t.Fatalf("both nodes advertise %q as their loaded model; the placement mechanism this test relies "+
			"on may still hold, but it can no longer be told apart from residency preference alone", hf.macModel)
	}
	t.Logf("hetero: depths-mac=%s fedora-1=%s", hf.macModel, hf.fedModel)
	return hf
}
