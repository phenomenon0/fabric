package sched_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// TestExplainNamesTheFilterThatDropped is the reason Explain exists: an agent
// asking "where would this run" is really asking "and if nowhere, why not".
// Before this, a task that matched no worker sat eligible with error_json NULL
// (place.go's own note at the NO_WORKER branch), so the two failures an
// operator can actually act on — nobody provides this, and everybody who does
// is full — were indistinguishable from each other and from a slow cycle.
//
// It also pins the split: Explain must reach its verdict through the same rank
// the coordinator places with. If someone re-implements the filter here, this
// test still passes but the dry run starts lying, so the assertions below are
// on the *reasons*, which only the real filters produce.
func TestExplainNamesTheFilterThatDropped(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	clk := &clock{now: t0}
	b := inproc.New()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	co := sched.New(sched.Config{Store: st, Bus: b, Cell: "home", Now: clk.Now, Log: quiet()})
	if err := co.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { co.Close() })

	// Two workers, one of each interesting kind: one provides the capability,
	// one does not provide it at all.
	spawn := func(id, node, capName string) {
		t.Helper()
		w := worker.New(worker.Config{
			Bus: b, Cell: "home", ID: id, Node: node, BootID: "boot1",
			Total: oneCPU, MaxConcurrency: 1, Now: clk.Now, Log: quiet(),
		})
		if err := w.Register(&fabricv0.Capability{
			Name: capName, Requires: &fabricv0.Resources{Units: oneCPU}, RequestFp: []byte("fp"),
		}, func(_ context.Context, req []byte) ([]byte, error) { return req, nil }); err != nil {
			t.Fatal(err)
		}
		if err := w.Serve(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { w.Close() })
		if err := w.Heartbeat(ctx, clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	spawn("omen.boot1", "omen", "test.echo")
	spawn("pi.boot1", "pi", "test.other")

	ask := &store.Task{
		Queue: "default", Capability: "test.echo",
		Requires: oneCPU, RequestFP: []byte("fp"), MaxAttempts: 1,
	}
	p, err := sched.Explain(st, clk.Now(), ask)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Candidates) != 1 || p.Candidates[0].Worker != "omen.boot1" {
		t.Fatalf("candidates = %+v, want just omen.boot1", p.Candidates)
	}
	if p.Caveat == "" {
		t.Fatal("no caveat: a dry run presented as a guarantee is worse than no dry run")
	}
	whyNot := func(worker string) string {
		t.Helper()
		for _, r := range p.Rejected {
			if r.Worker == worker {
				return r.Why
			}
		}
		t.Fatalf("worker %q is neither a candidate nor rejected: %+v", worker, p.Rejected)
		return ""
	}
	if why := whyNot("pi.boot1"); !strings.Contains(why, "does not advertise") {
		t.Fatalf("pi.boot1 rejected for %q, want the missing-capability reason", why)
	}

	// Same question, more than the fleet has. The provider must now be
	// rejected for headroom — not silently absent, and not for the wrong
	// reason, which is what a hand-rolled second filter would drift into.
	ask.Requires = map[string]int64{"cpu_milli": 9000}
	p, err = sched.Explain(st, clk.Now(), ask)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Candidates) != 0 {
		t.Fatalf("candidates = %+v, want none: the task needs 9x the fleet", p.Candidates)
	}
	if why := whyNot("omen.boot1"); !strings.Contains(why, "no room") {
		t.Fatalf("omen.boot1 rejected for %q, want a headroom reason", why)
	}

	// A dead worker is a different answer from a busy one, and the whole
	// point of Explain is that an agent can tell them apart.
	ask.Requires = oneCPU
	clk.Advance(2 * sched.WorkerDeadAfter)
	p, err = sched.Explain(st, clk.Now(), ask)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Candidates) != 0 {
		t.Fatalf("candidates = %+v after %v without a heartbeat, want none", p.Candidates, 2*sched.WorkerDeadAfter)
	}
	if why := whyNot("omen.boot1"); !strings.Contains(why, "heartbeat") {
		t.Fatalf("omen.boot1 rejected for %q, want the liveness reason", why)
	}
}
