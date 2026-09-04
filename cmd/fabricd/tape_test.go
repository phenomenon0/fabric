package main

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

var tapeT0 = time.Date(2026, 9, 4, 12, 0, 0, 0, time.UTC)

func tapeStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// finish submits a task and drives it to one of the three terminal states,
// through the real statements, so the journal it leaves is the journal
// production leaves.
func finish(t *testing.T, st *store.Store, now time.Time, cap string, req []byte, how string) string {
	t.Helper()
	id, _, err := st.Submit(now, store.Submission{
		// RequestFP is the digest of the request TYPE, so it is deliberately
		// the same for every task here: what varies is the request itself,
		// which is what the grading key has to be built from.
		Queue: "interactive", Capability: cap, Request: req, RequestFP: []byte("type-fp"),
		Requires: map[string]int64{"cpu_milli": 1000}, Idempotent: true, MaxAttempts: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Admit(now, id); err != nil {
		t.Fatal(err)
	}
	epoch, err := st.Lease(now, id, "omen.a", now.Add(time.Minute), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatal(err)
	}
	switch how {
	case "succeeded":
		err = st.Commit(now, id, epoch, "omen.a", []byte("ok"), "", nil)
	case "failed":
		err = st.Fail(now, id, epoch, "omen.a", &fabricv0.Error{Code: "NO_WORKER", Message: "secret handler words"}, false, 0)
	case "cancelled":
		_, _, err = st.Cancel(now, id, "operator")
	default:
		t.Fatalf("unknown terminal state %q", how)
	}
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// The corpus can only close a fabric run if fabric closes it: agentd's recovery
// sweep is filtered to its own harness precisely so it never invents an outcome
// for a foreign one. A finalized task that leaves no RUN_* event is a run that
// stays open forever, and nothing downstream would ever report it.
func TestEveryFinalizedTaskGetsExactlyOneTerminalEvent(t *testing.T) {
	st := tapeStore(t)
	tp := &taper{st: st, log: slog.New(slog.DiscardHandler)}

	for _, state := range []string{"succeeded", "failed", "cancelled"} {
		id := finish(t, st, tapeT0, "probe.echo", []byte{1, 2, 3}, state)
		task, err := st.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		evs, err := tp.eventsFor(task)
		if err != nil {
			t.Fatal(err)
		}
		terminals := 0
		for _, e := range evs {
			if e.Type == "RUN_COMPLETED" || e.Type == "RUN_FAILED" || e.Type == "RUN_CANCELLED" {
				terminals++
				if want := terminalOf[state]; e.Type != want {
					t.Fatalf("%s finished as %s, want %s", state, e.Type, want)
				}
				if e.TS != task.FinalizedAt.UnixMilli() {
					t.Fatalf("%s terminal event is stamped %d, not when the task finalized (%d)", state, e.TS, task.FinalizedAt.UnixMilli())
				}
			}
			// Fabric's own vocabulary is not agentd's. A name that reaches the
			// wire unmapped comes back a 400 and takes the whole batch with it.
			if _, native := tapeVocabulary[e.Type]; native {
				t.Fatalf("%s: %q reached the wire as a fabric name", state, e.Type)
			}
			if e.Metadata["native"] == nil || e.Metadata["harness"] != "fabric" {
				t.Fatalf("%s: %s carries %v, and PLACEMENT_DECIDED is unreadable without both", state, e.Type, e.Metadata)
			}
			if e.Payload != nil {
				t.Fatalf("%s: %s carries a payload; the tape is metadata only", state, e.Type)
			}
			if e.DedupeKey == "" {
				t.Fatalf("%s: %s has no dedupe key, so a redelivery doubles it", state, e.Type)
			}
		}
		if terminals != 1 {
			t.Fatalf("%s produced %d terminal events, want exactly 1: %v", state, terminals, evs)
		}
	}
}

// The handler's own words must not leave the cell. The §4.2 code is what a
// query groups on; the message is where a prompt, a path or a filename ends up.
func TestTheTapeCarriesTheCodeAndNotTheMessage(t *testing.T) {
	st := tapeStore(t)
	tp := &taper{st: st, log: slog.New(slog.DiscardHandler)}
	id := finish(t, st, tapeT0, "probe.echo", []byte{9}, "failed")
	task, err := st.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	evs, err := tp.eventsFor(task)
	if err != nil {
		t.Fatal(err)
	}
	sawCode := false
	for _, e := range evs {
		for k, v := range e.Metadata {
			if s, ok := v.(string); ok && s == "secret handler words" {
				t.Fatalf("%s.%s carried the error message off the box", e.Type, k)
			}
		}
		if e.Metadata["code"] == "NO_WORKER" {
			sawCode = true
		}
	}
	if !sawCode {
		t.Fatal("the failure reached the corpus with no §4.2 code, so nothing can group on why it failed")
	}
}

// The cursor is (finalized_at, task_id) because finalized_at is milliseconds and
// two tasks ending in the same one is ordinary. A cursor on the timestamp alone
// either re-sends a whole millisecond forever or steps over the tasks it shares.
func TestTheCursorPassesTasksThatFinishInTheSameMillisecond(t *testing.T) {
	st := tapeStore(t)
	want := map[string]bool{}
	for i := 0; i < 5; i++ {
		want[finish(t, st, tapeT0, "probe.echo", []byte{byte(i)}, "succeeded")] = false
	}

	var c tapeCursor
	seen := 0
	for {
		got, err := st.Finalized(c.FinalizedMS, c.TaskID, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 {
			break
		}
		id := got[0].ID
		if _, ok := want[id]; !ok {
			t.Fatalf("the cursor returned %s, which was never submitted", id)
		}
		if want[id] {
			t.Fatalf("the cursor returned %s twice", id)
		}
		want[id] = true
		seen++
		if seen > len(want) {
			t.Fatal("the cursor never advanced")
		}
		c = tapeCursor{FinalizedMS: got[0].FinalizedAt.UnixMilli(), TaskID: id}
	}
	for id, ok := range want {
		if !ok {
			t.Fatalf("the cursor stepped over %s: it finalized in a millisecond it shared", id)
		}
	}
}

// The grading key is what makes GROUP BY (task_id, harness) return pairs. The
// run token cannot be it: it hashes the task id, so every run is its own group.
func TestTheGradingKeyGroupsTheSameCallAcrossRuns(t *testing.T) {
	st := tapeStore(t)
	a := finish(t, st, tapeT0, "llm.generate", []byte(`{"prompt":"hi"}`), "succeeded")
	b := finish(t, st, tapeT0.Add(time.Hour), "llm.generate", []byte(`{"prompt":"hi"}`), "succeeded")
	c := finish(t, st, tapeT0, "llm.generate", []byte(`{"prompt":"bye"}`), "succeeded")
	d := finish(t, st, tapeT0, "probe.echo", []byte(`{"prompt":"hi"}`), "succeeded")

	key := func(id string) string {
		task, err := st.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if task.RunToken == "" {
			t.Fatal("no run token was minted; this test's premise is stale")
		}
		return gradingKey(task)
	}
	if key(a) != key(b) {
		t.Fatalf("the same call an hour apart got two keys (%s vs %s): nothing would ever be compared", key(a), key(b))
	}
	if key(a) == key(c) {
		t.Fatal("two different requests share a key: the corpus would grade them as one task, which is exactly what request_fp would have done")
	}
	if key(a) == key(d) {
		t.Fatal("two different capabilities share a key")
	}
	if key(a) == "" {
		t.Fatal("a task with a request was reported ungraded")
	}

	ungraded, err := st.Get(finish(t, st, tapeT0, "probe.echo", nil, "succeeded"))
	if err != nil {
		t.Fatal(err)
	}
	if gradingKey(ungraded) != "" {
		t.Fatalf("a task with no request got the key %q instead of an honest ungraded", gradingKey(ungraded))
	}
}

// A placement record that does not say where the work ran records nothing. By
// the time a task finalizes its lease columns are null — Commit and Fail clear
// them — so the node has to come from the ASSIGNED row or not at all.
func TestPlacementAndOutcomeBothNameTheNodeThatRanIt(t *testing.T) {
	st := tapeStore(t)
	tp := &taper{st: st, log: slog.New(slog.DiscardHandler)}
	task, err := st.Get(finish(t, st, tapeT0, "probe.echo", []byte(`{"x":1}`), "succeeded"))
	if err != nil {
		t.Fatal(err)
	}
	if task.LeaseOwner != "" || task.LeaseNode != "" {
		t.Fatal("the finalized row still holds its lease; this test would pass without reading ASSIGNED at all")
	}
	evs, err := tp.eventsFor(task)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, e := range evs {
		if e.Type != "PLACEMENT_DECIDED" && e.Type != "RUN_COMPLETED" {
			continue
		}
		seen++
		if e.Metadata["worker"] != "omen.a" {
			t.Fatalf("%s says the worker was %v, not the one that leased it", e.Type, e.Metadata["worker"])
		}
		if e.Metadata["node"] != "omen" {
			t.Fatalf("%s says the node was %v; routing cannot be learned from a placement with no node", e.Type, e.Metadata["node"])
		}
	}
	if seen != 2 {
		t.Fatalf("found %d of the 2 events that must name the node", seen)
	}
}
