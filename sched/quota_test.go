package sched_test

import (
	"context"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

const gib = int64(1) << 30

// §7's quota is a VRAM ceiling, and VRAM is the resource the whole fabric
// exists to arbitrate (§8.2, Invariant XI). The existing quota test charges it
// against *eligible* rows; this one charges it against a task that is actually
// leased and running, which is the other half of ReservedByQueue and the half
// that matters on a GPU: 20 GiB is in flight, 9 more would be 29 on a 24 GiB
// card, and the answer must be "wait", not "swap and OOM".
//
// It also pins the two things a caller can act on. The hold is visible to Watch
// with a retry_after (§4.2: a retryable error that does not say when is a busy
// loop), and the wait ends by itself — one admission tick after the running
// task frees its reservation, with nobody re-submitting anything.
func TestAVRAMQuotaHoldsTheSecondModelUntilTheFirstFinishes(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	// The card is big enough for both tasks one after the other and for
	// neither of them together, so nothing but the quota can be the reason.
	w := f.addGPUWorker("gpu0", 24*gib)

	big := f.submitGPU("big", 20*gib)
	f.cycle()
	w.waitRan("big")
	f.waitState(big, "running")

	small := f.submitGPU("small", 9*gib)
	f.cycle()

	got := f.get(small)
	if got.State != "pending" {
		t.Fatalf("second task is %q, want pending: 20 GiB is leased and 9 more would be "+
			"29 GiB against a 24 GiB quota", got.State)
	}
	if got.Error.GetCode() != "ADMISSION_REJECTED" || !got.Error.GetRetryable() {
		t.Fatalf("held task carries %v, want a retryable ADMISSION_REJECTED", got.Error)
	}
	if !strings.Contains(got.Error.GetMessage(), "quota") {
		t.Errorf("reason = %q; it has to name the quota, or an operator raises max_running "+
			"and nothing changes", got.Error.GetMessage())
	}
	if ra := got.Error.GetRetryAfterMs(); ra != uint32(sched.CycleEvery/time.Millisecond) {
		t.Errorf("retry_after = %d ms, want %d: a retryable hold with no retry_after is a "+
			"caller polling as fast as it can", ra, sched.CycleEvery/time.Millisecond)
	}
	// The hold is on the journal too, which is what Watch replays: a caller
	// that subscribed after the cycle still learns why it is waiting.
	if n := f.countEvents(small, "HELD"); n != 1 {
		t.Errorf("HELD events = %d, want 1", n)
	}

	// Nothing re-submits and nothing retries: the first task finishes, the
	// reservation is cleared with it, and the next admission tick lets the
	// second through.
	w.releaseAll()
	f.waitState(big, "succeeded")
	f.clk.Advance(sched.CycleEvery)
	f.cycle()

	if got := f.get(small); got.State == "pending" {
		t.Fatalf("second task is still pending one tick after the first finished (%v): the "+
			"quota counts live work, and a queue that never re-checks it is a deadlock",
			got.Error)
	}
	w.waitRan("small")
}

// submitGPU enqueues one task into the `gpu` queue with its own VRAM
// requirement, which the coordinator copies into reserved_json when it leases.
func (f *fx) submitGPU(label string, vram int64) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: "gpu", Capability: "llm.generate", RequestFP: []byte("fp"),
		Request: []byte(label), Requires: map[string]int64{"vram_bytes": vram},
		Idempotent: true, MaxAttempts: 3,
	})
	if err != nil {
		f.t.Fatalf("submit %s: %v", label, err)
	}
	return id
}

// addGPUWorker is addWorker with a VRAM ledger instead of a CPU one. The
// capability advertises no requirement of its own: what a task needs is the
// task's, and the worker's ledger is what it has (§8.3).
func (f *fx) addGPUWorker(id string, vram int64) *tw {
	f.t.Helper()
	w := &tw{
		f: f, id: id, ran: make(chan string, 8), done: make(chan doneMsg, 8),
		ctxs: map[string]context.Context{}, starts: map[string]int{},
		release: make(chan struct{}), blocking: true,
	}
	w.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: id, Node: id, BootID: "boot",
		Total: map[string]int64{"vram_bytes": vram}, MaxConcurrency: 4,
		Now: f.clk.Now, Log: quiet(),
		OnDone: func(task string, err error) { w.done <- doneMsg{task, err} },
	})
	w.w.Register(&fabricv0.Capability{
		Name: "llm.generate", Idempotent: true, RequestFp: []byte("fp"),
	}, w.handle)
	if err := w.w.Serve(f.ctx); err != nil {
		f.t.Fatalf("serve %s: %v", id, err)
	}
	f.t.Cleanup(func() {
		w.releaseAll()
		w.w.Close()
	})
	return w
}
