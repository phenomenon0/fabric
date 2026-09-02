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
	return f.submitGPUTo("gpu", label, vram)
}

func (f *fx) submitGPUTo(queue, label string, vram int64) string {
	f.t.Helper()
	id, _, err := f.st.Submit(f.clk.Now(), store.Submission{
		Queue: queue, Capability: "llm.generate", RequestFP: []byte("fp"),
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

// §17 row 4's own criterion: `batch` stays pending with ADMISSION_REJECTED
// while `interactive` holds VRAM, and is admitted within 10 s of the release.
//
// The two queues are the point. VRAM is one physical card and all four queues
// draw from it, so a quota charged only against its own queue's rows cannot
// express "the card is full" at all: interactive's 20 GiB was invisible to
// batch, batch was admitted and became eligible, and the refusal — if it came
// at all — came later from the worker's ledger, in a different state, with no
// ADMISSION_REJECTED anywhere for an operator to read.
func TestABatchTaskWaitsWhileAnotherQueueHoldsTheCard(t *testing.T) {
	f := newFx(t)
	// Only `batch` declares the ceiling; `interactive` is uncapped, exactly as
	// §7's table has it. The quota still has to see interactive's reservation.
	if err := f.st.SetQueue(store.Queue{
		ID: "batch", Weight: 1, MaxRunning: ptrInt64(2),
		Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	w := f.addGPUWorker("gpu0", 24*gib)

	live := f.submitGPUTo("interactive", "chat", 20*gib)
	f.cycle()
	w.waitRan("chat")
	f.waitState(live, "running")

	video := f.submitGPUTo("batch", "ltx-video", 9*gib)
	f.cycle()

	got := f.get(video)
	if got.State != "pending" {
		t.Fatalf("batch task is %q, want pending: interactive holds 20 GiB of the same "+
			"24 GiB card, so admitting 9 more is a promise the GPU cannot keep", got.State)
	}
	if got.Error.GetCode() != "ADMISSION_REJECTED" || !got.Error.GetRetryable() {
		t.Fatalf("held task carries %v, want a retryable ADMISSION_REJECTED", got.Error)
	}

	// Released, and admitted on the next tick — 5 s of fabric time, inside
	// row 4's 10 s — with nobody re-submitting anything.
	w.releaseAll()
	f.waitState(live, "succeeded")
	f.clk.Advance(sched.CycleEvery)
	f.cycle()
	if got := f.get(video); got.State == "pending" {
		t.Fatalf("batch task is still pending one tick after the card freed (%v)", got.Error)
	}
	w.waitRan("ltx-video")
}

// A queue at max_running refuses with the same retryable code as a quota does,
// so it owes the caller the same retry_after: §4.2's whole argument for the
// field is that a retryable error which does not say when is a busy loop, and
// nothing in §7 makes that true of one of the two reasons and not the other.
//
// It also pins the reason itself. The two refusals share a code, so a hold that
// is never rewritten when the real blocker changes leaves an operator raising
// max_running against a message that no longer applies.
func TestAQueueAtMaxRunningSaysWhenToComeBack(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "gpu", Weight: 1, MaxRunning: ptrInt64(1)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	w := f.addGPUWorker("gpu0", 24*gib)

	first := f.submitGPU("first", 1*gib)
	f.cycle()
	w.waitRan("first")
	f.waitState(first, "running")

	second := f.submitGPU("second", 1*gib)
	f.cycle()

	got := f.get(second)
	if got.State != "pending" || got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Fatalf("second task is %q with %v, want pending / ADMISSION_REJECTED", got.State, got.Error)
	}
	if !strings.Contains(got.Error.GetMessage(), "max_running") {
		t.Errorf("reason = %q, want it to name max_running", got.Error.GetMessage())
	}
	if ra := got.Error.GetRetryAfterMs(); ra != uint32(sched.CycleEvery/time.Millisecond) {
		t.Errorf("retry_after = %d ms, want %d: a retryable hold with no retry_after is a "+
			"caller polling as fast as it can", ra, sched.CycleEvery/time.Millisecond)
	}

	// Now the quota, not the slot, is what refuses it. The stored reason has to
	// move with the blocker: it is the only thing an operator reads before
	// deciding which knob to turn.
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, MaxRunning: ptrInt64(4),
		Quota: map[string]int64{"vram_bytes": 1 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	f.cycle()
	if msg := f.get(second).Error.GetMessage(); !strings.Contains(msg, "quota") {
		t.Errorf("reason is still %q after max_running was raised; the queue now refuses it "+
			"for the quota and the row has to say so", msg)
	}
}

// A quota is a ceiling on the keys it names and silence about the rest. §7 says
// "quota_json NULL means unbounded"; the same reasoning has to apply per key,
// because the comparison used to be res.Fits(quota, used) and res.Fits reads a
// key missing from `have` as a ceiling of zero. That is right for a placement
// filter — an undeclared exclusive unit must not be silently available — and
// backwards here: one cpu_milli reserved anywhere in the cell overdrew a
// vram_bytes quota that never mentioned CPU, and every later admission into
// that queue was refused forever with a reason naming a resource the operator
// never capped.
func TestAQuotaIgnoresTheResourcesItDoesNotName(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	cpu := f.addWorker("cpu0", oneCPU, nil, true, true)
	gpu := f.addGPUWorker("gpu0", 24*gib)

	// Unrelated CPU work, in another queue, on another node: it holds
	// cpu_milli, which the gpu quota says nothing about.
	job := f.submit("job", true, 3)
	f.cycle()
	cpu.waitRan("job")
	f.waitState(job, "running")

	small := f.submitGPU("small", 1*gib)
	f.cycle()

	if got := f.get(small); got.State == "pending" {
		t.Fatalf("a 1 GiB task is %q under a 24 GiB vram quota (%v): the only thing "+
			"reserved anywhere is cpu_milli, which this quota does not cap",
			got.State, got.Error)
	}
	gpu.waitRan("small")
}

// The head of a queue keeps its place. A task held by the quota still charges
// its requirement against the cycle's running total, so the small tasks behind
// it can only take what is genuinely left over.
//
// Without that charge a trickle of 1 GiB tasks is admitted past a 9 GiB one for
// as long as the trickle lasts — which is §17 row 4's own case, ltx-video
// waiting behind smaller work, starving on the admission path §7 describes as
// "the oldest highest-priority pending task".
func TestAHeldHeadOfQueueIsNotOvertakenByTheTasksBehindIt(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	w := f.addGPUWorker("gpu0", 24*gib)

	// 20 GiB in flight leaves 4 GiB of the quota.
	big := f.submitGPU("big", 20*gib)
	f.cycle()
	w.waitRan("big")
	f.waitState(big, "running")

	// The head needs 9 GiB and cannot have it; the one behind it needs 1 GiB
	// and would fit in what is left. Submitted in this order so Pending returns
	// them in it.
	head := f.submitGPU("head", 9*gib)
	behind := f.submitGPU("behind", 1*gib)
	f.cycle()

	if got := f.get(head); got.State != "pending" || got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Fatalf("head is %q with %v, want pending / ADMISSION_REJECTED", got.State, got.Error)
	}
	if got := f.get(behind); got.State != "pending" {
		t.Fatalf("the 1 GiB task behind a held 9 GiB head is %q, want pending: the head's "+
			"requirement is charged against the cycle even though nothing was admitted, "+
			"or the head waits for as long as smaller work keeps arriving", got.State)
	}
	if got := f.get(behind).Error; got.GetCode() != "ADMISSION_REJECTED" {
		t.Errorf("the overtaken task carries %v, want a retryable ADMISSION_REJECTED: "+
			"Invariant VIII, a task stuck for a policy reason says which one", got)
	}

	// And the order is honoured on release: the head goes first.
	w.releaseAll()
	f.waitState(big, "succeeded")
	f.clk.Advance(sched.CycleEvery)
	f.cycle()
	if got := f.get(head); got.State == "pending" {
		t.Fatalf("head is still pending one tick after the card freed (%v)", got.Error)
	}
}

// ponytail ceiling, pinned rather than fixed: the quota is summed fleet-wide and
// compared against one queue's ceiling, because nothing in admission knows
// which node a task would be placed on. On one GPU node that is exactly right —
// every queue draws from the same card. On two it is conservative in the
// direction that leaves hardware idle: gpu1 is empty and its 20 GiB task waits
// on gpu0's reservation.
//
// This is here so the day someone groups Reserved() by node (§17 row 2b), the
// test that has to change is the one that documents why.
func TestAQuotaIsSummedAcrossNodesAndSoFleetWideCapacityGoesUnused(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	a := f.addGPUWorker("gpu0", 24*gib)
	f.addGPUWorker("gpu1", 24*gib)

	first := f.submitGPU("first", 20*gib)
	f.cycle()
	a.waitRan("first")
	f.waitState(first, "running")

	second := f.submitGPU("second", 20*gib)
	f.cycle()

	if got := f.get(second); got.State != "pending" {
		t.Fatalf("second task is %q, want pending. If this now passes, admission has "+
			"learned about nodes — delete the ponytail comment in admitQueue with it",
			got.State)
	}
}
