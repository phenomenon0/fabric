package sched_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

const gib = int64(1) << 30

// Admission deliberately seeds only one bounded page of eligible rows per
// queue. Rows beyond that page still precede new pending work, so the safe
// answer is to hold the pending head until the older page drains. Otherwise
// the unseen 65th GiB below disappears from the quota calculation and a 66th
// GiB is admitted against a 65 GiB ceiling.
func TestADeepEligibleQueueCannotOverbookQuotaPastTheSeedPage(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 65 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	for i := 0; i < 65; i++ {
		id := f.submitGPU("older-"+strconv.Itoa(i), gib)
		ok, err := f.st.Admit(f.clk.Now(), id)
		if err != nil || !ok {
			t.Fatalf("admit older task %d = %v, %v", i, ok, err)
		}
	}

	newer := f.submitGPU("newer", gib)
	f.cycle()
	got := f.get(newer)
	if got.State != "pending" || got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Fatalf("newer task is %q with %v, want pending / ADMISSION_REJECTED: "+
			"65 older eligible GiB already consume the 65 GiB quota", got.State, got.Error)
	}
}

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
	return f.addGPUWorkerOnNode(id, id, vram)
}

func (f *fx) addGPUWorkerOnNode(id, node string, vram int64) *tw {
	f.t.Helper()
	bootID := "boot"
	if id != node {
		bootID = id
	}
	workerID := node + "." + bootID
	w := &tw{
		f: f, id: workerID, ran: make(chan string, 8), done: make(chan doneMsg, 8),
		ctxs: map[string]context.Context{}, starts: map[string]int{},
		release: make(chan struct{}), blocking: true,
	}
	w.w = worker.New(worker.Config{
		Bus: f.bus, Cell: "home", ID: workerID, Node: node, BootID: bootID,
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

// A node may run several worker processes (for example one adapter per model),
// but a queue's per-node quota still describes the one physical GPU they
// share. Keying the quota ledger by worker ID gave every process a fresh 24
// GiB allowance and admitted 20+9 GiB onto the same card.
func TestAQuotaAggregatesMultipleWorkersOnTheSameNode(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	firstWorker := f.addGPUWorkerOnNode("model-a", "gpu-host", 24*gib)

	first := f.submitGPU("first", 20*gib)
	f.cycle()
	firstWorker.waitRan("first")
	f.waitState(first, "running")

	// A second backend can have free process-local capacity without creating a
	// second physical quota domain.
	f.addGPUWorkerOnNode("model-b", "gpu-host", 24*gib)
	second := f.submitGPU("second", 9*gib)
	f.cycle()

	got := f.get(second)
	if got.State != "pending" || got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Fatalf("second task is %q with %v, want pending / ADMISSION_REJECTED: workers "+
			"model-a and model-b share gpu-host, where 20+9 GiB exceeds 24 GiB", got.State, got.Error)
	}
}

// Physical capacity is a property of Node even when the queue has no policy
// quota. Starting a second adapter process on one host must not duplicate the
// GPU total each process reports to the coordinator.
func TestUnboundedQueueCannotDuplicateCapacityAcrossWorkersOnOneNode(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "unbounded", Weight: 1}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	firstWorker := f.addGPUWorkerOnNode("model-a", "gpu-host", 24*gib)
	first := f.submitGPUTo("unbounded", "first", 20*gib)
	f.cycle()
	firstWorker.waitRan("first")
	f.waitState(first, "running")

	f.addGPUWorkerOnNode("model-b", "gpu-host", 24*gib)
	second := f.submitGPUTo("unbounded", "second", 9*gib)
	f.cycle()
	got := f.get(second)
	if got.State != "eligible" || got.LeaseOwner != "" {
		t.Fatalf("second task is %q on %q, want eligible and unplaced: model-a and model-b "+
			"report one physical gpu-host, not two independent 24 GiB devices", got.State, got.LeaseOwner)
	}
}

func TestStaleWorkerCannotInflateLiveNodeCapacity(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{ID: "unbounded", Weight: 1}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	if err := f.st.UpsertWorker(f.clk.Now(), &fabricv0.Advert{
		WorkerId: "gpu-host.old", Node: "gpu-host", BootId: "old",
		Total: &fabricv0.Resources{Units: map[string]int64{"vram_bytes": 48 * gib}},
	}); err != nil {
		t.Fatalf("insert stale worker: %v", err)
	}
	f.clk.Advance(sched.WorkerDeadAfter + time.Second)
	firstWorker := f.addGPUWorkerOnNode("model-a", "gpu-host", 24*gib)
	first := f.submitGPUTo("unbounded", "first", 20*gib)
	f.cycle()
	firstWorker.waitRan("first")
	f.waitState(first, "running")

	f.addGPUWorkerOnNode("model-b", "gpu-host", 24*gib)
	second := f.submitGPUTo("unbounded", "second", 9*gib)
	f.cycle()
	got := f.get(second)
	if got.State != "eligible" || got.LeaseOwner != "" {
		t.Fatalf("second task is %q on %q: stale 48 GiB advert inflated a live 24 GiB node",
			got.State, got.LeaseOwner)
	}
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
	// §17 row 4a's criterion is that the VRAM quota was charged fleet-wide, and
	// the only thing that makes that visible to whoever is waiting is the
	// message: this hold is the batch queue's own ceiling on vram_bytes, not
	// its max_running slot, and the two are different knobs. A row that says
	// only "ADMISSION_REJECTED" sends an operator to raise the wrong one.
	if !strings.Contains(got.Error.GetMessage(), "vram_bytes") {
		t.Errorf("reason = %q, want it to name vram_bytes: the card is what is full, and "+
			"the queue also has a max_running that is not the blocker here",
			got.Error.GetMessage())
	}
	// And it says when to come back. The task is not re-submitted by anyone —
	// the cycle re-admits it — so a retryable hold with no retry_after is a
	// caller polling as fast as it can for the 5 s this takes (§4.2).
	if ra := got.Error.GetRetryAfterMs(); ra != uint32(sched.CycleEvery/time.Millisecond) {
		t.Errorf("retry_after = %d ms, want %d", ra, sched.CycleEvery/time.Millisecond)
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

// A quota names capacity on a candidate node, not one imaginary card spanning
// the fleet. Work already booked on gpu0 still counts across queues on gpu0,
// but it must not idle a separate gpu1 that has the same 24 GiB ceiling free.
func TestAQuotaUsesTheFreeCapacityOnASecondNode(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	a := f.addGPUWorker("gpu0", 24*gib)
	b := f.addGPUWorker("gpu1", 24*gib)

	first := f.submitGPU("first", 20*gib)
	f.cycle()
	a.waitRan("first")
	f.waitState(first, "running")

	second := f.submitGPU("second", 20*gib)
	f.cycle()
	b.waitRan("second")
	if got := f.get(second); got.LeaseOwner != testWorkerID("gpu1") || got.State != "running" {
		t.Fatalf("second task is %q on %q, want running on idle gpu1; gpu0's reservation "+
			"must not be charged against a different node", got.State, got.LeaseOwner)
	}
}

// §17 row 4a requires the VRAM quota to be charged against all work sharing a
// candidate node, and admission must use the exact instance contract rather
// than a caller estimate. The request's requires_json is frozen at
// Submit from whichever instance CapOf resolved then; LEASE books
// res.Max(requires, the instance placement actually chose). For §8.2's adverts
// — one name, N models, different vram_bytes — those are different numbers, and
// residency flips every 5 s under the adapter this stage adds.
//
// Two 4 GiB submits therefore passed a 24 GiB quota (4+4 ≤ 24) and then booked
// 20 GiB each, with no ADMISSION_REJECTED anywhere. The same hole swallowed
// fabric.Needs(fabric.Resources{}): requires empty, admission charges nothing,
// placement books the whole model.
func TestTheQuotaIsChargedWhatIsBookedAndNotWhatWasEstimated(t *testing.T) {
	f := newFx(t)
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	// The card is far bigger than the quota, so nothing but §7's ceiling can
	// refuse anything here: this is the queue's limit, not the worker's ledger.
	const small, big = 4 * gib, 20 * gib
	w := f.addTwoModelWorker("gpu0", 64*gib, small, big)

	// Both estimate 4 GiB. The resident instance is the 20 GiB one.
	first := f.submitGPUTo("gpu", "first", small)
	second := f.submitGPUTo("gpu", "second", small)
	f.cycle()
	w.waitRan("first")
	f.waitState(first, "running")
	if placed := w.taskPlaced("first")["model"]; placed != "big" {
		t.Fatalf("first task placed on model=%q, want the resident big", placed)
	}

	// 20 GiB is booked and the quota is 24. The second task's own estimate says
	// 4 GiB, but placing it on `big` would book 20 more.
	w.waitRan("second")
	f.waitState(second, "running")
	if placed := w.taskPlaced("second")["model"]; placed != "small" {
		t.Errorf("second task placed on model=%q, want small: booking `big` for it is "+
			"40 GiB against a 24 GiB quota, which is the ceiling being overdrawn by the "+
			"difference between what admission charged and what LEASE books", placed)
	}
	booked := f.get(first).Reserved["vram_bytes"] + f.get(second).Reserved["vram_bytes"]
	if booked > 24*gib {
		t.Errorf("queue gpu has %d bytes of VRAM booked against a %d-byte quota: a ceiling "+
			"that is only checked against the estimate is not a ceiling", booked, 24*gib)
	}

	// And once the card really is at the ceiling, the refusal is the visible
	// one §7 promises rather than a task quietly stuck eligible.
	third := f.submitGPUTo("gpu", "third", small)
	f.cycle()
	got := f.get(third)
	if got.State != "pending" || got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Fatalf("third task is %q with %v, want pending / ADMISSION_REJECTED: 24 GiB of a "+
			"24 GiB quota is booked", got.State, got.Error)
	}
}

// The head-of-line charge is one queue's anti-starvation device, and it is
// neither a reservation nor shared. Charging it into the cycle's running total
// once per refused task inflated the shared card by N x requires — the backlog
// is rebuilt from the table every cycle, so the phantom never drained — and
// every queue processed after it read the inflation as an overdraft. A second
// queue with its own generous quota and a free GPU stayed at
// ADMISSION_REJECTED for the life of the process.
func TestAHeldQueueDoesNotSpendAnotherQueuesQuota(t *testing.T) {
	f := newFx(t)
	// `gpu` sorts before `gpu2`, so the leak — if there is one — is charged
	// before gpu2 is offered anything.
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu", Weight: 1, Quota: map[string]int64{"vram_bytes": 12 * gib},
	}); err != nil {
		t.Fatalf("set queue gpu: %v", err)
	}
	if err := f.st.SetQueue(store.Queue{
		ID: "gpu2", Weight: 1, Quota: map[string]int64{"vram_bytes": 24 * gib},
	}); err != nil {
		t.Fatalf("set queue gpu2: %v", err)
	}
	w := f.addGPUWorker("gpu0", 64*gib)

	live := f.submitGPUTo("gpu", "live", 10*gib)
	f.cycle()
	w.waitRan("live")
	f.waitState(live, "running")

	// Four tasks `gpu` cannot admit: 10 GiB is in flight against a 12 GiB
	// ceiling. Only 10 GiB is reserved anywhere in the cell.
	var held []string
	for _, n := range []string{"a", "b", "c", "d"} {
		held = append(held, f.submitGPUTo("gpu", n, 4*gib))
	}
	small := f.submitGPUTo("gpu2", "small", 1*gib)
	f.cycle()

	for i, id := range held {
		if got := f.get(id); got.State != "pending" {
			t.Fatalf("held task %d is %q, want pending", i, got.State)
		}
	}
	if got := f.get(small); got.State == "pending" {
		t.Fatalf("the 1 GiB task in gpu2 is pending (%v): its own quota is 24 GiB and only "+
			"10 GiB is reserved in the whole cell — the four refusals in another queue are "+
			"not reservations and must not be charged to this one", got.Error)
	}
	w.waitRan("small")
}
