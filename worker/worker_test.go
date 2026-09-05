// The worker's tests are about the one thing the coordinator cannot check for
// it: the worker's bookkeeping is per ATTEMPT, not per task. The reservation
// ledger (§8.3) is authoritative over the coordinator's view, so a worker that
// releases the wrong attempt's capacity, or aborts the wrong attempt's handler,
// produces an over-subscription no coordinator can see or correct.

package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/capcontract"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

var oneCPU = map[string]int64{"cpu_milli": 1000}

func TestDelegateBytesWithAttrsCarriesTargetConstraints(t *testing.T) {
	b := inproc.New()
	w := New(Config{Bus: b, Cell: "home", ID: "omen.boot", Node: "omen", BootID: "boot"})
	_, err := b.Subscribe(bus.SubjDelegate("home", w.ID()), "coordinator", func(m bus.Msg) {
		var got fabricv0.Delegate
		if err := proto.Unmarshal(m.Data, &got); err != nil {
			t.Errorf("decode delegate: %v", err)
			return
		}
		if got.GetAttrs()["model"] != "qwen3.6" {
			t.Errorf("delegate attrs = %v, want selected model", got.GetAttrs())
		}
		reply, err := proto.Marshal(&fabricv0.DelegateReply{ChildTaskId: "child", Done: true, Result: []byte("ok")})
		if err != nil {
			t.Errorf("marshal delegate reply: %v", err)
			return
		}
		m.Reply(reply)
	})
	if err != nil {
		t.Fatalf("subscribe delegate: %v", err)
	}
	ctx := context.WithValue(context.Background(), workerKey{}, w)
	ctx = context.WithValue(ctx, callIDKey{}, "parent")
	ctx = context.WithValue(ctx, callEpochKey{}, uint64(1))
	ctx = context.WithValue(ctx, runTokenKey{}, "run-token")
	got, err := DelegateBytesWithAttrs(ctx, "llm.generate", []byte("request"), "turn-1", map[string]string{"model": "qwen3.6"})
	if err != nil {
		t.Fatalf("delegate: %v", err)
	}
	if string(got) != "ok" {
		t.Fatalf("delegate result = %q, want ok", got)
	}
}

// TestDelegateWaitWithoutContinuationContractIsRefused: a delegated child that
// is still pending when the parent handler has no continuation contract must
// fail the wait with a coded error instead of polling while holding the slot
// the child needs (grand-plan Phase 3: same-capacity blocking without
// continuation is rejected; generic handlers must not be able to deadlock).
// The child row itself stays durable: this attempt fails, and a resumed
// attempt under the same semantic key re-asks for that same child.
func TestDelegateWaitWithoutContinuationContractIsRefused(t *testing.T) {
	h := newHarness(t, oneCPU)
	var delegated atomic.Int32
	if _, err := h.b.Subscribe(bus.SubjDelegate("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		delegated.Add(1)
		rep, err := proto.Marshal(&fabricv0.DelegateReply{ChildTaskId: "child-7"})
		if err != nil {
			t.Errorf("marshal delegate reply: %v", err)
			return
		}
		m.Reply(rep)
	}); err != nil {
		t.Fatalf("subscribe delegate: %v", err)
	}
	outcome := make(chan error, 1)
	if err := h.w.Register(&fabricv0.Capability{Name: "pipeline.run", Requires: &fabricv0.Resources{Units: oneCPU}}, func(ctx context.Context, req []byte) ([]byte, error) {
		_, err := DelegateBytes(ctx, "llm.generate", req, "turn-1")
		outcome <- err
		if err != nil {
			return nil, err
		}
		return []byte("unreachable"), nil
	}); err != nil {
		t.Fatalf("register pipeline.run: %v", err)
	}
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: "P", Epoch: 1, CoordEpoch: 0,
		LeaseMs:  uint64(time.Hour / time.Millisecond),
		RunToken: "tok-1",
		Task:     &fabricv0.Envelope{Id: "P", Capability: "pipeline.run", Payload: []byte("req")},
		Reserve:  &fabricv0.Resources{Units: oneCPU},
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetError())
	}
	h.waitDone()
	if err := <-outcome; err == nil || Code(err) != "DEPENDENCY_UNSUPPORTED" {
		t.Fatalf("delegate wait error = %v, want a DEPENDENCY_UNSUPPORTED continuation refusal", err)
	}
	if n := delegated.Load(); n != 1 {
		t.Fatalf("delegate round trips = %d, want exactly 1: the refused wait must not poll", n)
	}
	select {
	case c := <-h.completes:
		if got := c.GetError().GetCode(); got != "DEPENDENCY_UNSUPPORTED" {
			t.Fatalf("complete error = %q, want DEPENDENCY_UNSUPPORTED", got)
		}
		if msg := c.GetError().GetMessage(); !strings.Contains(msg, "continuation contract") || !strings.Contains(msg, "child-7") {
			t.Fatalf("complete message = %q, want it to name the continuation gap and the child", msg)
		}
	default:
		t.Fatal("no Complete was reported for the refused attempt")
	}
}

// TestParkRefusalIsDistinctFromSchemaMismatch pins FNDW3-01 end to end at the
// worker boundary: a dependency-park refusal (pending delegated child, no
// continuation contract) carries DEPENDENCY_UNSUPPORTED on the Complete this
// worker reports, while a genuine request-vs-capability violation on the same
// worker API still carries SCHEMA_MISMATCH. Existing consumers read
// SCHEMA_MISMATCH as a capability-contract mismatch and attribute placement
// evidence from it, so the two must never share a code.
func TestParkRefusalIsDistinctFromSchemaMismatch(t *testing.T) {
	h := newHarness(t, oneCPU)
	if _, err := h.b.Subscribe(bus.SubjDelegate("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		rep, err := proto.Marshal(&fabricv0.DelegateReply{ChildTaskId: "child-9"})
		if err != nil {
			t.Errorf("marshal delegate reply: %v", err)
			return
		}
		m.Reply(rep)
	}); err != nil {
		t.Fatalf("subscribe delegate: %v", err)
	}
	if err := h.w.Register(&fabricv0.Capability{Name: "pipeline.run", Requires: &fabricv0.Resources{Units: oneCPU}}, func(ctx context.Context, req []byte) ([]byte, error) {
		switch string(req) {
		case "schema":
			// A real schema violation on the same API: the delegated request
			// exceeds the inline delegation limit.
			_, err := DelegateBytes(ctx, "llm.generate", bytes.Repeat([]byte("x"), object.MaxInline+1), "turn-1")
			return nil, err
		default:
			// A pending delegated child under a non-resumable handler: the park
			// refusal.
			_, err := DelegateBytes(ctx, "llm.generate", req, "turn-1")
			return nil, err
		}
	}); err != nil {
		t.Fatalf("register pipeline.run: %v", err)
	}
	wantCode := map[string]string{"P-schema": "SCHEMA_MISMATCH", "P-park": "DEPENDENCY_UNSUPPORTED"}
	for task, code := range wantCode {
		payload := "park"
		if code == "SCHEMA_MISMATCH" {
			payload = "schema"
		}
		b, err := proto.Marshal(&fabricv0.Assign{
			TaskId: task, Epoch: 1, CoordEpoch: 0,
			LeaseMs:  uint64(time.Hour / time.Millisecond),
			RunToken: "tok-" + task,
			Task:     &fabricv0.Envelope{Id: task, Capability: "pipeline.run", Payload: []byte(payload)},
			Reserve:  &fabricv0.Resources{Units: oneCPU},
		})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
		if err != nil {
			t.Fatalf("assign %s: %v", task, err)
		}
		var ack fabricv0.AssignAck
		if err := proto.Unmarshal(rb, &ack); err != nil {
			t.Fatalf("ack %s: %v", task, err)
		}
		if !ack.GetAccepted() {
			t.Fatalf("assign %s refused: %v", task, ack.GetError())
		}
		h.waitDone()
		select {
		case c := <-h.completes:
			if got := c.GetError().GetCode(); got != code {
				t.Fatalf("%s complete error = %q, want %q", task, got, code)
			}
		default:
			t.Fatalf("no Complete was reported for %s", task)
		}
	}
}

// TestRequiredNodeScopeParserIsCanonical (FNDW5-02): the worker's pin parser
// references the one exported RequiredNodeScopePrefix, so it agrees with the
// root writer (fabric.Node) and the sched parser by construction; only the
// canonical prefix+node shape is a pin, an empty node or a lookalike prefix is
// not.
func TestRequiredNodeScopeParserIsCanonical(t *testing.T) {
	scope := RequiredNodeScopePrefix + "node-x"
	if node, ok := requiredNodeOfScope(scope); !ok || node != "node-x" {
		t.Fatalf("parser(%q) = %q, %v; want node-x", scope, node, ok)
	}
	if _, ok := requiredNodeOfScope(RequiredNodeScopePrefix); ok {
		t.Fatal("empty required-node: scope parsed as a pin (it must stay inert/refused)")
	}
	if _, ok := requiredNodeOfScope("node-x"); ok {
		t.Fatal("a non-pin scope parsed as a pin")
	}
	if _, ok := requiredNodeOfScope("required-nodeX:node-x"); ok {
		t.Fatal("a lookalike prefix parsed as a pin")
	}
}

// TestDependencyParkFailureReportsAttemptLossNotAComplete: the parent parks in
// run()'s final defer, after the handler and every local cleanup have unwound.
// If that deferred Block cannot land (this harness has no coordinator for it),
// the attempt must end as a failed park — an OnDone error and NO Complete —
// never as a fabricated success or a false "parked" commit. The coordinator
// reaps the still-leased row and a resumed attempt re-parks for the same
// durable child; what must never happen is a Complete that commits an outcome
// for an attempt that did not run to completion.
func TestDependencyParkFailureReportsAttemptLossNotAComplete(t *testing.T) {
	h := newHarness(t, oneCPU)
	// The capability is explicitly resumable (the typed continuation marker
	// agentd declares for agent.run): the worker gate is the marker, not the
	// capability name, so parking is allowed and the failure below is a failed
	// deferred park, not a refusal.
	if err := h.w.Register(&fabricv0.Capability{Name: "agent.run", Resumable: true, Requires: &fabricv0.Resources{Units: oneCPU}}, func(ctx context.Context, _ []byte) ([]byte, error) {
		// The handler unwinds through ErrDependencyWaiting; the deferred park
		// after it will fail because nothing answers the Block subject.
		return nil, RequireDependency(ctx, "child-1")
	}); err != nil {
		t.Fatalf("register agent.run: %v", err)
	}
	if ack := h.assignCap("P", "agent.run", "park", 1, 0); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetError())
	}
	h.waitDone()
	// The park failed, so the attempt reported no outcome: run()'s
	// ErrDependencyWaiting branch skips Complete, and the failed defer only
	// sets the done error. A Complete arriving here would have committed a
	// result for a parent that is still durably parked.
	select {
	case c := <-h.completes:
		t.Fatalf("a failed dependency park still sent a Complete: %s", c.String())
	default:
	}
}

func TestAssignFencesTheCompleteCapabilityContract(t *testing.T) {
	cap := &fabricv0.Capability{
		Name: "test.echo", RequestFp: []byte("request"), ReplyFp: []byte("reply"),
		RequestType: "fabric.v0.Envelope", ReplyType: "fabric.v0.Envelope",
		Idempotent: true, Risk: "read_only", SideEffect: "none", TimeoutMs: 1000,
		Cost: &fabricv0.Cost{PerCallMicro: 7},
	}
	assign := &fabricv0.Assign{
		Task:    &fabricv0.Envelope{Capability: cap.GetName(), SchemaFp: cap.GetRequestFp(), TypeName: cap.GetRequestType()},
		ReplyFp: cap.GetReplyFp(), RequestType: cap.GetRequestType(), ReplyType: cap.GetReplyType(),
		CapabilityTimeoutMs: cap.GetTimeoutMs(), ContractFp: capcontract.Fingerprint(cap),
	}
	if got := validateTaskContract(assign, cap); got != nil {
		t.Fatalf("matching contract refused: %v", got)
	}
	changed := proto.Clone(cap).(*fabricv0.Capability)
	changed.Risk = "dangerous"
	if got := validateTaskContract(assign, changed); got.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("re-registered risk contract = %v, want SCHEMA_MISMATCH", got)
	}
	assign.ContractFp = nil
	if got := validateTaskContract(assign, cap); got.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("missing typed contract fingerprint = %v, want SCHEMA_MISMATCH", got)
	}

	// A pre-upgrade coordinator omits all typed contract fields. A new worker
	// must reject that Assign: without a protocol-version opt-in there is no
	// safe way to know that its live reply and timeout contract is what the old
	// coordinator expects.
	legacy := &fabricv0.Assign{
		Task: &fabricv0.Envelope{Capability: cap.GetName(), SchemaFp: cap.GetRequestFp()},
	}
	if got := validateTaskContract(legacy, cap); got.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("wholly legacy assign = %v, want SCHEMA_MISMATCH", got)
	}
	legacy.Task.SchemaFp = []byte("wrong request")
	if got := validateTaskContract(legacy, cap); got.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("legacy request fingerprint mismatch = %v, want SCHEMA_MISMATCH", got)
	}
	partial := proto.Clone(assign).(*fabricv0.Assign)
	partial.ContractFp = nil
	if got := validateTaskContract(partial, cap); got.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("partially populated assign = %v, want SCHEMA_MISMATCH", got)
	}
}

// harness is one worker, one in-process bus, and a stand-in coordinator that
// answers START, COMPLETE and RENEW. Handlers are gated per payload so a test
// can hold an attempt open across a lost lease without sleeping.
type harness struct {
	t        *testing.T
	b        *inproc.Bus
	w        *Worker
	objects  *object.Store
	renewSub bus.Sub

	mu       sync.Mutex
	gate     map[string]chan struct{}
	entered  map[string]chan struct{}
	ctxs     map[string]context.Context
	stubborn map[string]bool
	closed   map[string]bool
	lost     []string

	done      chan string
	completes chan *fabricv0.Complete

	// clock is unix nanos, and 0 — the default — means the real one. Most
	// tests here pass RenewAll an instant of their own and never care what the
	// worker's own Now says, because the only thing compared against it was
	// set by RenewAll on the previous call. The stall check is the exception:
	// it compares an instant the WORKER stamped (at dispatch, or at a progress
	// report) against the instant RenewAll is called with, so those two have
	// to be the same clock or the test is measuring the gap between wall time
	// and its own arithmetic.
	clock atomic.Int64
}

func (h *harness) now() time.Time {
	if n := h.clock.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return time.Now()
}

func (h *harness) setClock(tm time.Time) { h.clock.Store(tm.UnixNano()) }

func newHarness(t *testing.T, total map[string]int64) *harness {
	t.Helper()
	h := &harness{
		t: t, b: inproc.New(),
		gate: map[string]chan struct{}{}, entered: map[string]chan struct{}{},
		ctxs: map[string]context.Context{}, stubborn: map[string]bool{}, closed: map[string]bool{},
		done: make(chan string, 8), completes: make(chan *fabricv0.Complete, 8),
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	// A CAS of its own: §11 says a result over 64 KiB travels as a reference,
	// so a worker without one cannot complete a big task at all.
	objects, err := object.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("objects: %v", err)
	}
	h.objects = objects
	h.w = New(Config{
		Bus: h.b, Cell: "home", ID: "omen.boot", Node: "omen", BootID: "boot",
		Total: total, MaxConcurrency: 4, Log: quiet, Objects: objects,
		Now:    h.now,
		OnDone: func(task string, err error) { h.done <- task },
	})
	if err := h.w.Register(&fabricv0.Capability{
		Name: "test.echo", Requires: &fabricv0.Resources{Units: oneCPU},
	}, h.handle); err != nil {
		t.Fatalf("register: %v", err)
	}

	// The coordinator half. START and COMPLETE land; RENEW answers with
	// whatever the test has declared lost. The Complete is kept, not just
	// acked: what a worker says when it finishes is the whole of what the
	// coordinator gets to act on.
	if _, err := h.b.Subscribe(bus.SubjStart("home", h.w.ID()), "coordinator", func(m bus.Msg) { m.Reply(nil) }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if _, err := h.b.Subscribe(bus.SubjComplete("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		var c fabricv0.Complete
		if err := proto.Unmarshal(m.Data, &c); err != nil {
			t.Errorf("complete: %v", err)
		}
		select {
		case h.completes <- &c:
		default:
		}
		m.Reply(nil)
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sub, err2 := h.b.Subscribe(bus.SubjRenew("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		h.mu.Lock()
		ack := &fabricv0.RenewAck{Lost: append([]string(nil), h.lost...)}
		h.mu.Unlock()
		b, err := proto.Marshal(ack)
		if err != nil {
			t.Errorf("marshal ack: %v", err)
			return
		}
		m.Reply(b)
	})
	if err2 != nil {
		t.Fatalf("subscribe renew: %v", err2)
	}
	h.renewSub = sub

	ctx, cancel := context.WithCancel(context.Background())
	if err := h.w.Serve(ctx); err != nil {
		t.Fatalf("serve: %v", err)
	}
	t.Cleanup(func() {
		h.releaseAll()
		cancel()
		h.w.Close()
	})
	return h
}

// handle blocks until the test releases this payload. A stubborn payload
// ignores cancellation, which is the case that matters: a handler already
// inside a syscall does not stop when the lease is lost, and the worker's
// bookkeeping has to survive it returning long after its attempt was abandoned.
func (h *harness) handle(ctx context.Context, req []byte) ([]byte, error) {
	label := string(req)
	h.mu.Lock()
	g, e, stubborn := h.gate[label], h.entered[label], h.stubborn[label]
	h.ctxs[label] = ctx
	h.mu.Unlock()
	if e != nil {
		close(e)
	}
	if stubborn {
		<-g
		return reply(label), nil
	}
	select {
	case <-g:
		return reply(label), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// reply is the handler's output. A "big" label returns more than §11's inline
// limit, which is what forces the worker to decide whether to spill.
func reply(label string) []byte {
	if strings.HasPrefix(label, "big") {
		return bytes.Repeat([]byte("r"), object.MaxInline+1)
	}
	return []byte("ok:" + label)
}

// expect declares a payload the test will drive.
func (h *harness) expect(label string, stubborn bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gate[label] = make(chan struct{})
	h.entered[label] = make(chan struct{})
	h.stubborn[label] = stubborn
}

func (h *harness) waitEntered(label string) {
	h.t.Helper()
	h.mu.Lock()
	e := h.entered[label]
	h.mu.Unlock()
	select {
	case <-e:
	case <-time.After(5 * time.Second):
		h.t.Fatalf("handler for %s never started", label)
	}
}

func (h *harness) release(label string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if g := h.gate[label]; g != nil && !h.closed[label] {
		close(g)
		h.closed[label] = true
	}
}

func (h *harness) releaseAll() {
	h.mu.Lock()
	labels := make([]string, 0, len(h.gate))
	for l := range h.gate {
		labels = append(labels, l)
	}
	h.mu.Unlock()
	for _, l := range labels {
		h.release(l)
	}
}

func (h *harness) taskCtx(label string) context.Context {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ctxs[label]
}

func (h *harness) setLost(ids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lost = ids
}

func (h *harness) waitDone() {
	h.t.Helper()
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		h.t.Fatal("no attempt reported")
	}
}

// assign sends one Assign through the bus, exactly as the coordinator does, and
// returns the ack.
func (h *harness) assign(task, payload string, epoch, coordEpoch uint64) *fabricv0.AssignAck {
	h.t.Helper()
	return h.assignCap(task, "test.echo", payload, epoch, coordEpoch)
}

func (h *harness) assignCap(task, capability, payload string, epoch, coordEpoch uint64) *fabricv0.AssignAck {
	h.t.Helper()
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: task, Epoch: epoch, CoordEpoch: coordEpoch,
		// Every Assign a coordinator sends carries the grant, and the worker
		// now refuses one that does not (§10 lease_ms), so the shared helper
		// has to send one too. Long enough that no test here reaches it by
		// accident: the deadline itself is the subject of assignLeased.
		LeaseMs: uint64(time.Hour / time.Millisecond),
		Task:    &fabricv0.Envelope{Id: task, Capability: capability, Payload: []byte(payload)},
		Reserve: &fabricv0.Resources{Units: oneCPU},
	})
	if err != nil {
		h.t.Fatalf("marshal assign: %v", err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
	if err != nil {
		h.t.Fatalf("assign: %v", err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		h.t.Fatalf("ack: %v", err)
	}
	return &ack
}

func (h *harness) cancel(task string, epoch, coordEpoch uint64) {
	h.t.Helper()
	b, err := proto.Marshal(&fabricv0.Cancel{TaskId: task, Epoch: epoch, CoordEpoch: coordEpoch})
	if err != nil {
		h.t.Fatalf("marshal cancel: %v", err)
	}
	if err := h.b.Publish(context.Background(), bus.SubjCancel("home", h.w.ID()), b); err != nil {
		h.t.Fatalf("cancel: %v", err)
	}
}

// Losing authority does not make an uncooperative handler stop consuming its
// physical resource. The same worker must refuse the retry until the old
// goroutine actually exits; placement remains free to run it on another node.
func TestAnAbandonedAttemptKeepsItsReservationUntilItStops(t *testing.T) {
	h := newHarness(t, oneCPU) // room for exactly one task
	h.expect("first", true)    // stubborn: keeps running after the lease is lost
	h.expect("second", false)

	if ack := h.assign("T", "first", 1, 0); !ack.GetAccepted() {
		t.Fatalf("first assign refused: %v", ack.GetReason())
	}
	h.waitEntered("first")

	// The coordinator reaped the lease: the renew comes back naming it lost.
	h.setLost("T")
	h.w.RenewAll(context.Background(), time.Now())
	h.setLost()
	if got := h.w.Ledger().Held(); got != 1 {
		t.Fatalf("after a lost lease the ledger holds %d reservations, want 1 while the handler still runs", got)
	}

	// The reaper may requeue immediately, but this particular worker is still
	// physically busy and must refuse the same task as well as unrelated work.
	if ack := h.assign("T", "second", 2, 0); ack.GetAccepted() {
		t.Fatal("worker accepted a retry while the abandoned handler still used its capacity")
	}

	// Once the abandoned attempt returns, its reservation and execution slot are
	// released and the retry can start.
	h.release("first")
	h.waitDone()
	if got := h.w.Ledger().Held(); got != 0 {
		t.Fatalf("ledger holds %d reservations after the stale attempt returned, want 0", got)
	}
	if ack := h.assign("T", "second", 2, 0); !ack.GetAccepted() {
		t.Fatalf("retry after old handler exit refused: %v", ack.GetReason())
	}
	h.waitEntered("second")
	// The live retry now occupies the only slot.
	ack := h.assign("U", "third", 1, 0)
	if ack.GetAccepted() {
		t.Fatal("a second task was accepted onto a worker with no free capacity")
	}
	if ack.GetError().GetCode() != "ADMISSION_REJECTED" {
		t.Errorf("refusal code = %q, want ADMISSION_REJECTED", ack.GetError().GetCode())
	}
}

func TestTasksAndCommandsShareMaxConcurrency(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 1_000_000})
	h.w.cfg.MaxConcurrency = 1
	if err := h.w.Register(&fabricv0.Capability{Name: "test.echo"}, h.handle); err != nil {
		t.Fatalf("register resource-free capability: %v", err)
	}
	h.expect("task", false)
	h.expect("cmd", false)
	if ack := h.assignFree("T", "task", 1, 0); !ack.GetAccepted() {
		t.Fatalf("task refused: %v", ack.GetError())
	}
	h.waitEntered("task")
	req, err := proto.Marshal(&fabricv0.Envelope{
		Kind: fabricv0.Kind_COMMAND, Capability: "test.echo", Payload: []byte("cmd"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjCmd("home", "test.echo"), req, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var rep fabricv0.Complete
	if err := proto.Unmarshal(rb, &rep); err != nil {
		t.Fatal(err)
	}
	if got := rep.GetError().GetCode(); got != "ADMISSION_REJECTED" {
		t.Fatalf("command beside running task = %q, want ADMISSION_REJECTED", got)
	}
	h.release("task")
	h.waitDone()
}

// One Renew covers every lease the worker holds (§5.3), so its ack names a
// subset. Aborting the whole batch — or the wrong member of it — would stop
// work whose lease the coordinator still considers valid, and free capacity it
// still believes is reserved.
func TestALostLeaseAbortsOnlyTheLeaseItNamed(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	h.expect("t", false)
	h.expect("u", false)
	h.assign("T", "t", 1, 0)
	h.assign("U", "u", 1, 0)
	h.waitEntered("t")
	h.waitEntered("u")

	h.setLost("T")
	h.w.RenewAll(context.Background(), time.Now())
	h.setLost()
	h.waitDone()

	if err := h.taskCtx("t").Err(); err == nil {
		t.Error("the lost lease's handler was not cancelled")
	}
	if err := h.taskCtx("u").Err(); err != nil {
		t.Errorf("a handler whose lease was renewed was cancelled: %v", err)
	}
	if got := h.w.Ledger().Held(); got != 1 {
		t.Errorf("ledger holds %d, want 1: only the lost lease's capacity is given back", got)
	}
}

// §10's AssignAck: a refusal MUST set error.code. The coordinator branches on
// the code, so a refusal that only fills in `reason` is one it could act on
// only by string-matching English.
func TestEveryRefusalCarriesACode(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("busy", false)

	// Invariant XV: a coordinator that has been superseded may not place work.
	// The first assign sets the high-water mark, the second is behind it.
	h.assign("T", "busy", 1, 7)
	h.waitEntered("busy")
	stale := h.assign("U", "stale", 1, 6)
	if stale.GetAccepted() || stale.GetError().GetCode() != "STALE_COORDINATOR" {
		t.Errorf("stale coord_epoch: accepted=%v code=%q, want a refusal with STALE_COORDINATOR",
			stale.GetAccepted(), stale.GetError().GetCode())
	}

	// A capability this worker does not serve: the two sides disagree about
	// what is here.
	unknown := h.assignCap("V", "test.nope", "nope", 1, 7)
	if unknown.GetAccepted() || unknown.GetError().GetCode() != "SCHEMA_MISMATCH" {
		t.Errorf("unknown capability: accepted=%v code=%q, want a refusal with SCHEMA_MISMATCH",
			unknown.GetAccepted(), unknown.GetError().GetCode())
	}

	// And the ledger's own refusal: the worker is full.
	full := h.assign("W", "more", 1, 7)
	if full.GetAccepted() || full.GetError().GetCode() != "ADMISSION_REJECTED" {
		t.Errorf("full ledger: accepted=%v code=%q, want a refusal with ADMISSION_REJECTED",
			full.GetAccepted(), full.GetError().GetCode())
	}
	if full.GetFree().GetUnits()["cpu_milli"] != 0 {
		t.Errorf("refusal reported free=%v, want cpu_milli 0: the ack is how the coordinator "+
			"corrects the stale view that caused the refusal", full.GetFree().GetUnits())
	}
}

// Cancel is fenced twice (§10): on the task's epoch, so a cancel aimed at an
// attempt that is already over does not stop the one now running, and on
// coord_epoch, so a superseded coordinator cannot stop work the current one
// placed (Invariant XV).
func TestCancelIsFencedOnBothEpochs(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	h.expect("live", false)
	h.assign("T", "live", 4, 3)
	h.waitEntered("live")

	h.cancel("T", 3, 3) // an older attempt of the same task
	h.cancel("T", 4, 2) // the right attempt, from a superseded coordinator
	// Both are drops. Publish delivers synchronously, so by the time cancel()
	// returns the worker has already decided — the assertion below is a check
	// and not a sleep long enough to hope it would have been wrong by now.
	if err := h.taskCtx("live").Err(); err != nil {
		t.Fatalf("the running attempt was cancelled by a fenced-out Cancel: %v", err)
	}
	if got := h.w.Ledger().Held(); got != 1 {
		t.Fatalf("ledger holds %d, want 1: a refused cancel must not release capacity", got)
	}

	h.cancel("T", 4, 3) // current coordinator, current attempt
	select {
	case <-h.taskCtx("live").Done():
	case <-time.After(5 * time.Second):
		t.Fatal("a valid cancel did not stop the handler")
	}
	h.waitDone()
	if got := h.w.Ledger().Held(); got != 0 {
		t.Fatalf("ledger holds %d after a valid cancel, want 0", got)
	}
}

// A renew that never reached the coordinator is not a lost lease. Treating a
// transport failure as one would abort live handlers and free their capacity
// while the coordinator still believes the leases are held — and it would hand
// the same task to a second worker while the first is still running it.
func TestATransportFailureAbortsNothing(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("keep", false)
	h.assign("T", "keep", 1, 0)
	h.waitEntered("keep")

	h.renewSub.Unsubscribe() // Request now answers ErrNoResponders
	h.w.RenewAll(context.Background(), time.Now())

	if err := h.taskCtx("keep").Err(); err != nil {
		t.Fatalf("handler cancelled after a failed renew: %v", err)
	}
	if got := h.w.Ledger().Held(); got != 1 {
		t.Fatalf("ledger holds %d after a failed renew, want 1", got)
	}
}

// The Command lane (§9.2): Do is answered on fabric.<cell>.cmd.<capability>,
// with no task row, no lease and no ledger reservation (§4). A Command that
// consumed capacity would let synchronous callers starve the task path.
func TestCommandsAnswerWithoutReservingCapacity(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("cmd", false)
	h.release("cmd")

	// The command lane carries an Envelope, not bare payload bytes: §11's spill
	// rule needs somewhere to put a payload_ref, and NATS's 1 MiB max_payload
	// means a large request has no other way across.
	req, err := proto.Marshal(&fabricv0.Envelope{
		Kind: fabricv0.Kind_COMMAND, Capability: "test.echo", Payload: []byte("cmd"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjCmd("home", "test.echo"), req, time.Second)
	if err != nil {
		t.Fatalf("command: %v", err)
	}
	var rep fabricv0.Complete
	if err := proto.Unmarshal(rb, &rep); err != nil {
		t.Fatal(err)
	}
	if got := string(rep.GetResult()); got != "ok:cmd" {
		t.Errorf("command result = %q, want ok:cmd (error: %v)", got, rep.GetError())
	}
	if got := h.w.Ledger().Held(); got != 0 {
		t.Errorf("a command reserved %d units of capacity; §4 gives it no lease and no queue", got)
	}
}

func TestReadRunJournalDrainsBoundedPages(t *testing.T) {
	b := inproc.New()
	w := New(Config{Bus: b, Cell: "home", ID: "worker-1.boot", Node: "worker-1", BootID: "boot", MaxConcurrency: 1})
	ctx := context.WithValue(context.Background(), workerKey{}, w)
	ctx = WithCallID(WithCallEpoch(ctx, 7), "task-1")
	if _, err := ReadRunJournalPage(ctx, "other-task", 0, 0); err == nil {
		t.Fatal("ReadRunJournalPage allowed a task id different from the attempt CallID")
	}
	var seen []*fabricv0.RunRead
	_, err := b.Subscribe(bus.SubjRunRead("home", w.ID()), "coordinator", func(m bus.Msg) {
		var req fabricv0.RunRead
		if err := proto.Unmarshal(m.Data, &req); err != nil {
			t.Errorf("decode RunRead: %v", err)
			return
		}
		seen = append(seen, &req)
		var rep *fabricv0.RunReadReply
		switch len(seen) {
		case 1:
			rep = &fabricv0.RunReadReply{EventsJson: `[{"seq":1,"type":"A"}]`, TaskState: "running", NextSeq: 1, HasMore: true}
		case 2:
			rep = &fabricv0.RunReadReply{EventsJson: `[{"seq":2,"type":"B"}]`, TaskState: "succeeded", NextSeq: 2}
		default:
			t.Errorf("unexpected page %d", len(seen))
			return
		}
		b, err := proto.Marshal(rep)
		if err != nil {
			t.Errorf("encode RunReadReply: %v", err)
			return
		}
		m.Reply(b)
	})
	if err != nil {
		t.Fatal(err)
	}

	events, state, _, err := ReadRunJournal(ctx, "task-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if events != `[{"seq":1,"type":"A"},{"seq":2,"type":"B"}]` {
		t.Fatalf("drained events = %s", events)
	}
	if state != "succeeded" {
		t.Fatalf("drained task state = %q, want succeeded", state)
	}
	if len(seen) != 2 || seen[0].GetLimit() != runJournalPageLimit || seen[1].GetAfterSeq() != 1 {
		t.Fatalf("page requests = %+v, want bounded limit and cursor continuation", seen)
	}
}

// §6 advertises max_concurrency and §8 scores placement against it, but the
// ledger only ever refused on resources — so a capability that reserves nothing
// (a tool call, an HTTP fetch: plenty of them declare no Requires) had no limit
// at all, and the number the coordinator was placing against was one the worker
// did not keep. The refusal has to be the worker's, not the coordinator's:
// Invariant II makes the ACK the reservation.
func TestMaxConcurrencyIsEnforcedByTheWorkerNotJustAdvertised(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 1_000_000}) // resources are not the limit here
	h.w.cfg.MaxConcurrency = 2
	if err := h.w.Register(&fabricv0.Capability{Name: "test.echo"}, h.handle); err != nil {
		t.Fatalf("register resource-free capability: %v", err)
	}
	for _, label := range []string{"one", "two", "three"} {
		h.expect(label, false)
	}

	for i, label := range []string{"one", "two"} {
		ack := h.assignFree("T"+label, label, uint64(i+1), 0)
		if !ack.GetAccepted() {
			t.Fatalf("assign %s refused: %v", label, ack.GetError())
		}
		h.waitEntered(label)
	}
	over := h.assignFree("Tthree", "three", 3, 0)
	if over.GetAccepted() {
		t.Fatalf("a third task was accepted at max_concurrency 2; the advertised limit is " +
			"not a limit, and nothing else bounds a capability that reserves no resources")
	}
	if got := over.GetError().GetCode(); got != "ADMISSION_REJECTED" {
		t.Errorf("refusal code = %q, want ADMISSION_REJECTED: the coordinator retries this "+
			"elsewhere rather than failing the task", got)
	}
	if got := h.w.Ledger().Held(); got != 2 {
		t.Errorf("ledger holds %d, want 2: the refused assign must not have reserved", got)
	}

	// Finishing one makes room again — the limit is on what is running, not a
	// lifetime count.
	h.release("one")
	h.waitDone()
	if ack := h.assignFree("Tthree", "three", 3, 0); !ack.GetAccepted() {
		t.Errorf("a task was refused after a slot freed: %v", ack.GetError())
	}
}

// assignFree is assign with an empty reservation: the case max_concurrency
// exists for, because the ledger has nothing to refuse on.
func (h *harness) assignFree(task, payload string, epoch, coordEpoch uint64) *fabricv0.AssignAck {
	h.t.Helper()
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: task, Epoch: epoch, CoordEpoch: coordEpoch,
		LeaseMs: uint64(time.Hour / time.Millisecond),
		Task:    &fabricv0.Envelope{Id: task, Capability: "test.echo", Payload: []byte(payload)},
	})
	if err != nil {
		h.t.Fatalf("marshal assign: %v", err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
	if err != nil {
		h.t.Fatalf("assign: %v", err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		h.t.Fatalf("ack: %v", err)
	}
	return &ack
}

// The coordinator's fence stops a lost lease's WRITES, but nothing stops its
// WORK: a worker whose renews are failing at the transport never hears the
// refusal, and past lease_until the reaper has already handed the task to
// somebody else. Two handlers then run the same non-idempotent attempt at once
// (Invariant XII), which is the one failure no fenced UPDATE can undo. The
// grant is on the Assign, so the worker can enforce it without being told.
func TestAnExpiredLeaseStopsTheHandlerEvenWhenRenewsCannotBeSent(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("doomed", false)

	base := time.Now()
	if ack := h.assignLeased("T", "doomed", 1, 0, 30*time.Second, 0); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetReason())
	}
	h.waitEntered("doomed")

	h.renewSub.Unsubscribe() // the coordinator is unreachable from here on

	// Still inside the lease: a failed renew abandons nothing, because the
	// coordinator still believes this worker holds the row.
	h.w.RenewAll(context.Background(), base.Add(10*time.Second))
	if err := h.taskCtx("doomed").Err(); err != nil {
		t.Fatalf("handler cancelled while its lease was still valid: %v", err)
	}

	// Past lease_until the row is gone whether or not this worker was told.
	h.w.RenewAll(context.Background(), base.Add(31*time.Second))
	h.waitDone()
	if err := h.taskCtx("doomed").Err(); err == nil {
		t.Error("the handler is still running past lease_until; the reaper has already " +
			"placed this task on another worker")
	}
	if got := h.w.Ledger().Held(); got != 0 {
		t.Errorf("ledger holds %d after the lease expired, want 0", got)
	}
}

// And a renew that IS answered pushes the deadline forward, or every task
// longer than one lease would be killed by its own worker.
func TestARenewedLeaseIsNotExpiredByItsOwnWorker(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("long", false)

	base := time.Now()
	h.assignLeased("T", "long", 1, 0, 30*time.Second, 0)
	h.waitEntered("long")

	h.w.RenewAll(context.Background(), base.Add(10*time.Second)) // granted: not in Lost
	h.w.RenewAll(context.Background(), base.Add(35*time.Second)) // past the ORIGINAL lease_until

	if err := h.taskCtx("long").Err(); err != nil {
		t.Fatalf("a renewed lease was expired by its own worker: %v", err)
	}
	if got := h.w.Ledger().Held(); got != 1 {
		t.Errorf("ledger holds %d, want 1: the renewed attempt is still running", got)
	}
}

// A worker measures its own deadline on its own clock, whatever the
// coordinator's says. This is not hypothetical tidiness: on this project's own
// fleet the Pi 4 ran ~4.6 days behind omen — it has no RTC battery, so it is
// days out on any boot that cannot reach a time source — and while the grant was
// an instant (Assign.lease_until) that node's 30 s lease landed 4.6 days in the
// future, so RenewAll — the ONLY worker-side expiry there is — never fired. What that
// costs is Invariant XII: when the renew round trip itself fails (the partition
// the whole check exists for) nothing aborts, the handler runs to completion
// past a lease the coordinator has already re-placed, and the task produces a
// second side effect. The mirror is as bad — a node whose clock ran days ahead
// would expire every attempt on its first renew tick and complete nothing —
// which is why both directions are asserted here.
func TestTheLeaseDeadlineIsMeasuredOnTheWorkersOwnClockNotTheCoordinators(t *testing.T) {
	for _, tc := range []struct {
		name string
		skew time.Duration
	}{
		{"a coordinator whose clock is days ahead of this worker's", 4*24*time.Hour + 15*time.Hour},
		{"a coordinator whose clock is days behind this worker's", -(4*24*time.Hour + 15*time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, oneCPU)
			h.expect("skewed", false)

			base := time.Now()
			if ack := h.assignLeased("T", "skewed", 1, 0, 30*time.Second, tc.skew); !ack.GetAccepted() {
				t.Fatalf("assign refused: %v", ack.GetReason())
			}
			h.waitEntered("skewed")
			h.renewSub.Unsubscribe() // the partition: no ack can arrive

			// Inside the grant measured here, whatever lease_until says.
			h.w.RenewAll(context.Background(), base.Add(10*time.Second))
			if err := h.taskCtx("skewed").Err(); err != nil {
				t.Fatalf("the handler was cancelled %s into a 30s lease: the worker read the "+
					"coordinator's instant, so a clock %s ahead expired the attempt at once", 10*time.Second, tc.skew)
			}
			// Past it — and past it by this worker's clock, which is the only
			// clock that can be compared with the one the deadline was set on.
			h.w.RenewAll(context.Background(), base.Add(31*time.Second))
			h.waitDone()
			if err := h.taskCtx("skewed").Err(); err == nil {
				t.Errorf("the handler is still running 31s into a 30s grant: the deadline was taken "+
					"from lease_until, which this coordinator dated %s away, so the worker will never "+
					"abort and the task can run twice", tc.skew)
			}
			if got := h.w.Ledger().Held(); got != 0 {
				t.Errorf("ledger holds %d after the lease expired, want 0", got)
			}
		})
	}
}

// The other end of the same property: a grant this worker cannot read at all.
// lease_ms is field 8 and additive, so an Assign without it is what a
// pre-R2 coordinator — or any second producer of Assign — puts on the wire,
// and the worker has nothing else to date a deadline from (lease_until is the
// coordinator's clock, which is exactly what the test above rules out). An
// accepted attempt would then have expires zero, RenewAll's expiry could never
// fire, and Invariant XII's second half would be off on this node only, with
// no error and no log — the same failure the test above fixes, restored by an
// empty field instead of a wrong clock. So it is refused, coded, and the task
// stays placeable elsewhere.
func TestAnAssignWithNoLeaseGrantIsRefusedRatherThanRunWithNoDeadline(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("ungranted", false)

	ack := h.assignLeased("T", "ungranted", 1, 0, 0, 0)
	if ack.GetAccepted() {
		t.Fatalf("the worker accepted an Assign with no lease_ms: it holds a task whose deadline is " +
			"the zero time, so RenewAll can never expire it and a partitioned handler runs to " +
			"completion past a lease the coordinator has already re-placed")
	}
	if got := ack.GetError().GetCode(); got != "SCHEMA_MISMATCH" {
		t.Errorf("refusal code %q, want SCHEMA_MISMATCH: the two ends disagree about the shape of "+
			"the message, and the coordinator branches on the code", got)
	}
	if !ack.GetError().GetRetryable() {
		t.Errorf("the refusal is not retryable, so a coordinator that omits the grant fails the task " +
			"outright instead of offering it to a node that can hold it")
	}
	if !strings.Contains(ack.GetReason(), "lease_ms") {
		t.Errorf("refusal reason %q does not name lease_ms, so the operator's log says only that "+
			"some schema disagreed", ack.GetReason())
	}
	if got := h.w.Ledger().Held(); got != 0 {
		t.Errorf("ledger holds %d after a refused assign, want 0: the reservation was taken for an "+
			"attempt that never started", got)
	}
}

// assignLeased is assign with the lease grant §8 puts on every Assign: a
// duration, plus the coordinator's own instant for the same grant. skew is what
// the coordinator's clock is offset by, so a test can hand this worker the
// grant a machine whose clock disagrees with the fleet's would receive.
func (h *harness) assignLeased(task, payload string, epoch, coordEpoch uint64, ttl, skew time.Duration) *fabricv0.AssignAck {
	return h.assignLeasedContract(task, payload, epoch, coordEpoch, ttl, skew, 0)
}

func (h *harness) assignLeasedContract(task, payload string, epoch, coordEpoch uint64, ttl, skew time.Duration, capabilityTimeout uint32) *fabricv0.AssignAck {
	h.t.Helper()
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: task, Epoch: epoch, CoordEpoch: coordEpoch,
		LeaseMs:             uint64(ttl / time.Millisecond),
		LeaseUntil:          timestamppb.New(time.Now().Add(skew + ttl)),
		CapabilityTimeoutMs: capabilityTimeout,
		Task:                &fabricv0.Envelope{Id: task, Capability: "test.echo", Payload: []byte(payload)},
		Reserve:             &fabricv0.Resources{Units: oneCPU},
	})
	if err != nil {
		h.t.Fatalf("marshal assign: %v", err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
	if err != nil {
		h.t.Fatalf("assign: %v", err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		h.t.Fatalf("ack: %v", err)
	}
	return &ack
}

func TestCapabilityTimeoutCancelsTaskAndStopsRenewal(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("timed", false)
	h.w.mu.Lock()
	h.w.caps[0].TimeoutMs = 40
	h.w.mu.Unlock()
	if ack := h.assignLeasedContract("T", "timed", 1, 0, time.Hour, 0, 40); !ack.GetAccepted() {
		t.Fatalf("timeout assign refused: %v", ack.GetError())
	}
	h.waitEntered("timed")
	h.waitDone()
	if err := h.taskCtx("timed").Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("task context error = %v, want capability deadline", err)
	}
	if got := h.w.Ledger().Held(); got != 0 {
		t.Fatalf("ledger holds %d after capability timeout, want 0", got)
	}
	select {
	case c := <-h.completes:
		if got := c.GetError().GetCode(); got != "TIMEOUT" {
			t.Fatalf("completion error code = %q, want TIMEOUT", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout attempt did not complete")
	}
}

func TestCapabilityTimeoutKeepsCapacityUntilAStubbornHandlerExits(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("stubborn-timeout", true)
	h.expect("next", false)
	h.w.mu.Lock()
	h.w.caps[0].TimeoutMs = 40
	h.w.mu.Unlock()
	if ack := h.assignLeasedContract("T", "stubborn-timeout", 1, 0, time.Hour, 0, 40); !ack.GetAccepted() {
		t.Fatalf("timeout assign refused: %v", ack.GetError())
	}
	h.waitEntered("stubborn-timeout")
	select {
	case <-h.taskCtx("stubborn-timeout").Done():
	case <-time.After(5 * time.Second):
		t.Fatal("stubborn handler's context did not reach its capability deadline")
	}
	if got := h.w.Ledger().Held(); got != 1 {
		t.Fatalf("ledger holds %d after timeout while handler still runs, want 1", got)
	}
	if ack := h.assignLeased("N", "next", 1, 0, time.Hour, 0); ack.GetAccepted() {
		t.Fatal("worker accepted a second task while a timed-out handler still consumed its capacity")
	}
	h.release("stubborn-timeout")
	h.waitDone()
	if got := h.w.Ledger().Held(); got != 0 {
		t.Fatalf("ledger holds %d after stubborn handler exited, want 0", got)
	}
	select {
	case c := <-h.completes:
		if got := c.GetError().GetCode(); got != "TIMEOUT" {
			t.Fatalf("completion error code = %q, want TIMEOUT", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout attempt did not complete after handler exit")
	}
}

func TestReportCostIgnoresNegativeValues(t *testing.T) {
	s := &costSink{}
	ctx := context.WithValue(context.Background(), costKey{}, s)
	ReportCost(ctx, -1)
	if s.set.Load() {
		t.Fatal("negative ReportCost marked a correction that the coordinator rejects")
	}
	ReportCost(ctx, 0)
	if !s.set.Load() || s.micro.Load() != 0 {
		t.Fatalf("zero ReportCost = set:%v micro:%d, want explicit zero correction", s.set.Load(), s.micro.Load())
	}
}

// A handler that has already lost its lease still finishes — a stubborn one is
// inside a syscall and nothing can stop it — but its result is guaranteed to be
// refused, because the COMMIT is fenced on the epoch this worker no longer
// holds. Spilling it first writes a multi-gigabyte object into a store that
// nothing will read and nothing evicts: §17 row 3's whole subject is that a
// large output is expensive, and this is the one place the fabric pays for one
// on purpose after learning it is worthless.
func TestAResultIsNotSpilledAfterTheLeaseIsGone(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	h.expect("big", true)
	h.assign("T", "big", 1, 0)
	h.waitEntered("big")

	h.setLost("T")
	h.w.RenewAll(context.Background(), time.Now())
	h.setLost()
	h.release("big")
	h.waitDone()

	names, err := h.objects.Hashes()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Errorf("the worker stored %d objects for an attempt whose lease was already gone", len(names))
	}
}

// The other half, so the test above cannot pass by the worker having no spill
// path at all: a result over 64 KiB from an attempt this worker still holds
// does go to the CAS, and travels as the reference §11 describes.
func TestABigResultFromALiveAttemptIsSpilled(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	h.expect("big", false)
	h.assign("T", "big", 1, 0)
	h.waitEntered("big")
	h.release("big")
	h.waitDone()

	names, err := h.objects.Hashes()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 1 {
		t.Errorf("a live attempt's 64 KiB+ result produced %d objects, want 1", len(names))
	}
}

// The other half of "a lost attempt does not spill": what it says instead. A
// Complete carries an outcome oneof, and a worker that fills in neither branch
// sends a message onComplete reads as a *success* with a NULL result — so a
// task whose handler produced a real answer is committed as succeeded with a
// zero-valued one, and Await hands the caller that. Silent data loss, on the
// exact path the fence exists to make safe.
//
// The code has to be LEASE_LOST and not any failure: the coordinator branches
// on it (the row is retried under a new epoch), while an unclassified failure
// would burn an attempt for work nothing was wrong with.
func TestALostLeaseCompletesWithACodeNotAnEmptySuccess(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	h.expect("gone", true)
	h.assign("T", "gone", 1, 0)
	h.waitEntered("gone")

	h.setLost("T")
	h.w.RenewAll(context.Background(), time.Now())
	h.setLost()
	h.release("gone")
	h.waitDone()

	var c *fabricv0.Complete
	select {
	case c = <-h.completes:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never reported the attempt at all")
	}
	if c.GetResult() != nil || c.GetResultRef() != "" {
		t.Fatalf("an attempt whose lease was gone reported a result (%d bytes / ref %q)",
			len(c.GetResult()), c.GetResultRef())
	}
	e := c.GetError()
	if e == nil {
		t.Fatal("the Complete carries no outcome at all; the coordinator commits that as an empty success")
	}
	if e.GetCode() != "LEASE_LOST" {
		t.Fatalf("outcome code %q, want LEASE_LOST: the coordinator retries a lost lease and burns an attempt on anything else", e.GetCode())
	}
}

// Holds is the fence read from inside a handler, and it exists for the one
// worker-originated write with no fenced statement behind it: the end-of-stream
// frame a streaming capability publishes when it finishes (§12). A handler that
// returned normally in the window between losing its lease and being cancelled
// — or a stubborn one that never watches ctx — would otherwise tell the caller
// a void attempt's transcript was whole, and io.EOF cannot be taken back.
//
// A context with no worker in it answers true: Do and a plain Broadcast are not
// attempts at anything, and a fence that failed closed there would refuse every
// local call.
func TestHoldsAnswersForTheAttemptAndNotTheTask(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 2000})
	if !Holds(context.Background()) {
		t.Error("a context that is not an attempt has no fence to lose")
	}
	h.expect("fenced", true)
	h.assign("T", "fenced", 1, 0)
	h.waitEntered("fenced")

	ctx := h.taskCtx("fenced")
	if !Holds(ctx) {
		t.Fatal("a running attempt does not hold its own lease")
	}
	h.setLost("T")
	h.w.RenewAll(context.Background(), time.Now())
	h.setLost()
	if Holds(ctx) {
		t.Error("the fence still reads true after RenewAck named the attempt lost; " +
			"a streaming handler would publish an end-of-stream for a void attempt")
	}
	h.release("fenced")
	h.waitDone()
}

// renewLog replaces the harness's coordinator-side Renew subscriber with one
// that records which leases each Renew asked to keep. The stall check's whole
// effect is on that list — a worker that reports a wedged attempt as still held
// is telling the coordinator not to reap the one row it should — so the list is
// the assertion, not a side effect of it.
func (h *harness) renewLog() func() [][]string {
	h.t.Helper()
	h.renewSub.Unsubscribe()
	var mu sync.Mutex
	var seen [][]string
	sub, err := h.b.Subscribe(bus.SubjRenew("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		var r fabricv0.Renew
		if err := proto.Unmarshal(m.Data, &r); err != nil {
			h.t.Errorf("renew: %v", err)
			return
		}
		ids := []string{}
		for _, l := range r.GetLeases() {
			ids = append(ids, l.GetTaskId())
		}
		mu.Lock()
		seen = append(seen, ids)
		mu.Unlock()
		b, err := proto.Marshal(&fabricv0.RenewAck{})
		if err != nil {
			h.t.Errorf("marshal ack: %v", err)
			return
		}
		m.Reply(b)
	})
	if err != nil {
		h.t.Fatalf("subscribe renew: %v", err)
	}
	h.renewSub = sub
	return func() [][]string {
		mu.Lock()
		defer mu.Unlock()
		return append([][]string(nil), seen...)
	}
}

// progressLog records what reaches the coordinator's PROGRESS subject.
func (h *harness) progressLog() func() []*fabricv0.Progress {
	h.t.Helper()
	var mu sync.Mutex
	var seen []*fabricv0.Progress
	if _, err := h.b.Subscribe(bus.SubjProgress("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		var p fabricv0.Progress
		if err := proto.Unmarshal(m.Data, &p); err != nil {
			h.t.Errorf("progress: %v", err)
			return
		}
		mu.Lock()
		seen = append(seen, &p)
		mu.Unlock()
		m.Reply(nil)
	}); err != nil {
		h.t.Fatalf("subscribe progress: %v", err)
	}
	return func() []*fabricv0.Progress {
		mu.Lock()
		defer mu.Unlock()
		return append([]*fabricv0.Progress(nil), seen...)
	}
}

// The gap this closes is the one thing a lease cannot express. Renewal is a
// ticker: it says the worker process is scheduled, not that the work is moving.
// A handler wedged inside a call that never returns — an HTTP read with no
// deadline, a model server that accepted the request and went quiet — renews
// forever, so the coordinator sees a healthy lease, never reaps, and the task
// occupies its reservation until a human notices. Every other liveness check in
// this file (RenewAll's expiry, the coordinator's reaper) is downstream of the
// lease, so none of them can see it.
//
// Both directions are asserted, and the second is the one that makes the first
// safe to ship: giving up a lease drops a running attempt, so a check that
// cannot tell a slow handler from a wedged one costs work rather than saving
// it. A handler that reports is a handler that must keep its lease no matter
// how long it runs.
func TestASilentHandlerLosesItsLeaseAndAReportingOneKeepsIt(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 4000})
	h.w.cfg.StallTimeout = 20 * time.Second
	renews := h.renewLog()
	h.progressLog()

	base := time.Now()
	h.setClock(base)
	h.expect("quiet", false)
	h.expect("chatty", false)
	for task, payload := range map[string]string{"Q": "quiet", "C": "chatty"} {
		if ack := h.assignLeased(task, payload, 1, 0, time.Hour, 0); !ack.GetAccepted() {
			t.Fatalf("assign %s refused: %v", task, ack.GetReason())
		}
	}
	h.waitEntered("quiet")
	h.waitEntered("chatty")

	// Inside the timeout: dispatch itself counts as advance, or a handler with
	// any setup to do would be given up on before it ran.
	h.setClock(base.Add(10 * time.Second))
	h.w.RenewAll(context.Background(), base.Add(10*time.Second))
	if err := h.taskCtx("quiet").Err(); err != nil {
		t.Fatalf("a handler 10s into a 20s stall timeout was aborted: %v", err)
	}

	// The chatty one says it is working. This is the only evidence that
	// distinguishes it from the quiet one — they are otherwise identical
	// attempts on identical leases.
	h.setClock(base.Add(15 * time.Second))
	ReportProgress(h.taskCtx("chatty"), 0.5, "halfway")

	// Past the timeout for the quiet one, and 10s into it for the chatty one.
	h.setClock(base.Add(25 * time.Second))
	h.w.RenewAll(context.Background(), base.Add(25*time.Second))

	h.waitDone()
	if err := h.taskCtx("quiet").Err(); err == nil {
		t.Error("a handler silent for 25s under a 20s stall timeout is still running: it holds a " +
			"reservation and a lease the coordinator will keep believing, so the task cannot be " +
			"reaped and cannot be placed anywhere else")
	}
	if err := h.taskCtx("chatty").Err(); err != nil {
		t.Errorf("a handler that reported progress 10s ago was aborted under a 20s stall timeout: %v; "+
			"a check that cannot tell a working handler from a wedged one destroys work instead of "+
			"recovering it", err)
	}

	// The lease list is the half the coordinator acts on. Dropping the wedged
	// attempt from the abort path but still renewing it would leave the row
	// held by a worker that is no longer running it — worse than not checking
	// at all, because now nothing is executing and nothing will reap.
	got := renews()
	if len(got) == 0 {
		t.Fatal("no Renew reached the coordinator")
	}
	last := got[len(got)-1]
	if len(last) != 1 || last[0] != "C" {
		t.Errorf("the Renew after the stall asked to keep %v, want [C]: the stalled attempt must "+
			"leave the renew list, or the coordinator holds the row for a worker that gave it up",
			last)
	}
}

// A stall timeout of zero is off, and it has to be the default: the check can
// only judge a handler that reports, so any non-zero fleet-wide default would
// abort every attempt whose adapter simply never calls ReportProgress — which
// today is all of them but agentd. Off means a handler that never says a word
// runs as long as its lease allows, exactly as before.
func TestWithNoStallTimeoutASilentHandlerIsLeftAlone(t *testing.T) {
	h := newHarness(t, oneCPU) // StallTimeout unset: the default
	renews := h.renewLog()

	base := time.Now()
	h.setClock(base)
	h.expect("silent", false)
	if ack := h.assignLeased("T", "silent", 1, 0, time.Hour, 0); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetReason())
	}
	h.waitEntered("silent")

	// Just short of lease_until. The lease is still the bound — RenewAll's
	// expiry check is untouched by any of this — so the assertion is that
	// silence alone did not shorten it.
	h.setClock(base.Add(59 * time.Minute))
	h.w.RenewAll(context.Background(), base.Add(59*time.Minute))

	if err := h.taskCtx("silent").Err(); err != nil {
		t.Errorf("a silent handler was aborted 59m into its 1h lease with no stall timeout set: %v; "+
			"every adapter that does not report progress would lose its long tasks on upgrade", err)
	}
	got := renews()
	if len(got) == 0 || len(got[len(got)-1]) != 1 {
		t.Errorf("the last Renew asked to keep %v, want the one held lease", got)
	}
}

// ReportProgress is the producer PROGRESS never had: the wire message, the
// subject, the coordinator handler and the fenced store write have all been
// built since R2, with nothing in production code calling them. It carries the
// attempt's epoch because it is a worker-to-coordinator write like any other
// and must be fenced on the same {task, epoch, worker} triple — a report from a
// handler the reaper already took the task away from is a report about a dead
// attempt and must not be recorded against the live one.
func TestProgressIsReportedAgainstTheAttemptThatSentIt(t *testing.T) {
	h := newHarness(t, oneCPU)
	progress := h.progressLog()
	h.expect("work", false)
	if ack := h.assignLeased("T", "work", 7, 0, time.Hour, 0); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetReason())
	}
	h.waitEntered("work")

	ReportProgress(h.taskCtx("work"), 0.25, "quarter")

	got := progress()
	if len(got) != 1 {
		t.Fatalf("the coordinator got %d progress reports, want 1", len(got))
	}
	p := got[0]
	if p.GetTaskId() != "T" || p.GetEpoch() != 7 || p.GetWorkerId() != h.w.ID() {
		t.Errorf("progress reported {task %q, epoch %d, worker %q}, want {T, 7, %s}: the coordinator "+
			"fences this write on all three, so a wrong one is silently dropped",
			p.GetTaskId(), p.GetEpoch(), p.GetWorkerId(), h.w.ID())
	}
	if p.GetFraction() != 0.25 || p.GetNote() != "quarter" {
		t.Errorf("progress carried {%v, %q}, want {0.25, \"quarter\"}", p.GetFraction(), p.GetNote())
	}

	// A ctx with no attempt on it — a Command handler, or any plain context —
	// has no lease for a report to be fenced on. It must be a no-op rather than
	// a panic: this is exported, and an adapter shared between the task lane
	// and the command lane would otherwise crash the worker on the second one.
	ReportProgress(context.Background(), 1, "nowhere")
	if len(progress()) != 1 {
		t.Error("a progress report from a ctx with no attempt reached the coordinator")
	}
}

// TestADrainingWorkerFinishesWhatItHasAndRefusesWhatItDoesNot is the reason
// drain exists at all.
//
// Close is the abrupt shutdown: it cancels every handler ctx, the attempt
// fails, and Reap routes a non-idempotent one to `blocked` with
// INTERRUPTED_NON_IDEMPOTENT rather than re-placing it, because nothing can
// know how far its side effects got. That is right for a node that died and
// wrong for `systemctl restart`, which would otherwise park one human-gated
// task per in-flight attempt every time a node is upgraded — and this repo now
// ships a unit file whose Restart= makes that a routine event.
//
// So drain has to do three separate things, and each of them is a way this can
// be got wrong:
//
//   - It must not cancel what is running. A "drain" that cancels is Close with
//     a longer name and buys nothing.
//   - It must refuse new work locally. The advert is what §8 places against,
//     but the advert is a heartbeat stale at best, so an Assign decided a moment
//     before the drain is still in flight and only the refusal can catch it.
//   - It must actually wait. A drain that returns immediately lets the caller
//     reach Close while the handler is still going, which is the abrupt path
//     again.
func TestADrainingWorkerFinishesWhatItHasAndRefusesWhatItDoesNot(t *testing.T) {
	h := newHarness(t, map[string]int64{"cpu_milli": 4000}) // room for more than one
	h.expect("running", false)
	h.expect("newcomer", false)

	if ack := h.assign("t1", "running", 1, 1); !ack.GetAccepted() {
		t.Fatalf("first assign refused: %s", ack.GetReason())
	}
	h.waitEntered("running")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	drained := make(chan error, 1)
	go func() { drained <- h.w.Drain(ctx) }()

	// It waits. If Drain returns here the caller goes straight to Close and the
	// running handler is cancelled after all.
	select {
	case err := <-drained:
		t.Fatalf("Drain returned while an attempt was still running (err=%v); the caller's next call is Close, "+
			"which cancels it", err)
	case <-time.After(200 * time.Millisecond):
	}

	if !h.w.Advert().GetDraining() {
		t.Error("advert does not say draining: the coordinator goes on scoring this worker as a placement " +
			"target for as long as it takes to shut down")
	}

	// And it refuses. Retryably: nothing is wrong with the task, this node is
	// leaving — a non-retryable refusal would fail the submitter's task over a
	// planned restart.
	ack := h.assign("t2", "newcomer", 1, 1)
	if ack.GetAccepted() {
		t.Error("a draining worker accepted new work; it will still be running when the process exits, " +
			"and the attempt lands in blocked")
	}
	if !ack.GetError().GetRetryable() {
		t.Errorf("refusal is not retryable (code=%q): a planned restart would fail the task instead of "+
			"moving it to another node", ack.GetError().GetCode())
	}

	// The running handler is untouched. This is the assertion that separates a
	// drain from a Close.
	if err := h.taskCtx("running").Err(); err != nil {
		t.Errorf("drain cancelled the running handler's ctx (%v); that is Close, and it is what leaves a "+
			"non-idempotent attempt blocked", err)
	}

	h.release("running")
	h.waitDone()
	select {
	case err := <-drained:
		if err != nil {
			t.Errorf("Drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Drain never returned after the last attempt finished; the process would hang until its " +
			"supervisor SIGKILLed it, which is the abrupt shutdown again")
	}
}

// TestDrainGivesUpRatherThanHangingForever pins the deadline. A worker that
// waits forever for a handler that never returns is a node that never restarts
// — so there has to be a point at which Close's abrupt path is the right answer
// after all, and the caller has to be told it was reached.
func TestDrainGivesUpRatherThanHangingForever(t *testing.T) {
	h := newHarness(t, oneCPU)
	h.expect("stuck", true) // stubborn: ignores cancellation entirely
	if ack := h.assign("t1", "stuck", 1, 1); !ack.GetAccepted() {
		t.Fatalf("assign refused: %s", ack.GetReason())
	}
	h.waitEntered("stuck")

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := h.w.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Drain err = %v, want DeadlineExceeded: a drain that cannot finish has to hand back to "+
			"Close, or the supervisor's stop timeout SIGKILLs the process instead", err)
	}
}

// TestAssignRefusesAGrantForTheWrongRequiredNode pins the journey-7A fail
// closed on the worker's assign path (CT14 wrong-node-execution): a task whose
// durable scope declares a required node ("required-node:<node>", fabric.Node)
// must not be granted to a worker on any other node — even if a stale
// coordinator or a replayed grant tried. The same grant addressed to this
// worker's own node is accepted unchanged.
func TestAssignRefusesAGrantForTheWrongRequiredNode(t *testing.T) {
	h := newHarness(t, oneCPU)
	assign := func(task, scope string) *fabricv0.AssignAck {
		t.Helper()
		b, err := proto.Marshal(&fabricv0.Assign{
			TaskId: task, Epoch: 1, CoordEpoch: 0,
			LeaseMs:  uint64(time.Hour / time.Millisecond),
			RunToken: "tok-" + task,
			Task:     &fabricv0.Envelope{Id: task, Capability: "test.echo", Scope: scope, Payload: []byte(task)},
			Reserve:  &fabricv0.Resources{Units: oneCPU},
		})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
		if err != nil {
			t.Fatalf("assign %s: %v", task, err)
		}
		var ack fabricv0.AssignAck
		if err := proto.Unmarshal(rb, &ack); err != nil {
			t.Fatalf("ack %s: %v", task, err)
		}
		return &ack
	}

	// Wrong node: this worker is on node "omen" but the job requires node-x.
	refused := assign("P-remote", "required-node:node-x")
	if refused.GetAccepted() {
		t.Fatal("a grant for a node different from the job's required node was accepted")
	}
	if got := refused.GetError().GetCode(); got != "SCHEMA_MISMATCH" {
		t.Fatalf("wrong-node refusal code = %q, want SCHEMA_MISMATCH", got)
	}
	if msg := refused.GetReason(); !strings.Contains(msg, "node-x") || !strings.Contains(msg, "omen") {
		t.Fatalf("wrong-node refusal reason = %q, want it to name both the required and this node", msg)
	}
	// The refusal reserved nothing.
	if held := h.w.Ledger().Held(); held != 0 {
		t.Fatalf("a refused wrong-node grant reserved %d units", held)
	}

	// Same pin, matching node: accepted and runs normally.
	h.expect("P-local", false)
	ok := assign("P-local", "required-node:omen")
	if !ok.GetAccepted() {
		t.Fatalf("a grant for the job's required node was refused: %v", ok.GetError())
	}
	h.waitEntered("P-local")
	h.release("P-local")
	h.waitDone()

	// A scope that is not a pin (the historical preference form) is untouched.
	h.expect("P-pref", false)
	ok2 := assign("P-pref", "omen/session-7")
	if !ok2.GetAccepted() {
		t.Fatalf("a non-pin scope assign was refused: %v", ok2.GetError())
	}
	h.waitEntered("P-pref")
	h.release("P-pref")
	h.waitDone()
}
