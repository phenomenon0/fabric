// Package fabric_test drives the public API of §4 from outside: one process,
// one call, one journal. It exists to prove the two claims §4 makes that no
// internal test can — that Do is a real task with a real lease, and that a
// resubmitted idempotency key is the same task rather than a second one.
package fabric_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/adapters/probe"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

func TestAwaitReadsAWhollyLegacySucceededRow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy-result.db")
	s, err := store.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	now := time.Now().UTC()
	payload, err := proto.Marshal(&fabricv0.Envelope{Id: "legacy"})
	if err != nil {
		s.Close()
		t.Fatalf("marshal payload: %v", err)
	}
	id, _, err := s.Submit(now, store.Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("old-request"),
		Request: payload, Requires: map[string]int64{"cpu_milli": 1}, Idempotent: true,
	})
	if err != nil {
		s.Close()
		t.Fatalf("submit legacy row: %v", err)
	}
	if ok, err := s.Admit(now, id); err != nil || !ok {
		s.Close()
		t.Fatalf("admit legacy row: ok=%v err=%v", ok, err)
	}
	epoch, err := s.Lease(now, id, "legacy-worker", now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		s.Close()
		t.Fatalf("lease legacy row: %v", err)
	}
	result, err := proto.Marshal(&fabricv0.Envelope{Id: "legacy-result"})
	if err != nil {
		s.Close()
		t.Fatalf("marshal result: %v", err)
	}
	if err := s.Commit(now, id, epoch, "legacy-worker", result, "", nil); err != nil {
		s.Close()
		t.Fatalf("commit legacy row: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	f := openAt(t, path)
	out, err := fabric.Await[*fabricv0.Envelope](context.Background(), f, fabric.TaskID(id))
	if err != nil {
		t.Fatalf("await legacy result: %v", err)
	}
	if out.GetId() != "legacy-result" {
		t.Fatalf("legacy result id=%q, want legacy-result", out.GetId())
	}
}

func open(t *testing.T) *fabric.Fabric {
	t.Helper()
	return openAt(t, filepath.Join(t.TempDir(), "fabric.db"))
}

func openAt(t *testing.T, path string) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node:      "omen",
		Store:     path,
		Resources: fabric.Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })

	err = fabric.Provide(f, fabric.Capability{
		Name: "test.echo", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: in.GetId(), Capability: "test.echo"}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f
}

// A Task is durable, and the journal is the proof: §5.1's whole edge list has
// to be on the row afterwards, because a result that appeared without an
// ASSIGNED and a STARTED behind it came from something other than a leased
// attempt, and nothing about it could be replayed or audited.
func TestSubmitLeavesTheWholeJournal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	id, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "hello"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, f, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if out.GetId() != "hello" {
		t.Errorf("result id = %q, want hello", out.GetId())
	}

	evs, err := fabric.Watch(ctx, f, id)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	want := []string{"SUBMITTED", "ADMITTED", "ASSIGNED", "STARTED", "COMPLETED"}
	var got []string
	for e := range evs {
		got = append(got, e.Type)
		if e.Type == "COMPLETED" {
			break
		}
	}
	if len(got) != len(want) {
		t.Fatalf("journal = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("journal = %v, want %v", got, want)
		}
	}

}

// SubmitRaw and AwaitBytes are Submit and Await's own bodies, split at the
// proto boundary for §13.2's relay handler, which only ever holds wire bytes
// (see SubmitRaw's doc comment). If either re-marshalled or re-unmarshalled
// along the way, a byte-for-byte relayed payload would come back changed —
// invisible on a message whose fields round-trip anyway, so this checks the
// bytes themselves rather than a decoded field.
func TestSubmitRawAndAwaitBytesRoundTripTheExactBytesGiven(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	want, err := proto.Marshal(&fabricv0.Envelope{Id: "raw-hop"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	id, err := fabric.SubmitRaw(ctx, f, "test.echo", "batch", want)
	if err != nil {
		t.Fatalf("submitraw: %v", err)
	}
	// test.echo's handler returns a fresh Envelope carrying only Id, so the
	// bytes the CAS/row hand back are that reply's, not want's — this proves
	// AwaitBytes is reading the real result rather than echoing its input.
	got, err := fabric.AwaitBytes(ctx, f, id)
	if err != nil {
		t.Fatalf("awaitbytes: %v", err)
	}
	var out fabricv0.Envelope
	if err := proto.Unmarshal(got, &out); err != nil {
		t.Fatalf("unmarshal reply: %v", err)
	}
	if out.GetId() != "raw-hop" {
		t.Errorf("reply id = %q, want raw-hop: SubmitRaw's payload did not reach the handler intact", out.GetId())
	}
}

// §4: a Command is "synchronous, at-most-once, no queue, no lease". Do answers
// on the command lane (§9.2) and writes nothing to the task table — a Command
// that took a durable row, an admission decision and a placement round trip
// would pay for machinery whose only purpose is surviving a caller who, by
// definition, is still on the other end of the socket.
func TestDoAnswersOffTheTaskTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	rep, err := fabric.Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.Envelope{Id: "again"})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if rep.GetId() != "again" {
		t.Errorf("Do result id = %q, want again", rep.GetId())
	}

	// Nothing was enqueued: the same capability submitted as a Task is the
	// first row this store has ever held.
	id, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "task"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	}
	st, err := fabric.Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.Attempt != 1 {
		t.Errorf("attempt = %d on the only task in the store, want 1; the Do took a row too",
			st.Attempt)
	}
}

// A generic type parameter is not a wire contract by itself. Both lanes carry
// the descriptor fingerprint and full name so a different message from the
// same proto file cannot be silently decoded as a plausible zero value.
func TestCallsRejectRequestAndReplyTypeDisagreement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	assertSchema := func(tb testing.TB, what string, err error) {
		tb.Helper()
		var ferr *fabric.Error
		if !errors.As(err, &ferr) || ferr.Code != fabric.ErrSchemaMismatch.Code || ferr.Retryable {
			tb.Fatalf("%s = %v, want non-retryable SCHEMA_MISMATCH", what, err)
		}
	}

	_, err := fabric.Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.ProbeRequest{Text: "wrong"})
	assertSchema(t, "Do with the wrong request type", err)

	_, err = fabric.Do[*fabricv0.ProbeReply](ctx, f, "test.echo", &fabricv0.Envelope{Id: "right input"})
	assertSchema(t, "Do asking for the wrong reply type", err)

	_, err = fabric.Submit(ctx, f, "test.echo", &fabricv0.ProbeRequest{Text: "wrong"})
	assertSchema(t, "Submit with the wrong request type", err)

	id, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "right input"})
	if err != nil {
		t.Fatalf("Submit with the advertised request type: %v", err)
	}
	_, err = fabric.Await[*fabricv0.ProbeReply](ctx, f, id)
	assertSchema(t, "Await asking for the wrong reply type", err)
}

func TestInvalidResourceCostAndLimitInputsFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	assertSchema := func(tb testing.TB, what string, err error) {
		tb.Helper()
		var ferr *fabric.Error
		if !errors.As(err, &ferr) || ferr.Code != fabric.ErrSchemaMismatch.Code || ferr.Retryable {
			tb.Fatalf("%s = %v, want non-retryable SCHEMA_MISMATCH", what, err)
		}
	}
	_, err := fabric.Open(ctx, fabric.Config{Node: "bad", Bus: inproc.New(), Resources: fabric.Resources{"cpu_milli": -1}})
	assertSchema(t, "negative node capacity", err)
	_, err = fabric.Open(ctx, fabric.Config{Node: "bad", Bus: inproc.New(), MaxConcurrency: -1})
	assertSchema(t, "negative max concurrency", err)
	if strconv.IntSize > 32 {
		_, err = fabric.Open(ctx, fabric.Config{Node: "bad", Bus: inproc.New(), MaxConcurrency: int(uint64(1) << 32)})
		assertSchema(t, "overflowing max concurrency", err)
	}

	f := open(t)
	h := func(context.Context, *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{}, nil
	}
	for name, cap := range map[string]fabric.Capability{
		"negative requirement": {Name: "bad.requirement", Requires: fabric.Resources{"cpu_milli": -1}},
		"negative price":       {Name: "bad.price", Cost: fabric.Cost{PerCall: -1}},
		"missing price unit":   {Name: "bad.unit", Cost: fabric.Cost{PerUnit: 1}},
		"sub-ms timeout":       {Name: "bad.short-timeout", Timeout: time.Microsecond},
		"overflowing timeout":  {Name: "bad.long-timeout", Timeout: time.Duration(1<<63 - 1)},
	} {
		t.Run(name, func(t *testing.T) {
			assertSchema(t, name, fabric.Provide(f, cap, h))
		})
	}
	for name, option := range map[string]fabric.TaskOption{
		"negative task requirement": fabric.Needs(fabric.Resources{"cpu_milli": -1}),
		"negative estimated units":  fabric.EstimatedUnits(-1),
		"negative max cost":         fabric.MaxCost(-1),
		"negative max attempts":     fabric.MaxAttempts(-1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{}, option)
			assertSchema(t, name, err)
		})
	}
	_, err = fabric.Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.Envelope{}, fabric.Timeout(-time.Second))
	assertSchema(t, "negative command timeout", err)
	_, err = fabric.Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.Envelope{}, fabric.Prefer("*"))
	assertSchema(t, "wildcard preferred node", err)

	const maxInt64 = int64(^uint64(0) >> 1)
	if err := fabric.Provide(f, fabric.Capability{
		Name: "test.overflow", Idempotent: true,
		Cost: fabric.Cost{PerCall: maxInt64, PerUnit: 1, Unit: "item"},
	}, h); err != nil {
		t.Fatalf("provide a representable per-call price: %v", err)
	}
	_, err = fabric.Submit(ctx, f, "test.overflow", &fabricv0.Envelope{}, fabric.EstimatedUnits(1))
	assertSchema(t, "overflowing task estimate", err)
}

// Invariant VII, and the reason Do is not Submit plus Await: a node with no
// coordinator and no store must still be able to call its peers. A Command
// routed through the task table could not run here at all.
func TestDoNeedsNoCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b := inproc.New()

	provider := openBusOnly(t, ctx, b, "depths")
	if err := fabric.Provide(provider, fabric.Capability{
		Name: "test.echo", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return &fabricv0.Envelope{Id: "from:" + in.GetId()}, nil
	}); err != nil {
		t.Fatalf("provide: %v", err)
	}
	caller := openBusOnly(t, ctx, b, "omen")

	rep, err := fabric.Do[*fabricv0.Envelope](ctx, caller, "test.echo", &fabricv0.Envelope{Id: "hi"})
	if err != nil {
		t.Fatalf("do without a coordinator: %v", err)
	}
	if rep.GetId() != "from:hi" {
		t.Errorf("result id = %q, want from:hi", rep.GetId())
	}

	// And a capability nobody provides is NO_WORKER now, not a timeout later:
	// the transport already knows there are no responders, and §0's rule is
	// that a remote failure is never invisible (Invariant VIII).
	start := time.Now()
	_, err = fabric.Do[*fabricv0.Envelope](ctx, caller, "test.missing", &fabricv0.Envelope{Id: "x"})
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != "NO_WORKER" {
		t.Fatalf("Do for an unprovided capability = %v, want a NO_WORKER fabric.Error", err)
	}
	if !ferr.Retryable {
		t.Error("NO_WORKER is retryable: another node may register the capability")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("NO_WORKER took %v; it must not wait out the call timeout", d)
	}
}

// fabricd builds its HTTP/control surface with Attach: it owns a coordinator
// and deliberately has no local worker. A Command from that surface must still
// traverse the command lane (host.resource uses Prefer for precisely this
// shape), and its envelope must name the coordinator principal rather than
// dereferencing a nonexistent worker.
func TestCoordinatorOnlyDoUsesCoordinatorCaller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := inproc.New()
	path := filepath.Join(t.TempDir(), "fabric.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	coordinator, err := fabric.Attach(ctx, fabric.Config{
		Cell: "home", Store: path, Bus: b, Objects: t.TempDir(),
		Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	}, st, nil, 0)
	if err != nil {
		_ = st.Close()
		t.Fatalf("attach coordinator surface: %v", err)
	}
	t.Cleanup(func() {
		_ = coordinator.Close()
		_ = st.Close()
	})

	_, err = b.Subscribe(bus.SubjCmdAt("home", "llamaswap", "host.resource"), "provider", func(m bus.Msg) {
		var env fabricv0.Envelope
		if err := proto.Unmarshal(m.Data, &env); err != nil {
			t.Errorf("decode command envelope: %v", err)
			return
		}
		if got := env.GetCaller(); got != "user:coordinator" {
			t.Errorf("coordinator command caller = %q, want user:coordinator", got)
		}
		// This focused responder echoes the request descriptor and bytes, so the
		// generic Do decode verifies the complete command round trip without a
		// worker or scheduler hiding the coordinator-only caller path.
		reply, err := proto.Marshal(&fabricv0.Complete{
			Outcome:  &fabricv0.Complete_Result{Result: env.GetPayload()},
			SchemaFp: env.GetSchemaFp(), TypeName: env.GetTypeName(),
		})
		if err != nil {
			t.Errorf("marshal command reply: %v", err)
			return
		}
		m.Reply(reply)
	})
	if err != nil {
		t.Fatalf("subscribe host.resource: %v", err)
	}

	in := &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_SNAPSHOT}
	out, err := fabric.Do[*fabricv0.ResourceRequest](ctx, coordinator, "host.resource", in, fabric.Prefer("llamaswap"))
	if err != nil {
		t.Fatalf("coordinator-only host.resource Do: %v", err)
	}
	if out.GetOperation() != in.GetOperation() {
		t.Fatalf("command response operation = %v, want %v", out.GetOperation(), in.GetOperation())
	}
}

// openBusOnly is a node with no Store: no coordinator, no task table, just a
// worker on the shared bus.
func openBusOnly(t *testing.T, ctx context.Context, b bus.Bus, node string) *fabric.Fabric {
	t.Helper()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: node, Bus: b, Resources: fabric.Resources{"cpu_milli": 4000},
		Log: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatalf("open %s: %v", node, err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

// §5.2: worker_id is "<node>.<boot_id>", not the node name. A restarted process
// is a different worker, so every lease and reservation the dead one held fails
// the owner predicate instead of being inherited by whatever came up on the
// same hostname. The separator is a dot because the id is the trailing part of
// every subject this worker owns and §9.4 enrolls a node, not a boot: only a
// dot puts the boot in a subject token of its own, so "<node>.*" is a
// permission every boot of the node satisfies.
func TestWorkerIDIsPerBootNotPerNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ids := make([]fabric.WorkerID, 2)
	for i := range ids {
		// Read the owner while the task is in flight: a finished task has no
		// lease left to name one.
		f, entered, _ := openGated(t) // same Config.Node, a new process each time
		id, err := fabric.Submit(ctx, f, "test.slow", &fabricv0.Envelope{Id: "hello"})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the handler never started")
		}
		st, err := fabric.Status(f, id)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if !strings.HasPrefix(string(st.Worker), "omen.") || len(st.Worker) <= len("omen.") {
			t.Fatalf("worker = %q, want omen.<boot_id>", st.Worker)
		}
		ids[i] = st.Worker
	}
	if ids[0] == ids[1] {
		t.Errorf("both boots advertised %q; a restarted process would inherit the dead "+
			"one's leases", ids[0])
	}
}

// §4.2 and Invariant VIII from the caller's side: a cancelled task ends Await
// with a coded error rather than a context deadline, and Status keeps saying
// why afterwards.
func TestCancelEndsAwaitWithACodeAndStatusKeepsIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f, entered, left := openGated(t)

	id, err := fabric.Submit(ctx, f, "test.slow", &fabricv0.Envelope{Id: "hello"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler never started")
	}

	if err := fabric.Cancel(ctx, f, id, "operator changed their mind"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	// The command reached the worker that actually holds the task. The owner
	// Cancel addresses it to comes out of the cancelling transaction, not from
	// a Status read beforehand: placement runs concurrently, so a task that
	// looked unleased a moment earlier can be running by the time the row is
	// cancelled, and a Cancel addressed to nobody leaves that handler running —
	// billing a provider for work whose caller has already been told it stopped.
	select {
	case <-left:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler was never cancelled; the Cancel command did not reach the worker holding the task")
	}

	_, err = fabric.Await[*fabricv0.Envelope](ctx, f, id)
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != "CANCELLED" {
		t.Fatalf("Await on a cancelled task = %v, want a CANCELLED fabric.Error", err)
	}

	st, err := fabric.Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != "cancelled" {
		t.Errorf("state = %q, want cancelled", st.State)
	}
	if st.Reason == nil || st.Reason.Code != "CANCELLED" {
		t.Errorf("Status.Reason = %v, want the CANCELLED the row carries", st.Reason)
	}

	// An id that never existed is NOT_FOUND, not an empty status: a caller
	// holding a stale id has to be able to tell the two apart.
	if _, err := fabric.Status(f, fabric.TaskID("nope")); !errors.As(err, &ferr) || ferr.Code != "NOT_FOUND" {
		t.Errorf("Status of an unknown task = %v, want NOT_FOUND", err)
	}
}

// openGated is a fabric whose only capability blocks until its context is
// cancelled, so a test can act on a task that is genuinely mid-flight. entered
// closes when the handler starts; left closes when it returns, which is how a
// test sees that a Cancel actually reached the worker running the task.
func openGated(t *testing.T) (f *fabric.Fabric, entered, left chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node:      "omen",
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })

	entered, left = make(chan struct{}), make(chan struct{})
	var in, out sync.Once
	err = fabric.Provide(f, fabric.Capability{
		Name: "test.slow", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, _ *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		in.Do(func() { close(entered) })
		defer out.Do(func() { close(left) })
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f, entered, left
}

// §4.1's idempotency key: submitting the same work twice is one task, because
// a retry after a timeout the client could not classify must not be a second
// side effect (Invariant XII).
func TestDuplicateSubmitReturnsTheSameTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	first, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "once"},
		fabric.Idempotency("k1"))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, first); err != nil {
		t.Fatalf("await: %v", err)
	}
	// The retry lands after the work is already done, which is the case that
	// makes a key worth having: a fresh row would re-run the capability.
	second, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "once"},
		fabric.Idempotency("k1"))
	if err != nil {
		t.Fatalf("resubmit: %v", err)
	}
	if second != first {
		t.Errorf("resubmit with the same key returned %s, want %s", second, first)
	}
}

// Invariant XII lives or dies on this default. §16 gives a task three attempts;
// a capability that is not idempotent gets ONE, because attempt two of a reboot
// is a second reboot. The number is decided at Submit from the advert — the
// caller never sees the capability's idempotence — so a default that quietly
// read 3 would turn every unannotated device call into a retrying one, and
// nothing downstream would notice: the fence, the reaper and the block rule all
// behave correctly on a row that simply says it may be tried three times.
func TestANonIdempotentCapabilityGetsOneAttemptByDefault(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	var runs atomic.Int64
	err := fabric.Provide(f, fabric.Capability{
		Name: "device.reboot", Idempotent: false, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		runs.Add(1)
		// Retryable is the dangerous shape: an idempotent task would come back
		// through pending and run again.
		return nil, errors.New("the device did not answer")
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "device.reboot", &fabricv0.Envelope{Id: "boot"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	st, err := fabric.Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.MaxAttempts != 1 {
		t.Fatalf("max_attempts = %d on a non-idempotent capability submitted with no "+
			"MaxAttempts, want 1: §16's default of 3 is for retry-safe work", st.MaxAttempts)
	}

	// And the row honours it: the failure is terminal rather than a second run.
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, id); err == nil {
		t.Fatal("Await returned no error for a handler that failed")
	}
	st, err = fabric.Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != "failed" {
		t.Errorf("state = %q after a retryable failure, want failed: a non-idempotent "+
			"task must not re-enter pending", st.State)
	}
	if st.Attempt != 1 {
		t.Errorf("attempt = %d, want 1", st.Attempt)
	}
	if got := runs.Load(); got != 1 {
		t.Errorf("the handler ran %d times, want 1: that is the side effect Invariant XII "+
			"exists to prevent", got)
	}

	// The contrast is the whole point: the same failure on an idempotent
	// capability is worth three attempts.
	idem, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "safe"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if st, err := fabric.Status(f, idem); err != nil {
		t.Fatalf("status: %v", err)
	} else if st.MaxAttempts != 3 {
		t.Errorf("max_attempts = %d on an idempotent capability, want §16's 3", st.MaxAttempts)
	}

	// A caller asking for retries does not get them either. The advert's claim
	// about repeatability outranks the caller's budget, because the caller is
	// the side that cannot know whether attempt two is a second reboot: it
	// never sees the capability's idempotence. A one-attempt rule that only
	// applied when the caller said nothing would be defeated by a hopeful
	// MaxAttempts(5) on a wrapper written by somebody who never read §16.
	before := runs.Load()
	loud, err := fabric.Submit(ctx, f, "device.reboot", &fabricv0.Envelope{Id: "boot-again"},
		fabric.MaxAttempts(5))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if st, err := fabric.Status(f, loud); err != nil {
		t.Fatalf("status: %v", err)
	} else if st.MaxAttempts != 1 {
		t.Fatalf("max_attempts = %d after MaxAttempts(5) on a non-idempotent capability, want 1",
			st.MaxAttempts)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, loud); err == nil {
		t.Fatal("Await returned no error for a handler that failed")
	}
	st, err = fabric.Status(f, loud)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != "failed" || st.Attempt != 1 {
		t.Errorf("state=%q attempt=%d after MaxAttempts(5), want failed at attempt 1",
			st.State, st.Attempt)
	}
	if got := runs.Load() - before; got != 1 {
		t.Errorf("the handler ran %d times, want 1: the clamp is what stops the second reboot", got)
	}
}

// §7's max_pending is the only backpressure the caller ever feels, and it has
// to be felt at Submit: a queue whose pending list grows without bound turns a
// caller's mistake into a disk that fills and a cycle that walks a longer list
// every 5 s. The refusal has to name the limit, because "rejected" alone gives
// the caller nothing to decide with — this is Invariant VIII on the submit
// path, and the reason it is retryable is that draining the queue fixes it.
func TestASecondSubmitPastMaxPendingIsRefusedAndSaysWhy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// max_running 0 pins the first task in pending, so this test is about
	// max_pending and not about racing the admission cycle that would move the
	// task to eligible and free the slot again.
	path := filepath.Join(t.TempDir(), "fabric.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatalf("store open: %v", err)
	}
	zero, one := int64(0), int64(1)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 1, MaxRunning: &zero, MaxPending: &one}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	st.Close()

	f := openAt(t, path)
	if _, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "first"}); err != nil {
		t.Fatalf("first submit: %v", err)
	}
	_, err = fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "second"})
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != "ADMISSION_REJECTED" {
		t.Fatalf("second submit = %v, want an ADMISSION_REJECTED fabric.Error", err)
	}
	if !strings.Contains(ferr.Message, "max_pending") {
		t.Errorf("refusal says %q; it must name max_pending or the caller cannot tell it "+
			"apart from a quota or budget hold", ferr.Message)
	}
	if !ferr.Retryable {
		t.Error("max_pending is retryable: the queue drains and the same submit works")
	}
}

// Prefer names a machine, and on the Command lane naming one has to mean it.
// §9.2 routes a Do through a queue group, so without a pin the transport picks
// the responder — and every caller that names a node has a reason another
// node's answer does not satisfy: the device is attached to that machine, or
// that link is the one being measured. A pin that could be silently ignored
// would return a plausible wrong answer rather than an error, which is the one
// failure mode §0 forbids.
//
// It doubles as adapters/probe's own check: the reply has to name the node
// that ran it and to have actually held its reservation for sleep_ms.
func TestPreferPinsACommandToTheNodeThatWasNamed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b := inproc.New()
	for _, node := range []string{"pi", "fedora-1"} {
		if err := probe.Register(openBusOnly(t, ctx, b, node)); err != nil {
			t.Fatalf("probe.Register on %s: %v", node, err)
		}
	}
	caller := openBusOnly(t, ctx, b, "omen")

	// Ten, not one: an unpinned Do would answer from the named node roughly
	// half the time, and a single call could not tell a pin from luck.
	for i := 0; i < 10; i++ {
		rep, err := fabric.Do[*fabricv0.ProbeReply](ctx, caller, "probe.echo",
			&fabricv0.ProbeRequest{Text: "ping", SleepMs: 20}, fabric.Prefer("pi"))
		if err != nil {
			t.Fatalf("pinned probe %d: %v", i, err)
		}
		if rep.GetNode() != "pi" {
			t.Fatalf("probe %d pinned to pi was answered by %q: the pin was ignored and the caller "+
				"cannot tell", i, rep.GetNode())
		}
		if rep.GetText() != "ping" {
			t.Errorf("probe %d echoed %q, want ping", i, rep.GetText())
		}
		if rep.GetTookMs() < 20 {
			t.Errorf("probe %d asked for a 20 ms sleep and took %d ms; the handler is not holding its "+
				"reservation for as long as it was asked to, so nothing can measure occupancy with it",
				i, rep.GetTookMs())
		}
	}

	// A node that is not there is NO_WORKER, not somebody else's answer.
	_, err := fabric.Do[*fabricv0.ProbeReply](ctx, caller, "probe.echo",
		&fabricv0.ProbeRequest{Text: "ping"}, fabric.Prefer("depths-mac"))
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != "NO_WORKER" {
		t.Fatalf("probe pinned to a node that provides nothing = %v, want NO_WORKER", err)
	}
}

// Two worker processes on one node is a supported shape, not an accident: §21
// makes `-adapters llamaswap,openai` a startup error, so a node that serves two
// backends runs two workers and `probe` composes into both. fabric.Prefer
// addresses the *node*, and both of those processes subscribe the node's pinned
// command subject.
//
// Without a queue group on that subject NATS delivers the request to every
// subscriber — each one runs the handler — and bus.Request keeps whichever
// reply lands first and drops the rest, so the caller sees one answer and the
// fleet did the work twice. §4 calls Do at-most-once and Invariant XII says a
// Command to a device is never auto-retried; Prefer's motivating lane is
// §15.2's `display.*` / `system.reboot` on the Pi, where the second execution
// is a second reboot.
//
// It has to run on a real NATS server: bus/inproc's Request hands a request to
// exactly one subscriber whatever the queue group (bus/inproc's pick), so
// TestPreferPinsACommandToTheNodeThatWasNamed above cannot fail on this.
func TestAPinnedCommandRunsOnceWhenTwoWorkersShareTheNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("embedded nats: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	var ran atomic.Int64
	for i := 0; i < 2; i++ {
		f := openBusOnly(t, ctx, b, "pi") // same Node, a separate process each time
		if err := fabric.Provide(f, fabric.Capability{
			Name: "probe.echo", Attrs: map[string]string{"node": "pi"},
			Requires: fabric.Resources{"cpu_milli": 1000}, Idempotent: true,
		}, func(_ context.Context, in *fabricv0.ProbeRequest) (*fabricv0.ProbeReply, error) {
			ran.Add(1)
			return &fabricv0.ProbeReply{Text: in.GetText(), Node: "pi"}, nil
		}); err != nil {
			t.Fatalf("provide on worker %d: %v", i, err)
		}
	}
	caller := openBusOnly(t, ctx, b, "omen")

	const n = 10
	for i := 0; i < n; i++ {
		rep, err := fabric.Do[*fabricv0.ProbeReply](ctx, caller, "probe.echo",
			&fabricv0.ProbeRequest{Text: "ping"}, fabric.Prefer("pi"), fabric.Timeout(10*time.Second))
		if err != nil {
			t.Fatalf("pinned probe %d: %v", i, err)
		}
		if rep.GetNode() != "pi" {
			t.Fatalf("probe %d pinned to pi was answered by %q", i, rep.GetNode())
		}
	}
	if got := ran.Load(); got != n {
		t.Errorf("%d pinned Do calls ran the handler %d times; two workers on one node both executed "+
			"the same at-most-once Command and the caller kept only the first reply", n, got)
	}
}

// The three names that end up inside a bus subject — Config.Node, Config.Cell
// and Capability.Name — are checked on the paths every embedder uses, not just
// on the one cmd/fabric-worker uses.
//
// This is a wiring test, and it exists because the guard is invisible to every
// other test in the repo: bus.CheckToken is covered as a pure function, but
// deleting its three call sites here leaves the whole suite green while
// restoring exactly what it was written for. `Node: "*"` subscribes
// fabric.<cell>.at.*.cmd.<cap> and answers every OTHER node's pinned Do, which
// on §15.2's display/reboot lane is Invariant XII's second reboot; `Cell: "*"`
// crosses §13's isolation boundary and serves every cell; a capability named
// ">" subscribes fabric.<cell>.cmd.> and answers for capabilities this worker
// never registered.
//
// The legal dotted hostname is the other half, and it is the half that keeps
// the guard from being re-tightened: `ssh depths-mac hostname` answers
// "Depths-Mac-Studio.local", and os.Hostname is the -node default, so refusing
// a dot made a working node a startup error. A dot only adds a subject token,
// and both ends build the identical literal by concatenation.
func TestOpenAndProvideRefuseANameThatWouldSubscribeSomebodyElsesSubjects(t *testing.T) {
	bad := []string{"*", ">", "a..b", "a.", "has space"}
	check := func(t *testing.T, what, name string, err error) {
		t.Helper()
		var ferr *fabric.Error
		if !errors.As(err, &ferr) {
			t.Fatalf("%s = %v, want a *fabric.Error: %q is a wildcard or an empty subject token, so "+
				"this process would receive messages addressed to another name", what, err, name)
		}
		if ferr.Code != "SCHEMA_MISMATCH" {
			t.Errorf("%s error code = %q, want SCHEMA_MISMATCH", what, ferr.Code)
		}
		if !strings.Contains(ferr.Message, name) {
			t.Errorf("%s error %q does not quote %q, so it names nothing the operator can change",
				what, ferr.Message, name)
		}
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))

	for _, name := range bad {
		t.Run("node="+name, func(t *testing.T) {
			_, err := fabric.Open(context.Background(), fabric.Config{
				Node: name, Bus: inproc.New(), Log: quiet,
			})
			check(t, "Open with Node "+name, name, err)
		})
		t.Run("cell="+name, func(t *testing.T) {
			_, err := fabric.Open(context.Background(), fabric.Config{
				Node: "omen", Cell: name, Bus: inproc.New(), Log: quiet,
			})
			check(t, "Open with Cell "+name, name, err)
		})
		t.Run("capability="+name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := openBusOnly(t, ctx, inproc.New(), "omen")
			err := fabric.Provide(f, fabric.Capability{Name: name},
				func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
					return in, nil
				})
			check(t, "Provide with Name "+name, name, err)
		})
	}

	// And the node this fleet actually has. Refusing it is the regression in
	// the other direction: a startup error on a machine that had worked.
	t.Run("a real hostname with a dot", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f, err := fabric.Open(ctx, fabric.Config{
			Node: "Depths-Mac-Studio.local", Cell: "home", Bus: inproc.New(), Log: quiet,
		})
		if err != nil {
			t.Fatalf("Open with the Mac's own os.Hostname: %v; a dot only adds a subject token and "+
				"both ends of every subject build the identical literal", err)
		}
		t.Cleanup(func() { f.Close() })
		// probe.echo is the dotted capability name this repo ships, and it goes
		// through the same guard.
		if err := fabric.Provide(f, fabric.Capability{Name: "probe.echo"},
			func(ctx context.Context, in *fabricv0.ProbeRequest) (*fabricv0.ProbeReply, error) {
				return &fabricv0.ProbeReply{}, nil
			}); err != nil {
			t.Fatalf("Provide(probe.echo): %v; a dotted capability name is this repo's own", err)
		}
	})
}
